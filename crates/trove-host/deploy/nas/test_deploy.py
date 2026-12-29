"""Exercise release staging and ownership transitions on temporary files."""
import fcntl
import hashlib
import io
import json
import os
from pathlib import Path
import stat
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

    @staticmethod
    def report(versions, retired=""):
        replicas = sum(v["replicas"] for v in versions)
        return dict(versions=versions, retired=retired, capacity=dict(
            limit=32, resident=sum(v["state"] == "resident" for v in versions) + replicas,
            starting=0, exiting=0, reserved=0, executor_replicas=replicas,
            stored_only=sum(v["state"] == "stored" for v in versions),
            reclaimable=0, processes_per_update=1))

    def action(self, command, before, after=(), retired=""):
        args = SimpleNamespace(host_release="host", plugin_id="synthetic.a", artifact="demo:1")
        (self.root / "current").write_text("host")
        (self.root / "releases").mkdir(exist_ok=True)
        (self.root / "releases/host.env").write_text(f"PLUGIN_ROOT={self.versions.parent}\n")

        def compose(host, *argv, deadline=None):
            if argv[-1] == "plugin-status":
                return json.dumps(self.report(before))
            self.assertEqual(argv[-3:], (command, args.plugin_id, args.artifact))
            return json.dumps(self.report(after, retired))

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
                    state="resident", healthy=True, replicas=0, active=0, pending=0, oldest_ms=None, blockers=[])

    def test_stored_version_survives_status_and_reselection(self):
        self.stage()
        manifest = self.versions / "candidate/plugins.json"
        identity = manifest.stat().st_ino, manifest.read_bytes()
        stored = dict(self.version("candidate"), state="stored", healthy=False)
        active = dict(self.version("active", "demo:2", True), replicas=2)
        status = self.action("plugin-status", [stored, active])
        self.assertEqual(status, self.report([stored, active]))
        self.assertEqual(status["capacity"]["resident"], 3)
        self.assertEqual(status["capacity"]["stored_only"], 1)
        self.assertEqual(status["retired"], "")
        selected = self.version("candidate", current=True)
        for changed in (dict(selected, healthy=False), dict(stored, current=True)):
            with self.assertRaisesRegex(self.refused, "plugin_activation_unconfirmed"):
                self.action("plugin-select", [stored, active], [changed])
        result = self.action("plugin-select", [stored, active], [selected, dict(active, current=False)])
        self.assertEqual(result["capacity"]["stored_only"], 0)
        self.assertNotIn("removed_release", result)
        self.assertEqual((manifest.stat().st_ino, manifest.read_bytes()), identity)

    def test_retirement_requires_a_valid_response_before_deleting_files(self):
        self.stage()
        retained = self.version("candidate")
        active = self.version("active", "demo:2", True)
        with self.assertRaisesRegex(self.refused, "invalid_plugin_rollout_response"):
            self.action("plugin-retire", [retained, active], [dict(active, state="unknown")], "candidate")
        self.assertTrue((self.versions / "candidate/plugins.json").is_file())

    def test_status_requires_consistent_process_counts_and_cannot_grant_removal(self):
        row = dict(self.version("active", current=True), replicas=2)
        report = self.report([row])
        capacity = report["capacity"]
        draining = dict(report, capacity=dict(capacity, exiting=1, starting=1, executor_replicas=4))
        self.ns["compose"] = lambda *args, **kwargs: json.dumps(draining)
        self.assertEqual(self.ns["plugin_report"]("host", "plugin-status"), draining)
        invalid = [dict(report, retired="active"), dict(versions=[row], retired="")]
        for change in (dict(limit=0), dict(limit=2**64), dict(reserved=-1), dict(starting="1"),
                       dict(exiting=0.0), dict(stored_only=1), dict(executor_replicas=4), dict(executor_replicas=1)):
            invalid.append(dict(report, capacity=dict(capacity, **change)))
        for change in (dict(replicas=True), dict(healthy=0), dict(active=2**64), dict(oldest_ms=2**63),
                       dict(state="unknown"), dict(state="stored")):
            invalid.append(dict(report, versions=[dict(row, **change)]))
        for response in invalid:
            with self.subTest(response=response), self.assertRaisesRegex(self.refused, "invalid_plugin_rollout_response"):
                self.ns["compose"] = lambda *args, **kwargs: json.dumps(response)
                self.ns["plugin_report"]("host", "plugin-status")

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
        self.binds = set()
        self.ns.update(object_identity=lambda p: ["local", p.lstat().st_ino],
                       guard_tree=lambda p: self.assertIn(self.plugins, p.parents),
                       release_refs=lambda excluded: (set(), self.binds), read_mounts=lambda: [])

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

    def test_executor_interrupted_uploads_are_verified_then_recovered_under_lock(self):
        with patch.object(os, "rename", side_effect=OSError("interrupted")), self.assertRaisesRegex(OSError, "interrupted"):
            self.stage()
        self.assertFalse(self.executors.exists())
        self.assertEqual(self.verify(), ([], {}))
        pending = self.plugins / ".executor-init"
        initial = pending.stat()
        (pending / "foreign").touch()
        with self.assertRaisesRegex(self.refused, "invalid_executor_temporary"):
            self.stage()
        (pending / "foreign").unlink()
        self.stage()
        self.assertTrue(os.path.samestat(initial, self.executors.stat()))
        installed = self.binary.stat()
        for phase in ("empty", "partial", "sealed"):
            with self.subTest(phase=phase):
                scratch = Path(tempfile.mkdtemp(dir=self.executors, prefix=".upload-"))
                if phase != "empty":
                    binary = scratch / "trove-nas"
                    binary.write_bytes(b"partial")
                    binary.chmod(0o600 if phase == "partial" else 0o500)
                if phase == "sealed":
                    scratch.chmod(0o500)
                self.assertEqual(self.verify(), ([], {}))
                self.assertTrue(scratch.is_dir())
                self.stage()
                self.assertFalse(scratch.exists())
                self.assertTrue(os.path.samestat(installed, self.binary.stat()))

    def test_executor_untrusted_scratch_never_gets_deleted(self):
        self.stage()
        path = Path(tempfile.mkdtemp(dir=self.executors, prefix=".upload-"))
        binary = path / "trove-nas"
        binary.symlink_to(self.binary)
        with self.assertRaisesRegex(self.refused, "invalid_executor_temporary"):
            self.stage()
        self.assertTrue(binary.is_symlink())
        binary.unlink()
        os.link(self.binary, binary)
        with self.assertRaisesRegex(self.refused, "invalid_executor_temporary"):
            self.stage()
        self.assertEqual(binary.stat().st_nlink, 2)
        binary.unlink()
        binary.write_bytes(b"other")
        binary.chmod(0o600)
        extra = path / "extra"
        extra.touch()
        with self.assertRaisesRegex(self.refused, "invalid_executor_temporary"):
            self.verify()
        extra.unlink()
        self.binds.add(path)
        with self.assertRaisesRegex(self.refused, "external_release_bind"):
            self.stage()
        self.binds.clear()
        forged = self.executors / f".retired-{self.digest}-{path.stat().st_ino}"
        path.rename(forged)
        (forged / "trove-nas").chmod(0o500)
        with self.assertRaisesRegex(self.refused, "invalid_executor_temporary"):
            self.stage()
        self.assertEqual((forged / "trove-nas").read_bytes(), b"other")
        self.assertEqual(self.binary.read_bytes(), self.payload)

    def test_executor_interrupted_retirement_never_exposes_a_partial_digest(self):
        confirmed = True

        def rollout(host, command, *args):
            self.assertEqual(host, "online")
            retired = args[0] if command == "executor-retire" and confirmed else ""
            return dict(versions=[{"version": "builtin"}], retired=retired)

        self.ns["rollout"] = rollout

        def retire():
            self.ns["executor_action"]("online", "executor-retire", self.digest)

        for operation in ("fchmod", "unlink", "rmdir"):
            with self.subTest(operation=operation):
                self.stage()
                inode = self.version.stat().st_ino
                with patch.object(os, operation, side_effect=OSError("interrupted")), self.assertRaisesRegex(
                        OSError, "interrupted"):
                    retire()
                scratch = self.executors / f".retired-{self.digest}-{inode}"
                self.assertTrue(scratch.is_dir())
                self.assertFalse(self.version.exists())
                self.assertEqual(self.verify(), ([], {}))
                confirmed = False
                with self.assertRaisesRegex(self.refused, "executor_retirement_unconfirmed"):
                    retire()
                self.assertTrue(scratch.is_dir())
                confirmed = True
                retire()
                self.assertTrue(self.ns["facts"]["already_absent"])
                self.assertEqual(os.listdir(self.executors), [])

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
        self.up_exit = None
        self.healthy_at = 0
        self.clock = 0
        self.policy = "unless-stopped"
        self.configured_policy = "unless-stopped"
        self.accepting = True
        self.events = []
        self.status = {}
        self.pending = []
        self.exit_code = 0
        self.started = "before"
        self.free = self.ns["SCRATCH_MIN_FREE_BYTES"]
        self.owners = {}
        self.host = (os.geteuid(), os.getegid())
        self.next = (self.host[0] + 10000, self.host[1] + 10000)
        self.real_compose = self.ns["compose"]
        self.real_docker = self.ns["docker"]
        self.ns.update(root=self.root, volume_root=self.volume, scratch_root=self.scratch, project="test",
                       session=dict(session="test", ephemeral=False, created_dirs={"scratch": self.scratch.stat().st_ino}),
                       object_identity=lambda path: path.stat().st_ino, read_mounts=lambda: [],
                       guard_tree=lambda path: self.assertIn(self.root, path.parents),
                       available_bytes=lambda path: self.free, resolve_db_volume_shared_path=lambda *args: None,
                       valid_images=lambda release: None, resolve_nas_ugid=lambda image, *args: self.next
                       if image == self.target else (None, None), compose=self.compose,
                       docker=self.docker, list_cli=self.cli,
                       rollout=lambda *args, deadline=None: {"versions": [], "retired": ""},
                       resources=lambda deadline=None: ([self.container()], []),
                       time=SimpleNamespace(monotonic=lambda: self.clock, sleep=self.advance),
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
            if ((self.failure == "partial" and path == "object")
                    or (self.failure == "mixed" and path == self.plugin)):
                failure, self.failure = self.failure, None
                raise OSError(failure)

        for name, fn in (("stat", stat), ("chown", chown), ("lchown", chown)):
            mock = patch.object(os, name, fn)
            mock.start()
            self.addCleanup(mock.stop)

    def cli(self, release, *args, deadline=None):
        self.assertEqual(self.active, release)
        if self.up_exit:
            self.assertGreaterEqual(self.clock, self.healthy_at)
            self.assertLess(self.clock, deadline)
        return {"plugins": []}

    def advance(self, seconds):
        self.clock += seconds

    def container(self):
        policy, _, count = self.policy.partition(":")
        return {"Id": "test", "Image": self.image if self.active == "r1" else self.target,
                "Config": {"Labels": {"com.docker.compose.service": "nas"}},
                "HostConfig": {"RestartPolicy": {"Name": policy, "MaximumRetryCount": int(count or 0)}},
                "State": {"Running": bool(self.active), "Status": "running" if self.active else "exited",
                          "StartedAt": self.started, "FinishedAt": "" if self.active else "after",
                          "ExitCode": self.exit_code}}

    def startup_pair(self):
        pg = {"Id": "pg", "Image": self.image, "Config": {"Labels": {"com.docker.compose.service": "pg"}},
              "State": {"Running": True, "Status": "running", "StartedAt": "pg-start", "Health": {"Status": "healthy"}}}
        nas = self.container()
        nas["State"]["Health"] = {"Status": "unhealthy" if self.clock < self.healthy_at else "healthy"}
        return pg, nas

    def docker(self, *args, timeout=None):
        if args[0] == "run":
            if self.failure == args[-2]:
                raise subprocess.CalledProcessError(1, args)
            return b""
        if args[0] == "inspect":
            return b"true image"
        if args == ("container", "inspect", "pg", "test"):
            self.assertGreater(timeout, 0)
            self.assertAlmostEqual(self.clock + timeout, self.startup_deadline)
            return json.dumps(self.startup_pair())
        if args == ("container", "inspect", "test"):
            return json.dumps([self.container()])
        if args[0] == "update":
            self.assertEqual(args[-1], "test")
            self.policy = args[1].removeprefix("--restart=")
            self.events.append(self.policy)
            if self.failure == "update" and self.policy == "no":
                raise subprocess.CalledProcessError(1, args)
            return b"test"
        if args == ("start", "test"):
            self.assertIsNone(self.active)
            self.active = "r1"
            self.accepting = True
            return b"test"
        self.assertEqual(args[:2], ("exec", "test"))
        if not self.active:
            raise subprocess.CalledProcessError(1, args)
        if args[2] == "trove":
            return json.dumps({"workload": {}, "routes": {}})
        self.assertEqual(args[2:6], ("trove-nas", "--config", "/config/nas.json", "rollout"))
        command, arg = args[6], args[-1]
        self.events.append((self.active, command))
        if command == "drain-status":
            self.assertEqual(args[7:], ("--renew", "lease-id"))
            if self.status.get("simulate_loss"):
                self.clock = self.expires
                raise subprocess.CalledProcessError(1, args)
            self.assertLess(self.clock, self.expires)
            self.expires = self.clock + self.interval
        if command == "drain-begin":
            if self.failure == "legacy":
                raise subprocess.CalledProcessError(1, args)
            self.assertTrue(self.accepting)
            self.accepting = False
            self.interval = arg / 1000
            self.expires = self.clock + self.interval
        else:
            self.assertEqual(arg, "lease-id")
            if self.started == "new-process":
                raise subprocess.CalledProcessError(1, args)
            self.assertFalse(self.accepting)
        if command == "drain-resume":
            self.accepting = True
        elif command == "drain-seal":
            self.assertLess(self.clock, self.expires)
            self.assertEqual(self.policy, "no")
            if self.failure == "restart":
                self.started = "new-process"
                self.accepting = True
            elif self.failure != "stop":
                self.active = None
            if self.failure == "lost":
                raise subprocess.CalledProcessError(1, args)
        status = dict(token="lease-id", renewed=command == "drain-status", active=0, queued=0, routes=0, ready=True,
                      remaining_ms=int(1000 * (self.expires - self.clock)))
        status.update(self.pending.pop(0) if self.pending else self.status)
        return json.dumps(status)

    def compose(self, release, command, *args, deadline=None, replacement=False):
        if replacement:
            self.assertEqual(command, "up")
        if command == "stop":
            self.assertEqual(args, ("pg",))
            self.assertIsNone(self.active)
        elif command == "up":
            self.assertIsNone(self.active, "compose replaced a running host")
            self.assertEqual(args, ("--wait", "--wait-timeout", "120"))
            self.assertEqual(deadline, self.clock + self.ns["STARTUP_TIMEOUT"])
            self.startup_deadline = deadline
            if not self.ns["pointer"]("current"):
                self.assertFalse(replacement)
                self.assertTrue(json.loads((self.root / "session-manifest.json").read_bytes())["admission_started"])
            self.policy = "no" if replacement else self.configured_policy
            self.active = release
            self.accepting = True
            self.events.append((release, "up"))
            if self.failure == release:
                raise OSError(release)
            if self.up_exit:
                self.advance(61.8)
                raise subprocess.CalledProcessError(self.up_exit, args, stderr=b"private diagnostic")
        elif command == "config":
            return json.dumps({"services": {"pg": {"image": "image"},
                                            "nas": {"image": "image", "restart": self.configured_policy}}})
        elif command == "ps":
            return b"pg" if args[-1] == "pg" else b"test"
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

    def first_start(self):
        (self.root / "current").unlink()
        self.active = None
        self.accepting = False
        self.healthy_at = 72
        self.up_exit = 1
        self.ns["resources"] = lambda deadline=None: ([self.container()] if self.active else [], [])

    def assert_first_start_preserved(self):
        self.assertTrue(self.ns["facts"]["cleanup_deferred"])
        self.assertIsNone(self.ns["pointer"]("current"))
        self.assertTrue(self.accepting)
        self.assertEqual(self.active, "r1")
        self.assertEqual(self.events, [("r1", "up")])
        self.assertNotIn("private diagnostic", json.dumps(self.ns["facts"]))

    def test_candidate_overlay_follows_validated_files_and_only_targets_nas(self):
        env = self.root / "releases/r1.env"
        env.write_text(env.read_text() + f"COMPOSE_PROJECT_NAME=test\nPG_ROOT={self.root}/pg\n"
                       f"CONFIG_ROOT={self.root}/config\nINPUT_ROOT={self.root}/input\nVOLUME_ROOT={self.volume}\n"
                       f"SCRATCH_ROOT={self.scratch}\nTROVE_SESSION_ID=test\nTROVE_EPHEMERAL=false\n")
        compose = self.root / "compose.yaml"
        self.ns["session"]["compose_sha256"] = hashlib.sha256(compose.read_bytes()).hexdigest()
        ops = self.root / "ops"
        ops.mkdir()
        binding = self.root / "config/history-input.json"
        binding.write_text(json.dumps(dict(ops=str(ops), ops_identity=ops.stat().st_ino)))
        binding.chmod(0o600)
        override = self.root / "config/history.compose.json"
        override.write_bytes(self.ns["history_override"](ops))
        docker = self.root / "docker"
        docker.write_text(f"#!{sys.executable}\nimport json, sys\nprint(json.dumps([sys.argv[1:], sys.stdin.read()]))\n")
        docker.chmod(0o700)
        self.ns["docker"] = self.real_docker
        base = ["compose", "--project-name", "test", "--env-file", str(env), "-f", str(compose), "-f", str(override)]
        up = ["up", "--wait", "--wait-timeout", "120"]
        with patch.dict(os.environ, PATH=str(self.root)):
            self.assertEqual(json.loads(self.real_compose("r1", *up, replacement=True)),
                             [base + ["-f", "-", *up, "--force-recreate", "nas"], 'services: {nas: {restart: "no"}}\n'])
            for command in (up, [*up, "pg"], ["config", "--format", "json"]):
                self.assertEqual(json.loads(self.real_compose("r1", *command)), [base + command, ""])
            override.write_bytes(b"{}")
            with self.assertRaisesRegex(self.refused, "history_compose_changed"):
                self.real_compose("r1", *up, replacement=True)

    def test_candidate_exit_before_handshake_restores_without_draining_a_dead_process(self):
        self.stage()

        def compose(release, command, *args, **kwargs):
            result = self.compose(release, command, *args, **kwargs)
            if release == "r2" and command == "up":
                self.assertEqual(self.policy, "no")
                self.exit_code = 1
                if not during_inventory:
                    self.active = None
                raise subprocess.CalledProcessError(1, args)
            return result

        def resources(deadline=None):
            host = self.container()
            if self.active == "r2" and self.exit_code == 1:
                self.active = None
            return [host], []

        self.ns.update(compose=compose, resources=resources)
        for during_inventory in (False, True):
            self.exit_code = 0
            with self.subTest(during_inventory=during_inventory), self.assertRaises(
                    subprocess.CalledProcessError if during_inventory else self.refused):
                self.ns["activate"]("r2")
            self.assertTrue(self.ns["facts"]["rolled_back"])
            self.assertIsNone(self.ns["pending_rollback"]())
            self.assertNotIn(("r2", "drain-begin"), self.events)
            self.assertEqual(self.policy, "unless-stopped")
            self.assert_release("r1", self.host)

    def test_candidate_change_during_exit_check_preserves_original_pending_identity(self):
        self.stage()
        self.failure = "r2"

        def resources(deadline=None):
            host = self.container()
            if self.active == "r2":
                self.started = "another-host"
            return [host], []

        self.ns["resources"] = resources
        with self.assertRaisesRegex(self.refused, "drain_host_changed"):
            self.ns["activate"]("r2")
        self.assertEqual(self.ns["facts"]["pending_rollback"], "r2")
        self.assertEqual(self.ns["pending_rollback"]()["started"], "before")
        with self.assertRaisesRegex(self.refused, "pending_host_changed"):
            self.ns["activate"]("r1", rollback=True)
        self.assertEqual(self.active, "r2")
        self.assertEqual(self.ns["pointer"]("current"), "r1")
        self.assertEqual(self.volume.lstat().st_uid, self.next[0])
        self.assertNotIn(("r2", "drain-begin"), self.events)

    def test_recovered_candidate_restores_configured_policy_only_after_plugins(self):
        self.stage()
        self.up_exit = 1
        self.healthy_at = 72
        self.configured_policy = "on-failure:7"

        def plugins(*args, **kwargs):
            self.assertEqual(self.policy, "no")
            self.assertEqual(self.ns["pointer"]("current"), "r1")
            return self.cli(*args, **kwargs)

        def docker(*args, **kwargs):
            reply = self.docker(*args, **kwargs)
            if args[0] == "update" and self.active == "r2":
                self.assertEqual(self.ns["pointer"]("current"), "r1")
                self.assertEqual(kwargs["timeout"], self.ns["STARTUP_TIMEOUT"] - self.clock)
                raise subprocess.CalledProcessError(1, args)
            return reply

        self.ns.update(list_cli=plugins, docker=docker)
        self.ns["activate"]("r2")
        self.assertTrue(self.ns["facts"]["startup_unhealthy"])
        self.assertEqual(self.policy, "on-failure:7")
        self.assert_release("r2", self.next)

    def test_candidate_must_survive_plugin_and_policy_checks_with_healthy_pg(self):
        self.stage()

        def plugins(*args, **kwargs):
            if self.active == "r2" and fault == "plugin":
                self.started = "during-plugin"
            return self.cli(*args, **kwargs)

        def docker(*args, **kwargs):
            if self.active == "r2" and args[:2] == ("update", "--restart=unless-stopped"):
                if fault == "update":
                    raise subprocess.CalledProcessError(1, args)
                if fault == "restart":
                    self.started = "during-update"
            if (self.active == "r2" and fault == "pg" and self.policy == "unless-stopped"
                    and args == ("container", "inspect", "pg", "test")):
                pg, nas = self.startup_pair()
                pg["State"]["Health"]["Status"] = "unhealthy"
                return json.dumps([pg, nas])
            return self.docker(*args, **kwargs)

        self.ns.update(list_cli=plugins, docker=docker)
        for fault, reason in (("plugin", "startup_instance_changed"), ("update", "startup_restart_policy_mismatch"),
                              ("restart", "startup_instance_changed"), ("pg", "startup_health_unverified")):
            self.started = "before"
            self.events.clear()
            with self.subTest(fault=fault), self.assertRaisesRegex(self.refused, reason):
                self.ns["activate"]("r2")
            self.assertIn(("r2", "drain-seal"), self.events)
            self.assertTrue(self.ns["facts"]["rolled_back"])
            self.assertIsNone(self.ns["pending_rollback"]())
            self.assertEqual(self.policy, "unless-stopped")
            self.assert_release("r1", self.host)

    def test_large_library_replacement_can_finish_after_ninety_seconds(self):
        self.stage()
        self.up_exit = 1
        self.healthy_at = 105
        self.ns["activate"]("r2")
        self.assertGreaterEqual(self.ns["facts"]["handshake_elapsed_s"], self.healthy_at)
        self.assertLess(self.clock, self.ns["STARTUP_TIMEOUT"])
        self.assert_release("r2", self.next)
        self.assertEqual(self.policy, self.configured_policy)

    def test_slow_first_start_commits_only_after_health_and_plugin_handshake(self):
        self.first_start()
        self.ns["activate"]("r1")
        self.assert_release("r1", self.host)
        self.assertTrue(self.ns["facts"]["startup_unhealthy"])
        self.assertGreaterEqual(self.ns["facts"]["handshake_elapsed_s"], self.healthy_at)
        self.assertLess(self.clock, self.ns["STARTUP_TIMEOUT"])
        self.assertNotIn("cleanup_deferred", self.ns["facts"])
        self.assertEqual(self.events, [("r1", "up")])
        self.assertNotIn("private diagnostic", json.dumps(self.ns["facts"]))

    def test_unhealthy_first_start_does_not_reset_the_timeout_or_discard_work(self):
        self.first_start()
        self.healthy_at = self.ns["STARTUP_TIMEOUT"] + 1
        with self.assertRaisesRegex(self.refused, "startup_timeout"):
            self.ns["activate"]("r1")
        self.assertEqual(self.clock, self.ns["STARTUP_TIMEOUT"])
        self.assert_first_start_preserved()

    def test_compose_failure_without_observed_unhealthy_nas_is_fatal(self):
        self.first_start()
        self.healthy_at = 0
        with self.assertRaises(subprocess.CalledProcessError):
            self.ns["activate"]("r1")
        self.assertEqual(self.clock, 61.8)
        self.assert_first_start_preserved()

    def test_plugin_timeout_consumes_only_remaining_startup_budget(self):
        self.first_start()

        def stalled(release, *args, deadline):
            self.assertGreaterEqual(self.clock, self.healthy_at)
            remaining = deadline - self.clock
            self.advance(remaining)
            raise subprocess.TimeoutExpired(args, remaining)

        self.ns["list_cli"] = stalled
        with self.assertRaisesRegex(self.refused, "startup_timeout"):
            self.ns["activate"]("r1")
        self.assertEqual(self.clock, self.ns["STARTUP_TIMEOUT"])
        self.assert_first_start_preserved()

    def test_recovery_rejects_changed_or_unverifiable_service_state(self):
        self.first_start()
        initial = self.startup_pair
        for mutate, code in (
            (lambda pg, nas: nas.update(Id="changed"), "unexpected_service_state"),
            (lambda pg, nas: nas["State"].update(StartedAt="new-process"), "startup_instance_changed"),
            (lambda pg, nas: pg["State"].update(StartedAt="new-process"), "startup_instance_changed"),
            (lambda pg, nas: nas["State"].update(Restarting=True), "unexpected_service_state"),
            (lambda pg, nas: nas["State"].update(Running=False, Status="exited"), "unexpected_service_state"),
            (lambda pg, nas: nas.update(Image=self.target), "service_image_mismatch"),
            (lambda pg, nas: nas["State"].pop("Health"), "startup_health_unverified"),
            (lambda pg, nas: pg["State"]["Health"].update(Status="unhealthy"), "startup_health_unverified"),
        ):
            def changed():
                pair = initial()
                if self.clock > 61.8:
                    mutate(*pair)
                return pair

            with self.subTest(code=code), patch.object(self, "startup_pair", changed):
                self.clock = 0
                self.active = None
                self.events.clear()
                self.ns["facts"].clear()
                with self.assertRaisesRegex(self.refused, code):
                    self.ns["activate"]("r1")
                self.assertEqual(self.clock, 62.8)
                self.assert_first_start_preserved()

    def test_recovery_rechecks_the_same_process_after_plugin_verification(self):
        self.first_start()

        def restart(*args, **kwargs):
            self.started = "another-start"
            return self.cli(*args, **kwargs)

        self.ns["list_cli"] = restart
        with self.assertRaisesRegex(self.refused, "startup_instance_changed"):
            self.ns["activate"]("r1")
        self.assert_first_start_preserved()

    def test_recovered_health_cannot_bypass_plugin_mismatch(self):
        self.first_start()
        self.ns["list_cli"] = lambda *args, **kwargs: {"plugins": [{"pluginId": "other", "artifact": "other"}]}
        with self.assertRaisesRegex(self.refused, "plugin_handshake_mismatch"):
            self.ns["activate"]("r1")
        self.assert_first_start_preserved()

    def test_unhealthy_timeout_preserves_busy_replacement_for_drained_rollback(self):
        self.stage()
        self.up_exit = 1
        self.healthy_at = self.ns["STARTUP_TIMEOUT"] + 1
        self.pending = [{}, {}]
        self.status = {"queued": 1, "ready": False, "simulate_loss": True}
        with self.assertRaisesRegex(self.refused, "drain_timeout"):
            self.ns["activate"]("r2", drain_timeout=1)
        self.assertEqual(self.ns["facts"]["handshake_elapsed_s"], self.ns["STARTUP_TIMEOUT"])
        self.assertEqual(self.ns["pending_rollback"]()["candidate"], "r2")
        self.assertEqual(self.ns["pointer"]("current"), "r1")
        self.assertTrue(self.accepting)
        self.assertEqual(self.active, "r2")
        self.assertEqual(self.volume.lstat().st_uid, self.next[0])
        self.assertNotIn(("r2", "drain-seal"), self.events)

    def test_preflight_and_busy_refusals_preserve_live_binds(self):
        self.free = 0
        with self.assertRaisesRegex(self.refused, "insufficient_scratch_space"):
            self.stage()
        self.assertFalse((self.root / "releases/r2").exists())
        self.free = self.ns["SCRATCH_MIN_FREE_BYTES"]
        self.stage()
        self.assertFalse((self.root / "releases/r2/plugins").exists())
        self.status = {"active": 1, "ready": False, "simulate_loss": True}
        with self.assertRaisesRegex(self.refused, "drain_timeout"):
            self.ns["activate"]("r2", drain_timeout=1)
        self.assertTrue(self.accepting)
        self.assertEqual(self.policy, "unless-stopped")
        self.assertEqual(self.clock, 1)
        self.assert_release("r1", self.host)

    def test_late_invalid_tree_leaves_all_binds_untouched(self):
        self.stage()
        (self.root / "input/link").symlink_to(self.volume / "object")
        with self.assertRaisesRegex(self.refused, "invalid_owned_path"):
            self.ns["activate"]("r2")
        self.assertEqual(self.events, [])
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
        with self.assertRaisesRegex(self.refused, "host_exit_unconfirmed"):
            self.ns["activate"]("r2")
        self.assertTrue(self.accepting)
        self.assertEqual(self.policy, "unless-stopped")
        self.assert_release("r1", self.host)
        self.active = self.failure = None
        with self.assertRaisesRegex(self.refused, "unverified_stopped_drain"):
            self.ns["activate"]("r2")
        self.active = "r1"
        self.ns["drain_stop"]()
        self.started = "different-incarnation"
        with self.assertRaisesRegex(self.refused, "unverified_stopped_drain"):
            self.ns["activate"]("r2")
        self.assertIsNone(self.active)
        self.started = "before"
        self.ns["activate"]("r2")
        self.assert_release("r2", self.next)
        self.assertNotIn("drained_stop", self.ns["session"])

    def test_partial_chown_and_failed_start_restore_previous_release(self):
        self.stage()
        for self.failure in ("partial", "mixed", "r2"):
            with self.assertRaisesRegex(OSError, self.failure):
                self.ns["activate"]("r2")
            self.assertTrue(self.ns["facts"]["rolled_back"])
            self.assert_release("r1", self.host)

    def test_repeated_release_waits_for_all_counters_and_accepts_lost_seal_reply_only_after_exit(self):
        self.pending = [{"active": 1, "ready": False}, {"queued": 2, "ready": False},
                        {"routes": 1, "ready": False}]
        self.failure = "lost"
        self.ns["activate"]("r1", drain_timeout=2)
        self.assert_release("r1", self.host)
        self.assertIsNone(self.ns["pointer"]("previous"))
        self.assertEqual(self.clock, 1.5)
        self.assertEqual(self.events[-4:], ["no", ("r1", "drain-seal"), "unless-stopped", ("r1", "up")])
        self.assertNotIn("lease-id", json.dumps(self.ns["facts"]))

    def test_first_drain_snapshot_charges_query_latency_once(self):
        original = self.ns["drain_rpc"]

        def slow_snapshot(cid, command, value, timeout):
            reply = original(cid, command, value, timeout)
            if command == "drain-begin":
                self.clock += 3
                return json.dumps(dict(json.loads(reply), remaining_ms=2000))
            return reply

        self.ns["drain_rpc"] = slow_snapshot
        self.ns["activate"]("r1", drain_timeout=5)
        self.assertIn(("r1", "drain-seal"), self.events)
        self.assertTrue(self.accepting)

    def test_long_drain_renews_the_original_lease_and_requires_acknowledgement(self):
        self.pending = [{"ready": False}, {"renewed": False}]
        with self.assertRaisesRegex(self.refused, "invalid_drain_response"):
            self.ns["activate"]("r1")
        self.assertTrue(self.accepting)
        self.assertNotIn("no", self.events)
        self.pending = [{"ready": False, "active": 1}] * 1802
        self.ns["activate"]("r1", drain_timeout=30)
        self.assertGreater(self.clock, 900)
        self.assertEqual(self.events.count(("r1", "drain-begin")), 2)
        self.assertEqual(self.events[-2:], ["unless-stopped", ("r1", "up")])
        self.assertTrue(self.accepting)

    def test_legacy_and_malformed_drains_never_stop_the_host(self):
        for self.failure, self.status, code in (
            ("drain-seal", {}, "drain_unsupported_image"), ("legacy", {}, "drain_unavailable"),
            (None, {"remaining_ms": 0}, "drain_timeout"), (None, {"queued": "0"}, "invalid_drain_response"),
            (None, {"active": 1}, "jobs_or_routes_active"), (None, {"routes": 1}, "jobs_or_routes_active"),
            (None, {"ready": 1}, "invalid_drain_response")):
            with self.subTest(reason=code), self.assertRaisesRegex(self.refused, code):
                self.ns["activate"]("r1")
            self.assertTrue(self.accepting)
            self.assert_release("r1", self.host)
            self.assertNotIn("no", self.events)
        self.pending = [{"ready": False}, {"token": "another-lease"}]
        with self.assertRaisesRegex(self.refused, "invalid_drain_response"):
            self.ns["activate"]("r1")
        self.assertTrue(self.accepting)

    def test_policy_write_lost_reply_and_unclean_exit_restore_admission(self):
        self.policy = "on-failure:7"
        self.failure = "update"
        with self.assertRaises(subprocess.CalledProcessError):
            self.ns["activate"]("r1")
        self.assertNotIn(("r1", "drain-seal"), self.events)
        self.assertEqual(self.policy, "on-failure:7")
        self.assertTrue(self.accepting)
        self.failure = None
        self.exit_code = 1
        with self.assertRaisesRegex(self.refused, "unclean_host_exit"):
            self.ns["activate"]("r1")
        self.assertTrue(self.ns["facts"]["host_restarted"])
        self.assertTrue(self.accepting)
        self.assertEqual(self.policy, "on-failure:7")
        self.assert_release("r1", self.host)

    def test_restarted_container_is_not_accepted_as_a_sealed_host(self):
        self.stage()
        self.failure = "restart"
        with self.assertRaisesRegex(self.refused, "drain_host_changed"):
            self.ns["activate"]("r2")
        self.assertTrue(self.accepting)
        self.assertEqual(self.policy, "unless-stopped")
        self.assert_release("r1", self.host)

    def test_failed_candidate_in_use_is_never_replaced_or_chowned(self):
        self.stage()
        self.failure = "r2"
        self.pending = [{}, {}]
        self.status = {"queued": 1, "ready": False, "simulate_loss": True}
        with self.assertRaisesRegex(self.refused, "drain_timeout"):
            self.ns["activate"]("r2", drain_timeout=1)
        self.assertFalse(self.ns["facts"]["rolled_back"])
        self.assertEqual(self.active, "r2")
        self.assertEqual(self.ns["pointer"]("current"), "r1")
        self.assertTrue(self.accepting)
        self.assertEqual(self.volume.lstat().st_uid, self.next[0])
        self.assertEqual(self.policy, "no")

        self.assertEqual(self.ns["facts"]["pending_rollback"], "r2")
        self.ns["session"] = json.loads((self.root / "session-manifest.json").read_bytes())
        self.assertEqual(self.ns["pending_rollback"]()["owner"], list(self.next))
        self.failure = None
        self.status = {}
        self.started = "another-host"
        with self.assertRaisesRegex(self.refused, "pending_host_changed"):
            self.ns["activate"]("r1", rollback=True)
        self.assertEqual(self.active, "r2")
        self.started = "before"
        self.active = None
        with self.assertRaisesRegex(self.refused, "unverified_stopped_drain"):
            self.ns["activate"]("r1", rollback=True)
        self.assertEqual(self.ns["pending_rollback"]()["candidate"], "r2")
        self.active = "r2"
        self.ns["activate"]("r1", rollback=True)
        self.assert_release("r1", self.host)
        self.assertTrue(self.ns["facts"]["rolled_back"])
        self.assertIsNone(self.ns["pending_rollback"]())
        self.assertIsNone(self.ns["pointer"]("previous"))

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


class ManagedAnalyzerVerification(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name).resolve()
        self.root = self.base / "stack"
        self.volume = self.base / "vol"
        self.scratch = self.base / "scratch"
        self.registry = self.base / "registry"
        self.state_dir = self.base / "analyzer-state"
        for p in (self.root / "config", self.root / "plugins", self.root / "pg", self.root / "releases",
                  self.root / "input", self.root / "slots", self.root / "client-sockets",
                  self.root / "analyzer-sockets",
                  self.volume / "library/cas/objects", self.volume / "library/logs",
                  self.volume / "library/staging", self.scratch, self.registry, self.state_dir):
            p.mkdir(mode=0o700, parents=True)
        (self.root / "analyzer-sockets/platform.sock").write_text("")
        (self.root / "client-sockets/management.sock").write_text("")
        self.analyzer_image = "sha256:" + "d" * 64
        self.other_image = "sha256:" + "e" * 64
        cfg = self.root / "config/analyzer.json"
        cfg.write_text(json.dumps({"image": self.analyzer_image, "devices": ["/dev/dri/renderD128"]}))
        cfg.chmod(0o600)
        self.ns = deploy_namespace()
        self.ns.update(
            root=self.root, volume_root=self.volume, scratch_root=self.scratch,
            registry=self.registry, marker=self.registry / "trove-nas-project.test.json",
            project="test",
            session=dict(project="test", root=str(self.root), volume_root=str(self.volume),
                         scratch_root=str(self.scratch), session="sess-1", ephemeral=False,
                         created_dirs={"scratch": self.scratch.stat().st_ino}),
            read_mounts=lambda: [],
            object_identity=lambda p: p.stat().st_ino,
            guard_tree=lambda p: None,
            facts={},
        )
        self.refused = self.ns["Refused"]

    def make_analyzer(self, *, image=None, labels_override=None, mounts=None, devices=None):
        default_labels = {
            "io.frain.trove.nas.managed": "true",
            "io.frain.trove.nas.role": "media-analyzer",
            "io.frain.trove.nas.project": "test",
        }
        if labels_override is not None:
            default_labels = labels_override
        default_mounts = [
            {"Type": "bind", "Source": str(self.volume / "library/cas/objects"), "Destination": "/cas/objects", "RW": False},
            {"Type": "bind", "Source": str(self.volume / "library/logs"), "Destination": "/logs", "RW": False},
            {"Type": "bind", "Source": str(self.root / "analyzer-sockets"), "Destination": "/analyzer-sockets", "RW": True},
            {"Type": "bind", "Source": str(self.state_dir), "Destination": "/state", "RW": True},
            {"Type": "tmpfs", "Source": "", "Destination": "/tmp", "RW": True},
        ]
        default_devices = [{"PathOnHost": "/dev/dri/renderD128", "PathInContainer": "/dev/dri/renderD128", "CgroupPermissions": "rwm"}]
        return {
            "Id": "analyzer-cid-1",
            "Name": "/trove-media-analyzer",
            "Image": image if image is not None else self.analyzer_image,
            "Config": {"Labels": default_labels},
            "HostConfig": {"Devices": default_devices if devices is None else devices},
            "State": {"Running": True, "Pid": 4242, "StartedAt": "2026-12-19T00:00:00Z"},
            "Mounts": default_mounts if mounts is None else mounts,
        }

    def net(self, containers=None, ephemeral=False):
        return {
            "Id": "test_default", "Name": "test_default",
            "Labels": {"io.frain.trove.nas.managed": "true", "io.frain.trove.nas.project": "test",
                       "io.frain.trove.nas.session": "sess-1",
                       "io.frain.trove.nas.ephemeral": "true" if ephemeral else "false"},
            "Containers": containers or {},
        }

    def test_verified_managed_analyzer_allowed_only_for_non_destructive_ops(self):
        analyzer = self.make_analyzer()
        verified = self.ns["assert_ownership"]([analyzer], [self.net()], allow_analyzer=True)
        self.assertEqual(len(verified), 1)
        row = verified[0]
        self.assertTrue(row["verified"])
        self.assertEqual(row["container_id"], "analyzer-cid-1")
        self.assertEqual(row["image"], self.analyzer_image)
        self.assertEqual(row["pid"], 4242)
        self.assertEqual(row["started_at"], "2026-12-19T00:00:00Z")
        self.assertEqual(row["devices"], ["/dev/dri/renderD128"])
        self.assertEqual(row["state_mounts"], [{"source": str(self.state_dir), "destination": "/state", "rw": True}])
        # Destructive ops (allow_analyzer=False) MUST strictly refuse even a valid managed analyzer.
        with self.assertRaisesRegex(self.refused, "external_bind_reference"):
            self.ns["assert_ownership"]([analyzer], [self.net()], allow_analyzer=False)

    def test_refuses_unknown_unverified_overbroad_overlapping_and_network_violations(self):
        # 1. Unknown external container (missing/wrong labels) -> external_bind_reference (or foreign_project_resource if claiming our project).
        for bad_labels, code in (
            ({}, "external_bind_reference"),
            ({"io.frain.trove.nas.managed": "true", "io.frain.trove.nas.role": "media-analyzer",
              "io.frain.trove.nas.project": "other-proj"}, "external_bind_reference"),
            ({"io.frain.trove.nas.managed": "true", "io.frain.trove.nas.role": "other",
              "io.frain.trove.nas.project": "test"}, "foreign_project_resource"),
        ):
            with self.subTest(bad_labels=bad_labels), self.assertRaisesRegex(self.refused, code):
                self.ns["assert_ownership"]([self.make_analyzer(labels_override=bad_labels)], [self.net()], allow_analyzer=True)

        # 2. Unverified or changed image -> unverified_analyzer_image.
        with self.assertRaisesRegex(self.refused, "unverified_analyzer_image"):
            self.ns["assert_ownership"]([self.make_analyzer(image=self.other_image)], [self.net()], allow_analyzer=True)
        (self.root / "config/analyzer.json").unlink()
        with self.assertRaisesRegex(self.refused, "unverified_analyzer_image"):
            self.ns["assert_ownership"]([self.make_analyzer()], [self.net()], allow_analyzer=True)
        # Explicit --analyzer-image allowlist works when analyzer.json is absent.
        ok = self.ns["assert_ownership"]([self.make_analyzer()], [self.net()], allow_analyzer=True,
                                         allowed_analyzer_image=self.analyzer_image)
        self.assertTrue(ok[0]["verified"])
        # Restore analyzer.json.
        (self.root / "config/analyzer.json").write_text(json.dumps({"image": self.analyzer_image, "devices": ["/dev/dri/renderD128"]}))
        (self.root / "config/analyzer.json").chmod(0o600)

        # 3. RW: True on cas/objects or logs, or ANY mount on full library / plugins / config / pg / staging / scratch.
        overbroad_cases = [
            {"Type": "bind", "Source": str(self.volume / "library/cas/objects"), "Destination": "/cas/objects", "RW": True},
            {"Type": "bind", "Source": str(self.volume / "library/logs"), "Destination": "/logs", "RW": True},
            {"Type": "bind", "Source": str(self.volume / "library"), "Destination": "/library", "RW": False},
            {"Type": "bind", "Source": str(self.volume / "library/cas"), "Destination": "/cas", "RW": False},
            {"Type": "bind", "Source": str(self.volume / "library/staging"), "Destination": "/staging", "RW": False},
            {"Type": "bind", "Source": str(self.root / "plugins"), "Destination": "/plugins", "RW": False},
            {"Type": "bind", "Source": str(self.root / "config"), "Destination": "/config", "RW": False},
            {"Type": "bind", "Source": str(self.root / "pg"), "Destination": "/pg", "RW": False},
            {"Type": "bind", "Source": str(self.scratch), "Destination": "/scratch", "RW": False},
            {"Type": "bind", "Source": str(self.root / "client-sockets"), "Destination": "/client-sockets", "RW": True},
            {"Type": "bind", "Source": str(self.root / "client-sockets"), "Destination": "/client-sockets", "RW": False},
        ]
        for bad_mount in overbroad_cases:
            with self.subTest(bad_mount=bad_mount), self.assertRaisesRegex(self.refused, "overbroad_analyzer_mount"):
                self.ns["assert_ownership"]([self.make_analyzer(mounts=[bad_mount])], [self.net()], allow_analyzer=True)

        # 3b. Docker volume mounts, unknown mount types, and tmpfs with host Source -> unapproved_analyzer_mount_type.
        for bad_type in (
            {"Type": "volume", "Name": "ext-vol", "Source": "/var/lib/docker/volumes/ext/_data", "Destination": "/data", "RW": False},
            {"Type": "volume", "Name": "ext-vol", "Destination": "/data", "RW": True},
            {"Type": "pipe", "Source": "", "Destination": "/pipe", "RW": False},
            {"Type": "tmpfs", "Source": "/tmp", "Destination": "/tmp", "RW": True},
        ):
            with self.subTest(bad_type=bad_type), self.assertRaisesRegex(self.refused, "unapproved_analyzer_mount_type"):
                self.ns["assert_ownership"]([self.make_analyzer(mounts=[bad_type])], [self.net()], allow_analyzer=True)

        # 4. Bind-mount alias in /proc/self/mountinfo exposing full /volume/library -> overbroad_analyzer_mount.
        alias = self.base / "alias-lib"
        alias.mkdir(mode=0o700)
        fake_mounts = [
            (alias, "0:99", Path("/vol/library")),
            (self.volume, "0:99", Path("/vol")),
            (Path("/"), "0:1", Path("/")),
        ]
        with patch.dict(self.ns, read_mounts=lambda: fake_mounts):
            alias_mount = {"Type": "bind", "Source": str(alias), "Destination": "/cas/objects", "RW": False}
            with self.assertRaisesRegex(self.refused, "overbroad_analyzer_mount"):
                self.ns["assert_ownership"]([self.make_analyzer(mounts=[alias_mount])], [self.net()], allow_analyzer=True)

        # 5. Extra socket in analyzer-sockets (e.g. management.sock) -> overbroad_analyzer_mount.
        mgmt = self.root / "analyzer-sockets/management.sock"
        mgmt.write_text("")
        with self.assertRaisesRegex(self.refused, "overbroad_analyzer_mount"):
            self.ns["assert_ownership"]([self.make_analyzer()], [self.net()], allow_analyzer=True)
        mgmt.unlink()

        # 6. Overlapping writable /state directory (owned_roots, protected, or another project) -> overlapping_analyzer_state.
        other_root = self.base / "other-project"
        other_root.mkdir(mode=0o700)
        (self.registry / "trove-nas-project.other.json").write_text(json.dumps({"root": str(other_root)}))
        for bad_state in (self.root / "state", self.volume / "state", Path("/volume1/file-store/state"), other_root / "state"):
            bad_mounts = [
                {"Type": "bind", "Source": str(self.volume / "library/cas/objects"), "Destination": "/cas/objects", "RW": False},
                {"Type": "bind", "Source": str(bad_state), "Destination": "/state", "RW": True},
            ]
            with self.subTest(bad_state=bad_state), self.assertRaisesRegex(self.refused, "overlapping_analyzer_state"):
                self.ns["assert_ownership"]([self.make_analyzer(mounts=bad_mounts)], [self.net()], allow_analyzer=True)

        # 6b. Read-only (RW: False) bind mounts to protected paths or another project's root MUST be rejected!
        for bad_ro in (Path("/volume1/file-store"), Path("/volume1/file-store/sub"), Path("/volume2/ssd/trove-daily"),
                       other_root, other_root / "sub"):
            bad_mounts = [
                {"Type": "bind", "Source": str(self.volume / "library/cas/objects"), "Destination": "/cas/objects", "RW": False},
                {"Type": "bind", "Source": str(bad_ro), "Destination": "/extra", "RW": False},
            ]
            with self.subTest(bad_ro=bad_ro), self.assertRaisesRegex(self.refused, "protected_or_invalid_root"):
                self.ns["assert_ownership"]([self.make_analyzer(mounts=bad_mounts)], [self.net()], allow_analyzer=True)

        # 7. Network attachment to <project>_default -> foreign_network_endpoint.
        with self.assertRaisesRegex(self.refused, "foreign_network_endpoint"):
            self.ns["assert_ownership"]([self.make_analyzer()], [self.net({"analyzer-cid-1": {}})], allow_analyzer=True)

        # 8. Device mismatch -> analyzer_device_mismatch.
        with self.assertRaisesRegex(self.refused, "analyzer_device_mismatch"):
            self.ns["assert_ownership"]([self.make_analyzer(devices=[])], [self.net()], allow_analyzer=True)

    def test_destructive_ops_refuse_when_managed_analyzer_is_present(self):
        analyzer = self.make_analyzer()
        self.ns["resources"] = lambda deadline=None: ([analyzer], [self.net()])
        self.ns["analyzer_policy"] = True
        with self.assertRaisesRegex(self.refused, "external_bind_reference"):
            self.ns["prune"](2, False)
        with self.assertRaisesRegex(self.refused, "external_bind_reference"):
            self.ns["prepare_ownership_change"]({"PLUGIN_ROOT": str(self.root / "plugins")}, (10001, 10001))
        (self.root / "current").write_text("r1\n")
        with self.assertRaisesRegex(self.refused, "external_bind_reference"):
            self.ns["drain_stop"](10)
        # upgrade-layout must also strictly refuse any external bind overlapping owned_roots (even a valid managed analyzer).
        deploy_bytes = Path(__file__).with_name("deploy").read_bytes()
        compose_bytes = Path(__file__).with_name("compose.yaml").read_bytes()
        (self.root / "deploy").write_bytes(deploy_bytes)
        (self.root / "deploy").chmod(0o700)
        (self.root / "compose.yaml").write_bytes(compose_bytes)
        (self.root / "compose.yaml").chmod(0o600)
        dsha = hashlib.sha256(deploy_bytes).hexdigest()
        csha = hashlib.sha256(compose_bytes).hexdigest()
        self.ns["session"]["compose_sha256"] = csha
        with self.assertRaisesRegex(self.refused, "external_bind_reference"):
            self.ns["upgrade_layout"](
                SimpleNamespace(to_deploy_sha256=dsha, from_deploy_sha256=dsha, to_compose_sha256=csha,
                                scratch_root=str(self.scratch), apply=False),
                {"deploy_sha256": dsha},
                {},
            )
        # Abort / ephemeral-down teardown also strictly refuses analyzer presence.
        (self.root / "current").unlink()
        self.ns["session"].update(ephemeral=True, admission_started=False, rolling=True)
        self.ns["resources"] = lambda deadline=None: ([analyzer], [self.net(ephemeral=True)])
        (self.root / "compose.yaml").touch()
        (self.root / "compose.rolling.yaml").touch()
        (self.root / "deploy").touch()
        (self.root / "session-manifest.json").write_text(json.dumps(self.ns["session"]))
        (self.root / "config/analyzer.json").chmod(0o600)
        for abort in (True, False):
            with self.subTest(abort=abort), self.assertRaisesRegex(self.refused, "external_bind_reference"):
                self.ns["teardown"](abort, SimpleNamespace(session="sess-1", drain_timeout=10, force_when_stopped=True))


class RollingHostUpgrade(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name).resolve()
        self.root = self.base / "stack"
        self.volume = self.base / "vol"
        self.scratch = self.base / "scratch"
        self.registry = self.base / "registry"
        self.state_dir = self.base / "analyzer-state"
        for p in (self.root / "pg", self.root / "config", self.root / "plugins", self.root / "plugins/versions",
                  self.root / "input", self.root / "releases", self.root / "slots",
                  self.root / "client-sockets", self.root / "analyzer-sockets",
                  self.volume / "library/cas/objects",
                  self.volume / "library/logs", self.scratch, self.registry, self.state_dir):
            p.mkdir(mode=0o700, parents=True, exist_ok=True)
            p.chmod(0o700)
        (self.root / "analyzer-sockets/platform.sock").write_text("")
        (self.root / "client-sockets/management.sock").write_text("")
        (self.root / "plugins/plugins.json").write_text('{"plugins":[]}')
        (self.root / "plugins/plugins.json").chmod(0o400)
        (self.root / "config/nas.json").write_text('{"plugins_file":"/plugins/plugins.json"}')
        compose_rolling = Path(__file__).with_name("compose.rolling.yaml").read_bytes()
        (self.root / "compose.rolling.yaml").write_bytes(compose_rolling)
        (self.root / "compose.rolling.yaml").chmod(0o600)
        (self.root / "compose.yaml").write_bytes(Path(__file__).with_name("compose.yaml").read_bytes())
        (self.root / "compose.yaml").chmod(0o600)
        marker_path = self.registry / "trove-nas-project.test.json"
        marker_path.write_text(json.dumps({"root": str(self.root), "rolling": True}))
        marker_path.chmod(0o600)

        self.pg_img = "sha256:" + "1" * 64
        self.img_a = "sha256:" + "a" * 64
        self.img_b = "sha256:" + "b" * 64
        self.ing_img2 = "sha256:" + "c" * 64
        self.ing_img3 = "sha256:" + "2" * 64
        self.sup_img2 = "sha256:" + "d" * 64
        self.sup_img3 = "sha256:" + "3" * 64
        self.analyzer_img = "sha256:" + "f" * 64
        self.rev_a = "a" * 40
        self.rev_b = "b" * 40
        self.rev_c = "c" * 40
        self.images = {
            img: {"Id": img, "Os": "linux", "Architecture": "amd64",
                  "Config": {"Labels": {"io.frain.trove.nas.managed": "true", "io.frain.trove.nas.revision": rev}}}
            for img, rev in (
                (self.img_a, self.rev_a), (self.img_b, self.rev_b),
                (self.ing_img2, self.rev_b), (self.ing_img3, self.rev_c),
                (self.sup_img2, self.rev_b), (self.sup_img3, self.rev_c),
            )
        }
        (self.root / "config/analyzer.json").write_text(json.dumps({
            "image": self.analyzer_img, "devices": ["/dev/dri/renderD128"],
        }))
        (self.root / "config/analyzer.json").chmod(0o600)

        self.write_release("r1", self.img_a)
        self.write_release("r2", self.img_b, base="r1")
        (self.root / "current").write_text("r1\n")
        (self.root / "active_slot").write_text("blue\n")

        self.clock = 0.0
        self.epoch = 10
        self.lock_holder = "inst-a-1"
        self.db_holder = "inst-a-1"
        self.dual_writes = []
        self.confirmed_writes = ["write-a-0"]
        self.events = []
        self.faults = {}
        self.next_inst = 2
        self.ingress_slot = "blue"
        self.ingress_held = False
        self.ingress_hold_expires = 0.0
        self.ingress_hold_calls = []
        self.ingress_inflight = [0]
        self.ingress_health_ports = {"test-ingress-1": "127.0.0.1:8788"}
        self.ingress_health_envs = {"test-ingress-1": {"TROVE_HEALTH_PORT": "8788", "TROVE_INGRESS_HEALTH_LISTEN": "127.0.0.1:8788"}}
        self.next_ingress_inst = 2
        self.ingress_instances = {
            "test-ingress-1": {
                "instance_id": "ing-1",
                "instance_control_socket": "/slots/ingress-instance-ing-1.sock",
                "healthy": True,
                "draining": False,
                "handed_off": False,
                "inflight": None,
                "active_connections": None,
                "last_stream_activity_ms": [0],
            }
        }
        self.ingress_shared_owner = "test-ingress-1"
        self.ingress_handoff_control_owner = None
        self.slot_health_ports = {"test-nas-blue-1": "127.0.0.1:8788"}
        self.slot_health_envs = {"test-nas-blue-1": {"TROVE_HEALTH_PORT": "8788", "TROVE_NAS_HEALTH_LISTEN": "127.0.0.1:8788"}}
        self.sup_transfers = {"test-worker-supervisor-1": [2, 1, 0], "test-worker-supervisor-next-1": [0]}
        self.sup_draining = {}
        self.active_sup_socket = "/slots/worker-supervisor.sock"
        self.compose_starts = []
        self.drain_active = False
        self.drain_ready = True
        self.plugin_versions = []

        self.managed_labels = {
            "io.frain.trove.nas.managed": "true",
            "io.frain.trove.nas.project": "test",
            "io.frain.trove.nas.session": "sess-roll",
            "io.frain.trove.nas.ephemeral": "false",
            "com.docker.compose.project": "test",
        }
        self.containers = {
            "test-pg-1": self._mk_container("test-pg-1", "pg", self.pg_img),
            "test-ingress-net-1": self._mk_container("test-ingress-net-1", "ingress-net", self.img_a),
            "test-worker-net-1": self._mk_container("test-worker-net-1", "worker-net", self.img_a),
            "test-ingress-1": self._mk_container("test-ingress-1", "ingress", self.img_a),
            "test-worker-supervisor-1": self._mk_container("test-worker-supervisor-1", "worker-supervisor", self.img_a),
            "test-nas-blue-1": self._mk_container("test-nas-blue-1", "nas-blue", self.img_a),
            "analyzer-1": {
                "Id": "analyzer-1", "Name": "/media-analyzer", "Image": self.analyzer_img,
                "Config": {"Labels": {"io.frain.trove.nas.managed": "true",
                                      "io.frain.trove.nas.role": "media-analyzer",
                                      "io.frain.trove.nas.project": "test"}},
                "HostConfig": {"RestartPolicy": {"Name": "unless-stopped"},
                               "Devices": [{"PathOnHost": "/dev/dri/renderD128", "PathInContainer": "/dev/dri/renderD128"}]},
                "State": {"Running": True, "Status": "running", "Pid": 9999, "StartedAt": "2026-12-19T00:00:00Z"},
                "Mounts": [
                    {"Type": "bind", "Source": str(self.volume / "library/cas/objects"), "Destination": "/cas/objects", "RW": False},
                    {"Type": "bind", "Source": str(self.root / "analyzer-sockets"), "Destination": "/analyzer-sockets", "RW": True},
                    {"Type": "bind", "Source": str(self.state_dir), "Destination": "/state", "RW": True},
                ],
            },
        }
        self.containers["test-worker-supervisor-1"]["Config"]["Cmd"] = [
            "--config", "/config/nas.json", "worker-supervisor", "--socket", self.active_sup_socket]
        self.slot_meta = {
            "test-nas-blue-1": {
                "slot": "blue", "role": "active", "standby_ready": True, "holds_root_lock": True,
                "writer_epoch": self.epoch, "instance_id": "inst-a-1", "build_digest": "build-a",
                "pid": 1, "inflight_requests": 0, "active_connections": 0,
            }
        }
        self.networks = [{
            "Id": "test_default", "Name": "test_default", "Labels": dict(self.managed_labels),
            "Containers": {cid: {} for cid in self.containers if cid != "analyzer-1"},
        }]
        self.ns = deploy_namespace()
        self.ns.update(
            root=self.root, volume_root=self.volume, scratch_root=self.scratch,
            registry=self.registry, marker=self.registry / "trove-nas-project.test.json",
            project="test",
            session=dict(project="test", root=str(self.root), volume_root=str(self.volume),
                         scratch_root=str(self.scratch), session="sess-roll", ephemeral=False,
                         rolling=True, rolling_compose_sha256=hashlib.sha256(compose_rolling).hexdigest(),
                         compose_sha256=hashlib.sha256((self.root / "compose.yaml").read_bytes()).hexdigest(),
                         created_dirs={"scratch": self.scratch.stat().st_ino,
                                       "slots": (self.root / "slots").stat().st_ino,
                                       "client-sockets": (self.root / "client-sockets").stat().st_ino,
                                       "analyzer-sockets": (self.root / "analyzer-sockets").stat().st_ino}),
            object_identity=lambda p: p.stat().st_ino,
            read_mounts=lambda: [],
            guard_tree=lambda p: None,
            available_bytes=lambda p: self.ns["SCRATCH_MIN_FREE_BYTES"],
            resolve_db_volume_shared_path=lambda *a: None,
            valid_images=lambda r: None,
            resolve_nas_ugid=lambda img, *a: (None, None),
            docker=self.fake_docker,
            resources=lambda deadline=None: (list(self.containers.values()), list(self.networks)),
            time=SimpleNamespace(monotonic=lambda: self.clock, sleep=self._advance),
            facts={},
        )
        self.refused = self.ns["Refused"]

    def _advance(self, seconds):
        self.clock += max(0.0, seconds)

    def _mk_container(self, cid, service, image, restart="unless-stopped"):
        mounts = []
        specs = []
        if service in ("nas-blue", "nas-green"):
            mounts.append({"Type": "bind", "Source": str(self.root / "plugins"), "Destination": "/plugins", "RW": False})
        if service in ("worker-supervisor", "worker-supervisor-next"):
            mounts.append({"Type": "bind", "Source": str(self.scratch), "Destination": "/scratch", "RW": True})
            specs.append({"Type": "bind", "Source": str(self.scratch), "Target": "/scratch", "BindOptions": {}})
        return {
            "Id": cid, "Name": "/" + cid, "Image": image,
            "Config": {"Labels": {**self.managed_labels, "com.docker.compose.service": service}},
            "HostConfig": {"RestartPolicy": {"Name": restart}, "Mounts": specs},
            "State": {"Running": True, "Status": "running", "StartedAt": f"t-{self.clock}-{cid}", "ExitCode": 0},
            "Mounts": mounts,
        }

    def write_release(self, name, nas_image, base=None, owner=None):
        lines = [
            "COMPOSE_PROJECT_NAME=test", f"NAS_IMAGE={nas_image}", f"PG_IMAGE={self.pg_img}",
            f"INGRESS_IMAGE={nas_image}", f"WORKER_SUPERVISOR_IMAGE={nas_image}",
            f"PG_ROOT={self.root}/pg", f"VOLUME_ROOT={self.volume}", f"SCRATCH_ROOT={self.scratch}",
            f"CONFIG_ROOT={self.root}/config", f"PLUGIN_ROOT={self.root}/plugins", f"INPUT_ROOT={self.root}/input",
            f"SLOTS_ROOT={self.root}/slots", f"CLIENT_SOCKETS_ROOT={self.root}/client-sockets",
            f"ANALYZER_SOCKETS_ROOT={self.root}/analyzer-sockets",
            "LAN_IP=127.0.0.1", "LAN_PORT=8787", "TROVE_EPHEMERAL=false", "TROVE_SESSION_ID=sess-roll",
            "VERIFY_PLUGINS_MANIFEST=true",
        ]
        if base:
            lines.append(f"BASE_RELEASE={base}")
        if owner:
            lines.extend([f"TROVE_UID={owner[0]}", f"TROVE_GID={owner[1]}"])
        ep = self.root / "releases" / f"{name}.env"
        ep.write_text("\n".join(lines) + "\n")
        ep.chmod(0o400)

    def _check_single_writer(self):
        holders = [cid for cid, meta in self.slot_meta.items()
                   if meta.get("holds_root_lock") and self.containers.get(cid, {}).get("State", {}).get("Running")]
        if len(holders) > 1:
            self.dual_writes.append(list(holders))

    def fake_docker(self, *args, stdin=None, timeout=None):
        if args[:2] == ("image", "inspect"):
            img = args[-1]
            if "--format" in args:
                return (img + "\n").encode()
            if img not in self.images:
                raise subprocess.CalledProcessError(1, args)
            return json.dumps([self.images[img]]).encode()
        if args[:2] == ("container", "inspect"):
            return json.dumps([self.containers[cid] for cid in args[2:]]).encode()
        if args[0] == "update":
            policy = args[1].removeprefix("--restart=")
            cid = args[2]
            if self.faults.get("fail_update_policy_cid") == cid:
                self.events.append(("update-failed", cid, policy))
                raise subprocess.CalledProcessError(1, args)
            self.containers[cid]["HostConfig"]["RestartPolicy"]["Name"] = policy
            self.events.append(("update", cid, policy))
            return cid.encode()
        if args[0] == "stop":
            cid = args[-1]
            self.containers[cid]["State"].update(Running=False, Status="exited", ExitCode=0)
            self.ingress_health_ports.pop(cid, None)
            self.slot_health_ports.pop(cid, None)
            if self.ingress_shared_owner == cid:
                self.ingress_shared_owner = None
            if self.ingress_handoff_control_owner == cid:
                self.ingress_handoff_control_owner = None
            if cid in self.slot_meta:
                self.slot_meta[cid]["holds_root_lock"] = False
                if self.lock_holder == self.slot_meta[cid]["instance_id"]:
                    self.lock_holder = None
            self.events.append(("stop", cid))
            return cid.encode()
        if args[0] == "rm":
            cid = args[-1]
            self.containers.pop(cid, None)
            self.slot_meta.pop(cid, None)
            self.ingress_health_ports.pop(cid, None)
            self.slot_health_ports.pop(cid, None)
            self.ingress_instances.pop(cid, None)
            if self.ingress_shared_owner == cid:
                self.ingress_shared_owner = None
            if self.ingress_handoff_control_owner == cid:
                self.ingress_handoff_control_owner = None
            self.networks[0]["Containers"].pop(cid, None)
            self.events.append(("rm", cid))
            return cid.encode()
        if args[0] == "compose":
            if "stop" in args:
                self.events.append(("compose-stop", args))
                for cid, c in self.containers.items():
                    if cid != "analyzer-1":
                        c["State"].update(Running=False, Status="exited", ExitCode=0)
                        self.ingress_health_ports.pop(cid, None)
                        self.slot_health_ports.pop(cid, None)
                        if cid in self.slot_meta:
                            self.slot_meta[cid]["holds_root_lock"] = False
                return b"stopped"
            override = json.loads(stdin.decode()) if stdin else {}
            svc = args[-1]
            self.events.append(("compose", svc))
            svc_cfg = (override.get("services") or {}).get(svc, {})
            self.compose_starts.append((svc, svc_cfg, os.environ.get("WORKER_SUPERVISOR_SOCKET")))
            img = svc_cfg.get("image", self.img_a if svc == "worker-net" else self.img_b)
            restart = svc_cfg.get("restart", "unless-stopped" if svc == "worker-net" else "no")
            cid = f"test-{svc}-1"
            if svc in ("nas-blue", "nas-green", "worker-supervisor", "worker-supervisor-next"):
                wn = self.containers.get("test-worker-net-1")
                if not (wn and wn["State"].get("Running")):
                    raise subprocess.CalledProcessError(1, args)
            if svc in ("ingress", "ingress-next"):
                cmd = svc_cfg.get("command") or []
                listen = cmd[cmd.index("--health-listen") + 1] if "--health-listen" in cmd else "127.0.0.1:8788"
                for other_cid, other_listen in self.ingress_health_ports.items():
                    if other_cid != cid and self.containers.get(other_cid, {}).get("State", {}).get("Running") and other_listen == listen:
                        raise subprocess.CalledProcessError(1, args)
                self.ingress_health_ports[cid] = listen
                self.ingress_health_envs[cid] = dict(svc_cfg.get("environment") or {})
                handoff_recv = "--handoff-receive" in cmd
                inst_id = f"ing-{self.next_ingress_inst}"
                self.next_ingress_inst += 1
                self.ingress_instances[cid] = {
                    "instance_id": inst_id,
                    "instance_control_socket": f"/slots/ingress-instance-{inst_id}.sock",
                    "healthy": not handoff_recv,
                    "draining": False,
                    "handed_off": False,
                    "inflight": None,
                    "active_connections": None,
                    "last_stream_activity_ms": [0],
                }
                if handoff_recv:
                    self.ingress_handoff_control_owner = cid
                else:
                    self.ingress_shared_owner = cid
            if svc in ("nas-blue", "nas-green"):
                cmd = svc_cfg.get("command") or []
                default_listen = "127.0.0.1:8788" if svc == "nas-blue" else "127.0.0.1:18788"
                listen = cmd[cmd.index("--health-listen") + 1] if "--health-listen" in cmd else default_listen
                for other_cid, other_listen in self.slot_health_ports.items():
                    if other_cid != cid and self.containers.get(other_cid, {}).get("State", {}).get("Running") and other_listen == listen:
                        raise subprocess.CalledProcessError(1, args)
                self.slot_health_ports[cid] = listen
                self.slot_health_envs[cid] = dict(svc_cfg.get("environment") or {})
            self.containers[cid] = self._mk_container(cid, svc, img, restart=restart)
            self.containers[cid]["Config"]["Cmd"] = svc_cfg.get("command")
            if svc in ("worker-supervisor", "worker-supervisor-next") and "scratch_fault" in self.faults:
                self.faults["scratch_fault"](self.containers[cid])
            self.networks[0]["Containers"][cid] = {}
            if svc in ("nas-blue", "nas-green"):
                slot = svc.removeprefix("nas-")
                self.next_inst += 1
                digest = "build-b" if img == self.img_b else "build-a"
                self.slot_meta[cid] = {
                    "slot": slot, "role": "standby",
                    "standby_ready": not self.faults.get("never_ready", False),
                    "holds_root_lock": bool(self.faults.get("standby_takes_lock", False)),
                    "writer_epoch": self.epoch, "instance_id": f"inst-{slot}-{self.next_inst}",
                    "build_digest": digest, "pid": 1,
                    "inflight_requests": 0, "active_connections": 0,
                }
                if self.faults.get("warmup_exit"):
                    self.containers[cid]["State"].update(Running=False, Status="exited", ExitCode=1)
            return b"ok"
        if args[0] == "exec":
            cid = args[1]
            if args[2] == "/bin/sh":
                self.assertEqual(args[3:], ("-ec", "test -d /scratch && test -w /scratch && test -x /scratch"))
                self.events.append(("scratch-check", cid))
                if self.faults.get("scratch_denied"):
                    raise subprocess.CalledProcessError(1, args)
                return b""
            if args[2] == "/usr/local/bin/trove-healthcheck":
                self.events.append(("healthcheck", cid))
                if not self.containers.get(cid, {}).get("State", {}).get("Running"):
                    raise subprocess.CalledProcessError(1, args)
                if cid in self.ingress_health_ports:
                    port = self.ingress_health_ports[cid].rsplit(":", 1)[1]
                    self.assertEqual(self.ingress_health_envs[cid].get("TROVE_HEALTH_PORT"), port)
                if cid in self.slot_health_ports:
                    port = self.slot_health_ports[cid].rsplit(":", 1)[1]
                    self.assertEqual(self.slot_health_envs[cid].get("TROVE_HEALTH_PORT"), port)
                if self.faults.get("fail_healthcheck_once") and cid.startswith("test-nas-green"):
                    self.faults["fail_healthcheck_once"] = False
                    raise subprocess.CalledProcessError(1, args)
                return b""
            if args[2] == "trove":
                self.events.append(("plugin-list", cid))
                items = [{"pluginId": v["plugin_id"], "artifact": v["artifact"]} for v in self.plugin_versions if v["current"]]
                return json.dumps({"plugins": items}).encode()
            self.assertEqual(args[2:6], ("trove-nas", "--config", "/config/nas.json", "rollout"))
            cmd, rest = args[6], args[7:]
            self.events.append((cmd, cid, *rest))
            if cmd == "plugin-status":
                return json.dumps({
                    "versions": self.plugin_versions, "retired": "",
                    "capacity": {"limit": 32, "resident": len(self.plugin_versions), "starting": 0, "exiting": 0,
                                 "reserved": 0, "executor_replicas": 0, "stored_only": 0, "reclaimable": 0,
                                 "processes_per_update": 1},
                }).encode()
            if cmd == "plugin-select":
                pid_arg, art_arg = rest[0], rest[1]
                for row in self.plugin_versions:
                    if row["plugin_id"] == pid_arg:
                        row["current"] = row["artifact"] == art_arg
                return json.dumps({
                    "versions": self.plugin_versions, "retired": "",
                    "capacity": {"limit": 32, "resident": len(self.plugin_versions), "starting": 0, "exiting": 0,
                                 "reserved": 0, "executor_replicas": 0, "stored_only": 0, "reclaimable": 0,
                                 "processes_per_update": 1},
                }).encode()
            if cmd == "executor-status":
                return json.dumps({
                    "versions": [{"version": "builtin", "current": True, "healthy": True,
                                  "active": 0, "pending": 0, "oldest_ms": None, "blockers": []}],
                    "retired": "",
                }).encode()
            if cmd == "host-epoch":
                if self.faults.get("no_host_epoch"):
                    raise subprocess.CalledProcessError(2, args)
                return json.dumps({"writer_epoch": self.epoch, "writer_holder_id": self.db_holder}).encode()
            if cmd == "host-status":
                if self.faults.get("timeout_host_status_cid") == cid:
                    raise subprocess.TimeoutExpired(args, timeout or 5)
                meta = dict(self.slot_meta[cid])
                if not self.faults.get("omit_active_supervisor_socket"):
                    meta["active_supervisor_socket"] = self.active_sup_socket
                if self.faults.get("recheck_still_locked") and meta["role"] == "demoted":
                    meta["holds_root_lock"] = True
                if self.faults.get("status_reports_db_epoch"):
                    meta["db_writer_epoch"] = self.epoch
                    meta["db_writer_holder_id"] = self.db_holder
                return json.dumps(meta).encode()
            if cmd == "host-handoff-prepare":
                if self.faults.get("check_pending_before_demote"):
                    pj = self.root / "pending-rollback.json"
                    self.assertTrue(pj.is_file())
                    self.assertEqual(json.loads(pj.read_text())["phase"], "pre_demote")
                if delay := self.faults.get("demote_delay_s"):
                    self.clock += delay
                meta = self.slot_meta[cid]
                if self.faults.get("timeout_prepare_after_demote"):
                    meta["role"] = "demoted"
                    meta["holds_root_lock"] = False
                    self.lock_holder = None
                    if self.faults.get("timeout_status_after_prepare"):
                        self.faults["timeout_host_status_cid"] = cid
                    raise subprocess.TimeoutExpired(args, timeout or 30)
                if self.faults.get("lost_prepare_reply"):
                    raise subprocess.CalledProcessError(1, args)
                if self.faults.get("prepare_keeps_lock"):
                    return json.dumps(dict(meta, role="active", holds_root_lock=True)).encode()
                meta["role"] = "demoted"
                meta["holds_root_lock"] = False
                self.lock_holder = None
                return json.dumps(meta).encode()
            if cmd == "host-resume":
                if self.faults.get("timeout_resume"):
                    raise subprocess.TimeoutExpired(args, timeout or 5)
                meta = self.slot_meta[cid]
                meta["role"] = "active"
                meta["holds_root_lock"] = True
                self.lock_holder = meta["instance_id"]
                return json.dumps(meta).encode()
            if cmd == "host-promote":
                if delay := self.faults.get("promote_delay_s"):
                    self.clock += delay
                if self.faults.get("fail_promote_slot") == self.slot_meta[cid]["slot"]:
                    raise subprocess.CalledProcessError(1, args)
                exp_epoch = int(rest[rest.index("--expected-prev-epoch") + 1])
                exp_holder = rest[rest.index("--previous-holder-id") + 1]
                self.assertEqual(exp_epoch, self.epoch)
                self.assertEqual(exp_holder, self.db_holder)
                self.assertIsNone(self.lock_holder, "dual writer promoted while lock held!")
                meta = self.slot_meta[cid]
                if self.faults.get("crash_after_db_advance") and meta["slot"] == "green":
                    self.faults["crash_after_db_advance"] = False
                    self.epoch += 1
                    self.db_holder = meta["instance_id"]
                    meta["writer_epoch"] = self.epoch
                    self.containers[cid]["State"].update(Running=False, Status="exited", ExitCode=1)
                    raise subprocess.CalledProcessError(1, args)
                self.epoch += 1
                meta["role"] = "active"
                meta["holds_root_lock"] = True
                meta["writer_epoch"] = self.epoch
                self.lock_holder = meta["instance_id"]
                self.db_holder = meta["instance_id"]
                self._check_single_writer()
                if self.faults.get("candidate_writes_on_promote") and meta["slot"] == "green":
                    self.confirmed_writes.append(f"write-b-epoch-{self.epoch}")
                return json.dumps(meta).encode()
            if cmd == "host-demote":
                meta = self.slot_meta[cid]
                meta["role"] = "demoted"
                meta["holds_root_lock"] = False
                if self.lock_holder == meta["instance_id"]:
                    self.lock_holder = None
                return json.dumps(meta).encode()
            if cmd == "drain-begin":
                self.drain_active = True
                self.drain_interval = int(rest[0]) / 1000.0
                self.drain_expires = self.clock + self.drain_interval
                return json.dumps({"token": "tok-roll", "active": 0, "queued": 0, "routes": 0,
                                   "ready": self.drain_ready, "remaining_ms": int(rest[0])}).encode()
            if cmd == "drain-status":
                self.assertTrue(self.drain_active)
                self.assertEqual(tuple(rest), ("--renew", "tok-roll"))
                if self.faults.get("lost_renewal"):
                    self.clock = self.drain_expires
                    raise subprocess.CalledProcessError(1, args)
                self.assertLess(self.clock, self.drain_expires)
                self.drain_expires = self.clock + self.drain_interval
                rem_ms = int(self.drain_interval * 1000)
                return json.dumps({"token": "tok-roll", "renewed": True, "active": 0 if self.drain_ready else 1,
                                   "queued": 0, "routes": 0, "ready": self.drain_ready, "remaining_ms": rem_ms}).encode()
            if cmd == "drain-resume":
                self.assertEqual(rest[0], "tok-roll")
                self.drain_active = False
                return json.dumps({"token": "tok-roll", "resumed": True}).encode()
            if cmd == "ingress-hold":
                max_ms = int(rest[1])
                self.assertLessEqual(max_ms, 180_000)
                if self.faults.get("lost_ingress_hold_reply"):
                    self.ingress_held = True
                    self.ingress_hold_expires = self.clock + max_ms / 1000.0
                    self.ingress_hold_calls.append((cid, max_ms, self.clock))
                    if self.faults.get("hold_fault_demote_old"):
                        old_cid = self.faults["hold_fault_demote_old"]
                        self.slot_meta[old_cid]["holds_root_lock"] = False
                        self.lock_holder = None
                    if self.faults.get("hold_fault_timeout_host_status_cid"):
                        self.faults["timeout_host_status_cid"] = self.faults["hold_fault_timeout_host_status_cid"]
                    raise subprocess.TimeoutExpired(args, timeout or 30)
                self.ingress_held = True
                self.ingress_hold_expires = self.clock + max_ms / 1000.0
                self.ingress_hold_calls.append((cid, max_ms, self.clock))
                return json.dumps({"held": True, "max_ms": max_ms}).encode()
            if cmd == "ingress-release-hold":
                if self.faults.get("fail_ingress_release_hold"):
                    raise subprocess.TimeoutExpired(args, timeout or 5)
                self.ingress_held = False
                return json.dumps({"held": False}).encode()
            if cmd == "ingress-switch":
                if self.faults.get("assert_hold_not_expired_on_switch"):
                    self.assertTrue(self.ingress_held)
                    self.assertLess(self.clock, self.ingress_hold_expires,
                                    f"ingress hold expired before switch: clock={self.clock} expires={self.ingress_hold_expires}")
                self.ingress_slot = rest[0]
                self.ingress_held = False
                if self.faults.get("post_switch_crash_candidate") and self.ingress_slot == "green":
                    self.faults["post_switch_crash_candidate"] = False
                    cand = "test-nas-green-1"
                    self.containers[cand]["State"].update(Running=False, Status="exited", ExitCode=137)
                    self.slot_meta[cand]["holds_root_lock"] = False
                    if self.lock_holder == self.slot_meta[cand]["instance_id"]:
                        self.lock_holder = None
                return json.dumps({"active_slot": self.ingress_slot, "switched": True}).encode()
            if cmd == "ingress-status":
                sock = "/slots/ingress-control.sock"
                for flag in ("--socket", "--control-socket"):
                    if flag in rest:
                        sock = rest[rest.index(flag) + 1]
                if sock in (self.faults.get("timeout_ingress_status_sockets") or ()):
                    raise subprocess.TimeoutExpired(args, timeout or 5)
                if sock == "/slots/ingress-control.sock" and self.faults.get("delay_shared_takeover_polls", 0) > 0:
                    self.faults["delay_shared_takeover_polls"] -= 1
                    raise subprocess.CalledProcessError(1, args)
                owner_cid = None
                if sock == "/slots/ingress-control.sock":
                    owner_cid = self.ingress_shared_owner
                elif sock == "/slots/ingress-handoff-control.sock":
                    owner_cid = self.ingress_handoff_control_owner
                else:
                    for icid, imeta in self.ingress_instances.items():
                        if imeta["instance_control_socket"] == sock:
                            owner_cid = icid
                            break
                if owner_cid is None or not self.containers.get(owner_cid, {}).get("State", {}).get("Running"):
                    raise subprocess.CalledProcessError(1, args)
                if owner_cid in (self.faults.get("timeout_ingress_priv_cids") or ()) and sock not in ("/slots/ingress-control.sock", "/slots/ingress-handoff-control.sock"):
                    raise subprocess.TimeoutExpired(args, timeout or 5)
                meta = self.ingress_instances[owner_cid]
                if meta["inflight"] is not None:
                    q = meta["inflight"]
                    inflight = q.pop(0) if len(q) > 1 else q[0]
                elif meta["draining"]:
                    inflight = self.ingress_inflight.pop(0) if len(self.ingress_inflight) > 1 else self.ingress_inflight[0]
                else:
                    inflight = 0
                if meta["active_connections"] is not None:
                    cq = meta["active_connections"]
                    conns = cq.pop(0) if len(cq) > 1 else cq[0]
                else:
                    conns = inflight
                aq = meta["last_stream_activity_ms"]
                act_ms = aq.pop(0) if len(aq) > 1 else aq[0]
                return json.dumps({
                    "active_slot": self.ingress_slot,
                    "healthy": meta["healthy"],
                    "pid": 1,
                    "instance_id": meta["instance_id"],
                    "instance_control_socket": meta["instance_control_socket"],
                    "inflight": inflight,
                    "active_connections": conns,
                    "draining": meta["draining"],
                    "handed_off": meta["handed_off"],
                    "held": self.ingress_held if owner_cid == self.ingress_shared_owner else False,
                    "expired_fenced": False,
                    "last_stream_activity_ms": act_ms,
                }).encode()
            if cmd == "ingress-handoff":
                if self.faults.get("fail_handoff_before_transfer"):
                    raise subprocess.TimeoutExpired(args, timeout or 30)
                next_cid = self.ingress_handoff_control_owner
                if next_cid is None or not self.containers.get(next_cid, {}).get("State", {}).get("Running"):
                    raise subprocess.CalledProcessError(1, args)
                self.ingress_instances[cid]["handed_off"] = True
                self.ingress_instances[cid]["draining"] = True
                self.ingress_instances[next_cid]["healthy"] = True
                self.ingress_shared_owner = next_cid
                self.ingress_handoff_control_owner = None
                if n := self.faults.pop("delay_shared_takeover_after_handoff", 0):
                    self.faults["delay_shared_takeover_polls"] = n
                if self.faults.get("lost_handoff_reply_after_transfer"):
                    raise subprocess.TimeoutExpired(args, timeout or 30)
                if self.faults.get("handoff_ambiguous_shared_unreachable"):
                    self.faults.setdefault("timeout_ingress_status_sockets", set()).add("/slots/ingress-control.sock")
                    raise subprocess.TimeoutExpired(args, timeout or 30)
                return json.dumps({"handed_off": True, "fd_transferred": True, "active_slot": self.ingress_slot}).encode()
            if cmd == "worker-supervisor-drain":
                queue = self.sup_transfers.get(cid, [0])
                self.sup_draining[cid] = True
                return json.dumps({"active_transfers": queue[0], "draining": True}).encode()
            if cmd == "worker-supervisor-resume":
                queue = self.sup_transfers.get(cid, [0])
                self.sup_draining[cid] = False
                return json.dumps({"active_transfers": queue[0], "draining": False}).encode()
            if cmd == "transfer-status":
                queue = self.sup_transfers.get(cid, [0])
                rem = queue.pop(0) if len(queue) > 1 else queue[0]
                return json.dumps({"active_transfers": rem, "healthy": True,
                                   "draining": self.sup_draining.get(cid, False)}).encode()
            if cmd == "worker-supervisor-switch":
                if self.faults.get("fail_supervisor_switch_before_commit"):
                    raise subprocess.TimeoutExpired(args, timeout or 30)
                self.active_sup_socket = rest[0]
                if self.faults.get("lost_supervisor_switch_after_commit"):
                    raise subprocess.TimeoutExpired(args, timeout or 30)
                if self.faults.get("fail_supervisor_switch_ambiguous_host_unreachable"):
                    self.faults["timeout_host_status_cid"] = cid
                    raise subprocess.TimeoutExpired(args, timeout or 30)
                return json.dumps({"socket": self.active_sup_socket, "switched": True}).encode()
        raise AssertionError(f"unexpected docker call: {args}")

    def _publisher(self):
        import datetime as dt

        class Clock(dt.datetime):
            @classmethod
            def now(cls, tz):
                return cls(2030, 1, 1, tzinfo=tz) + dt.timedelta(seconds=self.clock)

        deploy = self.root / "deploy"
        deploy.write_bytes(Path(__file__).with_name("deploy").read_bytes())
        deploy.chmod(0o700)
        self.images[self.pg_img] = dict(Id=self.pg_img, Architecture="amd64", Os="linux")
        self.ns.update(SCRIPT=deploy, image_ids=lambda: set(self.images),
                       datetime=SimpleNamespace(datetime=Clock, timezone=dt.timezone, timedelta=dt.timedelta))
        ids = {name: self.ns["bind_path"](name).stat().st_ino
               for name in (".", *self.ns["BINDS"], *self.ns["ROLLING_BINDS"])}
        self.ns["session"]["created_dirs"] = ids
        self.ns["save_session"]()
        reg = dict(root=str(self.root), volume_root=str(self.volume), scratch_root=str(self.scratch),
                   rolling=True, deploy_sha256=self.ns["sha256_file"](deploy), root_identity=ids["."],
                   volume_identity=ids["volume"], scratch_identity=ids["scratch"])
        self.ns["marker"].write_text(json.dumps(reg))
        self.ns["write_committed_slot"](self.ns["build_committed_slot"](self.ns["read_env"](self.root / "releases/r1.env")))
        (self.root / "releases/r2.env").unlink()

        self.book = self.registry / "trove-nas-operations.test.json"
        self.token = os.urandom(32).hex()
        self.grant = SimpleNamespace(operation_id="register", project="test", session="sess-roll",
                                     dry_run=True, apply=False)
        self.request = dict(publisher_token=self.token, expires_at="2030-01-01T00:10:00Z")

    def _register(self):
        report = self._formal_call("rolling-publisher")
        self.assertEqual(report["operation_state"], "unregistered")
        self.grant.dry_run, self.grant.apply = False, True
        self.request["plan_sha256"] = report["plan_sha256"]
        return self._formal_call("rolling-publisher")

    def _formal(self, drain_timeout=30):
        self._publisher()
        self.assertEqual(self._register()["operation_state"], "registered")
        self._formal_stage("one", "r2", drain_timeout)

    def _formal_prepare(self, operation, release, drain_timeout=1):
        self.grant = SimpleNamespace(operation_id=operation, project="test", session="sess-roll", release=release,
                                     dry_run=True, apply=False, rollback_target=release is None,
                                     drain_timeout=drain_timeout, analyzer_image=None)
        candidate = None
        if release:
            image, revision = (self.img_b, self.rev_b) if release == "r2" else (self.img_a, self.rev_a)
            candidate = dict(nas_image=image, revision=revision, manifest_sha256="3" * 64)
        self.request = dict(publisher_token=self.token, candidate=candidate, expires_at="2030-01-01T00:10:00Z")
        plan = self._formal_call("rolling-prepare")
        self.assertEqual(plan["operation_state"], "prepared")
        self.assertNotIn("namespace", plan)
        self.grant.dry_run, self.grant.apply = False, True
        del self.request["expires_at"]
        self.request["plan_sha256"] = plan["plan_sha256"]

    def _formal_stage(self, operation, release, drain_timeout=1):
        self._formal_prepare(operation, release, drain_timeout)
        self.assertEqual(self._formal_call("rolling-prepare")["operation_state"], "staged")

    def _formal_call(self, action="rolling-deploy"):
        self.ns["facts"] = {}
        with io.BufferedReader(io.BytesIO(json.dumps(self.request).encode() + b"\n")) as stream, \
                patch.dict(self.ns, SOURCE=stream), self.ns["managed_analyzer_policy"](True):
            self.ns["HostHandoff"](self.grant).operate(action)
            return self.ns["facts"].copy()

    def test_formal_publisher_read_only_preview_stable_binding_and_single_enrollment(self):
        self._publisher()
        marker = self.ns["marker"]
        original = marker.read_bytes()
        first = self._formal_call("rolling-publisher")
        self._advance(5)
        self.assertEqual(first, self._formal_call("rolling-publisher"))
        self.assertEqual(first["plan"]["writer_id"], hashlib.sha256(bytes.fromhex(self.token)).hexdigest())
        self.assertEqual(first["plan"]["writer_generation"], 1)
        self.assertEqual(first["plan"]["scope"], "rolling-publisher")
        self.assertEqual(first["plan_sha256"], self.ns["operation_digest"](first["plan"]))
        self.assertEqual(marker.read_bytes(), original)
        self.assertFalse(self.book.exists())
        receipt = self._register()
        self.assertEqual(receipt["plan_sha256"], first["plan_sha256"])
        with self.assertRaisesRegex(self.refused, "operation_already_exists"):
            self._formal_call("rolling-publisher")
        saved = marker.read_bytes(), self.book.read_bytes()
        self.grant.dry_run, self.grant.apply = True, False
        del self.request["plan_sha256"]
        self.assertEqual(self._formal_call("rolling-publisher")["operation_state"], "registered")
        self.request["publisher_token"] = os.urandom(32).hex()
        with self.assertRaisesRegex(self.refused, "writer_not_designated"):
            self._formal_call("rolling-publisher")
        self.assertEqual((marker.read_bytes(), self.book.read_bytes()), saved)
        self.assertNotIn(self.token, json.dumps([first, receipt]))
        with self.assertRaisesRegex(self.refused, "operation_already_exists"):
            self._formal_prepare("register", "r2")
        self._formal_stage("release", "r2")
        for path in self.registry.iterdir():
            self.assertNotIn(self.token.encode(), path.read_bytes())

    def test_formal_publisher_rejects_wrong_scope_expiry_or_proof_without_writes(self):
        self._publisher()
        marker = self.ns["marker"]
        original = marker.read_bytes()
        with patch.dict(self.ns["session"], ephemeral=True), self.assertRaisesRegex(
                self.refused, "formal_rolling_session_required"):
            self._formal_call("rolling-publisher")
        for bad in ("", "A" * 64, "f" * 63, "g" * 64, None):
            with patch.dict(self.request, publisher_token=bad), self.assertRaisesRegex(
                    self.refused, "invalid_handoff_request"):
                self._formal_call("rolling-publisher")
        preview = self._formal_call("rolling-publisher")
        self.grant.dry_run, self.grant.apply = False, True
        self.request["plan_sha256"] = preview["plan_sha256"]
        for change in (dict(publisher_token=os.urandom(32).hex()), dict(expires_at="2030-01-01T00:20:00Z"),
                       dict(plan_sha256="f" * 64)):
            with patch.dict(self.request, change), self.assertRaisesRegex(self.refused, "approval_mismatch"):
                self._formal_call("rolling-publisher")
        with patch.object(self.grant, "operation_id", "other"), self.assertRaisesRegex(
                self.refused, "approval_mismatch"):
            self._formal_call("rolling-publisher")
        self._advance(600)
        with self.assertRaisesRegex(self.refused, "approval_expired"):
            self._formal_call("rolling-publisher")
        self.assertEqual(marker.read_bytes(), original)
        self.assertFalse(self.book.exists())

    def test_formal_legacy_or_orphaned_registry_is_never_replaced(self):
        self._publisher()
        with self.assertRaisesRegex(self.refused, "publisher_not_registered"):
            self._formal_call("rolling-prepare")
        marker = self.ns["marker"]
        original = marker.read_bytes()
        for name in ("trove-nas-authority.json", "trove-nas-operations.json", self.book.name):
            path = self.registry / name
            self.ns["write"](path, '{"format":1,"operations":{}}')
            before = path.read_bytes()
            with self.assertRaises(self.refused):
                self._formal_call("rolling-publisher")
            self.assertEqual(path.read_bytes(), before)
            path.unlink()
        write = self.ns["write"]

        def interrupted(path, data, **kwargs):
            if path == marker:
                raise OSError("interrupted")
            write(path, data, **kwargs)

        with patch.dict(self.ns, write=interrupted), self.assertRaises(OSError):
            self._register()
        self.assertEqual(marker.read_bytes(), original)
        before = self.book.read_bytes()
        with self.assertRaisesRegex(self.refused, "unbound_handoff_registry"):
            self._formal_call("rolling-publisher")
        self.assertEqual(self.book.read_bytes(), before)

    def test_formal_registered_publisher_cannot_recreate_missing_or_invalid_book(self):
        self._publisher()
        self._register()
        original = self.ns["marker"].read_bytes()
        self.book.unlink()
        with self.assertRaisesRegex(self.refused, "handoff_registry_unavailable"):
            self._formal_call("rolling-publisher")
        self.assertFalse(self.book.exists())
        self.ns["write"](self.book, '{"format":1,"operations":{}}')
        with self.assertRaisesRegex(self.refused, "invalid_handoff_registry"):
            self._formal_call("rolling-publisher")
        self.assertEqual(self.ns["marker"].read_bytes(), original)

    def test_formal_stage_and_switch_each_require_current_publisher_and_plan(self):
        self._publisher()
        self._register()
        self._formal_prepare("one", "r2")
        with self.assertRaisesRegex(self.refused, "operation_unavailable"):
            self._formal_call()
        for action in ("rolling-prepare", "rolling-deploy"):
            before = self.book.read_bytes()
            with patch.dict(self.request, publisher_token=os.urandom(32).hex()), self.assertRaisesRegex(
                    self.refused, "writer_not_designated"):
                self._formal_call(action)
            with patch.dict(self.request, plan_sha256="0" * 64), self.assertRaisesRegex(
                    self.refused, "approval_mismatch"):
                self._formal_call(action)
            with patch.dict(self.request, signature="old"), self.assertRaisesRegex(
                    self.refused, "invalid_handoff_request"):
                self._formal_call(action)
            self.assertEqual(self.book.read_bytes(), before)
            self.assertEqual(self.epoch, 10)
            self._formal_call(action)
            with self.assertRaisesRegex(self.refused, "operation_unavailable"):
                self._formal_call(action)
        self.assertEqual(self.epoch, 11)

    def _target_main(self, *args, request=None):
        # Exercise the target parser and lock descriptors on systems without flock(1).
        def flock(command, **kwargs):
            self.assertEqual(command[:2], ["flock", "-n"])
            fcntl.flock(int(command[2]), fcntl.LOCK_EX | fcntl.LOCK_NB)

        argv = ["-", str(self.ns["SCRIPT"]), *args, "--project", "test", "--session", "sess-roll"]
        with patch.object(sys, "argv", argv), patch.object(Path, "cwd", return_value=self.root), \
                patch.dict(os.environ, TROVE_DEPLOY_REGISTRY=str(self.registry)), \
                patch.object(subprocess, "run", flock), \
                io.BufferedReader(io.BytesIO(json.dumps(request).encode() + b"\n")) as stream, \
                patch.dict(self.ns, SOURCE=stream, facts={}):
            self.ns["main"]()
            return self.ns["facts"].copy()

    def test_formal_publisher_main_requires_both_locks_and_refuses_aliases(self):
        self._publisher()

        def invoke(action, mode):
            return self._target_main(action, "--operation-id", "register", mode, request=self.request)

        for alias in ("deploy", "rollback", "host-rollout"):
            with self.assertRaisesRegex(self.refused, "invalid_handoff_request"):
                invoke(alias, "--apply")
        preview = invoke("rolling-publisher", "--dry-run")
        self.request["plan_sha256"] = preview["plan_sha256"]
        for lock in (self.registry / "trove-nas-deploy.lock", self.root / ".deploy.lock"):
            with lock.open("rb") as held, self.assertRaises(BlockingIOError):
                fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
                invoke("rolling-publisher", "--apply")
            self.assertFalse(self.book.exists())
        self.assertEqual(invoke("rolling-publisher", "--apply")["operation_state"], "registered")

    def test_formal_receipt_registration_is_specific_to_the_applied_operation(self):
        self._publisher()

        def preview(key):
            return self._target_main("rolling-publisher", "--operation-id", key, "--dry-run", request=self.request)

        first = preview("lost")
        self.assertEqual(first["operation_state"], "unregistered")
        second = preview("bound")
        self._target_main("rolling-publisher", "--operation-id", "bound", "--apply",
                          request=dict(self.request, plan_sha256=second["plan_sha256"]))
        marker = self.ns["marker"]
        saved = marker.read_bytes(), self.book.read_bytes()
        self.request["expires_at"] = "2030-01-01T00:20:00Z"
        self.assertEqual(preview("lost"), dict(operation_id="lost", operation_state="publisher_bound", dry_run=True))
        digest = second["plan_sha256"]
        self.assertNotEqual(digest, first["plan_sha256"])
        self.assertEqual(preview("bound"), dict(operation_id="bound", operation_state="registered",
                                                dry_run=True, plan_sha256=digest))
        self._advance(1300)
        self.assertEqual(self._target_main("rolling-status", "--operation-id", "bound"),
                         dict(operation_id="bound", operation_state="registered", plan_sha256=digest,
                              consumed=True, reconciliation_required=False))
        with self.assertRaisesRegex(self.refused, "unknown_operation"):
            self._target_main("rolling-status", "--operation-id", "lost")
        self.assertEqual((marker.read_bytes(), self.book.read_bytes()), saved)

    def test_formal_receipt_unknown_before_registration(self):
        self._publisher()
        with self.assertRaisesRegex(self.refused, "unknown_operation"):
            self._target_main("rolling-status", "--operation-id", "lost")
        self.assertFalse(self.book.exists())

    def test_formal_receipt_prune_preserves_staged_candidate_until_switch(self):
        self.containers.pop("analyzer-1")
        self.ns["session"]["imported_images"] = {}
        self._formal()
        self.write_release("expired", self.img_a)
        candidate = self.root / "releases/r2"
        env = candidate.with_suffix(".env")
        before = candidate.stat().st_ino, env.read_bytes(), self.book.read_bytes()
        result = self._target_main("prune", "--keep", "0", "--apply")
        self.assertEqual(result["releases"], ["expired"])
        self.assertEqual((candidate.stat().st_ino, env.read_bytes(), self.book.read_bytes()), before)
        self.assertEqual(self._formal_call()["operation_state"], "verified")

    def test_formal_receipt_prune_validates_image_only_intent_until_preview_expiry(self):
        self.containers.pop("analyzer-1")
        self.ns["session"]["imported_images"] = {self.img_b: dict(tags=[], digests=[])}
        self._publisher()
        self._register()
        self._formal_prepare("one", "r2")
        self.write_release("retired", self.img_b)
        args = ("prune", "--keep", "0", "--dry-run")
        self.assertEqual(self._target_main(*args)["images"], [])
        self._advance(638)
        self.assertEqual(self._target_main(*args)["images"], [self.img_b])
        ledger = json.loads(self.book.read_bytes())
        ledger["operations"]["one"]["plan"]["release"] = "changed"
        self.book.write_text(json.dumps(ledger))
        with self.assertRaisesRegex(self.refused, "invalid_handoff_history"):
            self._target_main("prune", "--keep", "0", "--apply")
        self.assertTrue((self.root / "releases/retired.env").exists())

    def test_formal_receipt_prune_preserves_lost_stage(self):
        self.containers.pop("analyzer-1")
        self.ns["session"]["imported_images"] = {}
        self._publisher()
        self._register()
        self._formal_prepare("one", "r2")
        handoff = self.ns["HostHandoff"]
        record = handoff.record

        def interrupt(owner, state, **details):
            if state == "staged":
                raise SystemExit(90)
            record(owner, state, **details)

        with patch.object(handoff, "record", interrupt), self.assertRaises(SystemExit):
            self._formal_call("rolling-prepare")
        self._advance(638)
        self.assertEqual(self._target_main("prune", "--keep", "0", "--apply")["releases"], [])
        self.assertTrue((self.root / "releases/r2.env").exists())

    def test_formal_receipt_prune_releases_proven_refusal(self):
        self.containers.pop("analyzer-1")
        self.ns["session"]["imported_images"] = {}
        self._formal()
        self.faults = {"warmup_exit": True}
        with self.assertRaisesRegex(self.refused, "candidate_warmup_failed"):
            self._formal_call()
        self.assertEqual(self._formal_call("rolling-status")["operation_state"], "rejected")
        self.assertEqual(self._target_main("prune", "--keep", "0", "--apply")["releases"], ["r2"])
        self.assertFalse((self.root / "releases/r2.env").exists())

    def test_formal_receipt_script_update_rejects_unknown_pending_marker(self):
        self._publisher()
        update = self._script_update()
        marker = self.ns["marker"]
        marker.write_text(json.dumps(dict(json.loads(marker.read_bytes()), pending_future={"inflight": True})))
        before = marker.read_bytes()
        for mode in ("--dry-run", "--apply"):
            with self.subTest(mode=mode), self.assertRaisesRegex(self.refused, "unknown_pending_operation"):
                self._target_main(*update, mode)
        self.assertEqual(marker.read_bytes(), before)
        self.assertEqual(self.ns["sha256_file"](self.root / "deploy"), update[2])

    def test_formal_concurrent_plans_cannot_stage_over_another_writer_operation(self):
        self._publisher()
        self._register()
        self._formal_prepare("first", "r2")
        first = self.grant, self.request
        self._formal_stage("second", "r2")
        self.grant, self.request = first
        with self.assertRaisesRegex(self.refused, "handoff_reconciliation_required"):
            self._formal_call("rolling-prepare")
        self.assertEqual(self._formal_call("rolling-status")["operation_state"], "prepared")
        self.assertEqual(self.epoch, 10)

    def test_formal_missing_ledger_during_warmup_prevents_promotion_and_recreation(self):
        self._formal()
        real = self.ns["compose_rolling"]

        def interrupted(*args, **kwargs):
            real(*args, **kwargs)
            self.book.unlink()

        with patch.dict(self.ns, compose_rolling=interrupted), self.assertRaisesRegex(
                self.refused, "handoff_registry_unavailable"):
            self._formal_call()
        self.assertFalse(self.book.exists())
        self.assertEqual(self.epoch, 10)
        self.assertEqual(self.lock_holder, "inst-a-1")
        self.assertFalse(any(ev[0] in ("host-handoff-prepare", "host-promote") for ev in self.events))

    def test_formal_stale_writer_and_stale_epoch_during_warmup(self):
        self._formal()
        self.db_holder = "other"
        with self.assertRaisesRegex(self.refused, "active_slot_not_writer"):
            self._formal_call()
        self.db_holder = self.lock_holder
        real = self.ns["compose_rolling"]
        def rotate(*a, **kw):
            real(*a, **kw)
            marker = self.ns["marker"]
            reg = json.loads(marker.read_text())
            reg["rolling_publisher"]["writer_generation"] += 1
            self.ns["write"](marker, json.dumps(reg), replace=True)
        with patch.dict(self.ns, compose_rolling=rotate), self.assertRaisesRegex(self.refused, "writer_not_designated"):
            self._formal_call()
        self.assertEqual(self.epoch, 10)
        self.assertEqual(self.lock_holder, "inst-a-1")
        self.assertFalse(any(ev[0] in ("host-handoff-prepare", "host-promote") for ev in self.events))
        with self.assertRaisesRegex(self.refused, "writer_not_designated"):
            self._formal_call("rolling-status")
        self.assertEqual(json.loads(self.book.read_text())["operations"]["one"]["state"], "switching")

    def test_formal_stale_stage_and_expiry_638_seconds(self):
        self._formal()
        env = self.root / "releases/r2.env"
        original = env.read_bytes()
        env.chmod(0o600)
        env.write_bytes(original + b"# changed\n")
        with self.assertRaisesRegex(self.refused, "handoff_stage_changed"):
            self._formal_call()
        env.write_bytes(original)
        env.chmod(0o400)
        self._advance(638)
        with self.assertRaisesRegex(self.refused, "approval_expired"):
            self._formal_call()
        self.assertEqual(self._formal_call("rolling-status")["operation_state"], "staged")
        self.assertEqual(self.epoch, 10)
        self.assertFalse(self.compose_starts)

    def test_formal_commit_without_reply_reopens_durable_result_without_replaying(self):
        self._formal()
        self.slot_meta["test-nas-blue-1"].update(inflight_requests=2, active_connections=1)
        with patch.dict(self.ns, drain_old_slot_and_stop=lambda *_: sys.exit(91)), self.assertRaises(SystemExit):
            self._formal_call()
        self.assertEqual(self.epoch, 11)
        self.assertTrue(self.containers["test-nas-blue-1"]["State"]["Running"])
        self.assertEqual(self._restartable_slots(), ["green"])
        self.assertEqual(self._formal_call("rolling-status")["operation_state"], "committed")
        self._advance(638)
        self.assertTrue(self._formal_call("rolling-status")["current_matches"])
        with self.assertRaisesRegex(self.refused, "operation_unavailable"):
            self._formal_call()
        self.assertEqual(self.epoch, 11)
        self.assertEqual(self.dual_writes, [])

    def _restartable_slots(self):
        # A restarted standby can elect itself from the committed slot file.
        return [meta["slot"] for cid, meta in self.slot_meta.items()
                if self.ns["restart_policy"](self.containers[cid]) != "no"]

    def test_formal_failed_restart_fence_cannot_demote_or_promote(self):
        self._formal()
        self.faults = {"fail_update_policy_cid": "test-nas-blue-1"}
        with self.assertRaisesRegex(self.refused, "old_restart_policy_unproven"):
            self._formal_call()
        self.assertEqual(self._restartable_slots(), ["blue"])
        self.assertFalse(any(ev[0] in ("host-handoff-prepare", "host-promote", "ingress-switch")
                             for ev in self.events))
        self.assertEqual(self.lock_holder, "inst-a-1")
        self.assertEqual(self.epoch, 10)

    def test_formal_expiry_during_promotion_prevents_ingress_cutover(self):
        self._formal()
        self._advance(599)
        self.faults = {"promote_delay_s": 2, "candidate_writes_on_promote": True}
        with self.assertRaisesRegex(self.refused, "approval_expired"):
            self._formal_call()
        self.assertEqual(self.epoch, 11)
        self.assertIn("write-b-epoch-11", self.confirmed_writes)
        self.assertEqual(self.ns["pending_rollback"]()["phase"], "promoted")
        self.assertFalse(any(ev[0] in ("ingress-switch", "host-resume") for ev in self.events))
        self.assertEqual(self.ingress_slot, "blue")
        self.assertEqual(self._restartable_slots(), [])
        self.assertEqual(self.dual_writes, [])
        self.assertTrue(self._formal_call("rolling-status")["reconciliation_required"])

    def test_formal_lost_demotion_reply_never_resumes_or_promotes(self):
        self._formal(drain_timeout=1)
        self.faults = {"timeout_prepare_after_demote": True}
        with self.assertRaisesRegex(self.refused, "old_writer_unproven"):
            self._formal_call()
        self.assertFalse(any(ev[0] in ("host-resume", "host-promote", "ingress-switch", "stop")
                             for ev in self.events))
        self.assertEqual(self.ns["pending_rollback"]()["phase"], "pre_demote")
        self.assertEqual(self._restartable_slots(), [])
        self.assertTrue(self.ingress_held)
        with self.assertRaisesRegex(self.refused, "handoff_reconciliation_required"):
            self._formal_stage("blocked", "r2")

    def test_formal_ambiguous_promotion_preserves_journal_and_no_automatic_rollback(self):
        self._formal()
        self.faults = {"fail_healthcheck_once": True, "candidate_writes_on_promote": True}
        with self.assertRaisesRegex(self.refused, "candidate_healthcheck_failed"):
            self._formal_call()
        self.assertEqual(self.epoch, 11)
        self.assertIn("write-b-epoch-11", self.confirmed_writes)
        self.assertEqual(self.ns["pending_rollback"]()["phase"], "switched")
        self.assertEqual(self.ns["pointer"]("current"), "r1")
        self.assertEqual(self.slot_meta["test-nas-green-1"]["role"], "active")
        self.assertEqual(self.ns["read_committed_slot"]()["active_slot"], "blue")
        self.assertEqual(self._restartable_slots(), [])
        self.assertLess(self.events.index(("update", "test-nas-blue-1", "no")),
                        next(i for i, ev in enumerate(self.events) if ev[0] == "host-handoff-prepare"))
        self.assertTrue(self.containers["analyzer-1"]["State"]["Running"])
        self.assertEqual(self.dual_writes, [])
        observation = self._formal_call("rolling-status")
        self.assertEqual((observation["pending_phase"], observation["observed_slot"]), ("switched", "green"))
        self.assertFalse(observation["current_matches"])
        self.assertTrue(observation["reconciliation_required"])
        with self.assertRaisesRegex(self.refused, "operation_unavailable"):
            self._formal_call()
        self.assertEqual(self.epoch, 11)

    def test_formal_slot_commit_before_ledger_commit_is_observation_only(self):
        self._formal()
        handoff = self.ns["HostHandoff"]
        record = handoff.record
        def lost_receipt(owner, state, **details):
            if state == "committed":
                raise SystemExit(92)
            record(owner, state, **details)
        with patch.object(handoff, "record", lost_receipt), self.assertRaises(SystemExit):
            self._formal_call()
        self.assertEqual(self.ns["pointer"]("current"), "r2")
        before = self.book.read_bytes()
        report = self._formal_call("rolling-status")
        self.assertEqual(report["operation_state"], "promoted")
        self.assertTrue(report["current_matches"])
        self.assertTrue(report["reconciliation_required"])
        self.assertNotIn("committed_epoch", report)
        self.assertEqual(self.book.read_bytes(), before)
        with self.assertRaisesRegex(self.refused, "operation_unavailable"):
            self._formal_call()
        self.assertEqual(self.epoch, 11)

    def test_formal_warmup_compatibility_failure_cannot_stop_old_host(self):
        self._formal()
        self.faults = {"warmup_exit": True}
        with self.assertRaisesRegex(self.refused, "candidate_warmup_failed"):
            self._formal_call()
        self.assertTrue(self.containers["test-nas-blue-1"]["State"]["Running"])
        self.assertFalse(any(ev[0] == "host-handoff-prepare" for ev in self.events))
        self.assertEqual(self.ns["pointer"]("current"), "r1")
        self.assertEqual(self.lock_holder, "inst-a-1")
        self.assertEqual(self._formal_call("rolling-status")["operation_state"], "rejected")
        self.faults.clear()
        self._formal_stage("recovered", "r2")
        self.assertEqual(self._formal_call()["operation_state"], "verified")

    def test_formal_approved_timeout_bounds_prepare_and_preserves_long_connections(self):
        self._formal(drain_timeout=1)
        old = "test-nas-blue-1"
        self.slot_meta[old].update(inflight_requests=2, active_connections=1)
        self.assertTrue(self._formal_call()["old_slot_draining"])
        self.assertIn(("host-handoff-prepare", old, "1000"), self.events)
        self.assertEqual(self.clock, 1)
        self.assertNotIn(("stop", old), self.events)
        self.assertEqual(self._restartable_slots(), ["green"])

    def _busy_formal_slot(self):
        self._formal(drain_timeout=1)
        self.slot_meta["test-nas-blue-1"]["active_connections"] = 1
        self.assertTrue(self._formal_call()["old_slot_draining"])
        self._formal_stage("busy", "r3")
        self.events.clear()

    def test_formal_busy_rejects_once_and_requires_new_authorization_for_upgrade(self):
        self._busy_formal_slot()
        before = self.clock
        with self.assertRaisesRegex(self.refused, "candidate_slot_busy"):
            self._formal_call()
        self.assertEqual(self.clock - before, 1)
        self.assertFalse(any(ev[0] in ("stop", "host-handoff-prepare", "host-promote") for ev in self.events))
        receipt = self._formal_call("rolling-status")
        self.assertEqual((receipt["operation_state"], receipt["reason"]), ("rejected", "candidate_slot_busy"))
        self.assertTrue(receipt["consumed"])
        self.assertFalse(receipt["reconciliation_required"])
        self.assertEqual(self.epoch, 11)
        self.assertIsNone(self.ns["pending_rollback"]())
        self.slot_meta["test-nas-blue-1"]["active_connections"] = 0
        with self.assertRaisesRegex(self.refused, "operation_unavailable"):
            self._formal_call()
        with self.assertRaisesRegex(self.refused, "operation_already_exists"):
            self._formal_stage("busy", "r3")
        self._formal_stage("recovered", "r3")
        self.assertEqual(self._formal_call()["release"], "r3")
        self.assertEqual(self.epoch, 12)
        self.assertEqual(self.dual_writes, [])

    def test_formal_busy_allows_independently_authorized_rollback_after_drain(self):
        self._busy_formal_slot()
        with self.assertRaisesRegex(self.refused, "candidate_slot_busy"):
            self._formal_call()
        self.slot_meta["test-nas-blue-1"]["active_connections"] = 0
        self._formal_stage("back", None)
        self.assertEqual(self._formal_call("rolling-rollback")["release"], "r1")
        self.assertEqual(self.epoch, 12)
        self.assertEqual(self.dual_writes, [])

    def test_formal_expiry_during_busy_wait_still_records_the_refusal(self):
        self._busy_formal_slot()
        self._advance(599 - self.clock)
        with self.assertRaisesRegex(self.refused, "candidate_slot_busy"):
            self._formal_call()
        self.assertEqual(self.clock, 600)
        self.assertEqual(self._formal_call("rolling-status")["operation_state"], "rejected")
        self.assertFalse(any(ev[0] in ("stop", "host-handoff-prepare", "host-promote") for ev in self.events))

    def test_formal_uncertain_drain_cannot_release_the_operation(self):
        self._busy_formal_slot()
        del self.slot_meta["test-nas-blue-1"]["active_connections"]
        with self.assertRaisesRegex(self.refused, "candidate_slot_busy"):
            self._formal_call()
        self.assertNotIn(("stop", "test-nas-blue-1"), self.events)
        self.slot_meta["test-nas-blue-1"]["active_connections"] = 0
        self.assertTrue(self._formal_call("rolling-status")["reconciliation_required"])
        with self.assertRaisesRegex(self.refused, "handoff_reconciliation_required"):
            self._formal_stage("blocked", "r3")
        self.assertEqual(self.epoch, 11)

    def test_formal_lost_stop_reply_cannot_be_classified_as_a_busy_refusal(self):
        self._busy_formal_slot()
        self.slot_meta["test-nas-blue-1"]["active_connections"] = 0

        def lost(*args, **kwargs):
            reply = self.fake_docker(*args, **kwargs)
            if args[0] == "stop":
                self.assertEqual(args[1:3], ("-t", "1"))
                self.assertLessEqual(kwargs["timeout"], 1)
                raise subprocess.TimeoutExpired(args, 1)
            return reply

        with patch.dict(self.ns, docker=lost), self.assertRaisesRegex(self.refused, "candidate_slot_busy"):
            self._formal_call()
        self.assertIn(("stop", "test-nas-blue-1"), self.events)
        self.assertTrue(self._formal_call("rolling-status")["reconciliation_required"])
        with self.assertRaisesRegex(self.refused, "handoff_reconciliation_required"):
            self._formal_stage("blocked", "r3")

    def test_formal_unknown_connections_do_not_stop_a_demoted_slot(self):
        self._formal()
        old = "test-nas-blue-1"
        del self.slot_meta[old]["active_connections"]
        result = self._formal_call()
        self.assertTrue(result["old_slot_draining"])
        self.assertTrue(self.containers[old]["State"]["Running"])
        self.assertEqual(self.slot_meta[old]["role"], "demoted")
        self.assertEqual(self.epoch, 11)
        self.assertEqual(self.dual_writes, [])

    def test_formal_corrupt_grant_or_slot_evidence_blocks_before_mutation(self):
        self._formal()
        original = self.book.read_bytes()
        for field in ("staged_sha256", "plan_sha256"):
            with self.subTest(field=field):
                ledger = json.loads(original)
                ledger["operations"]["one"][field] = "invalid"
                self.book.write_text(json.dumps(ledger))
                with self.assertRaises(self.refused):
                    self._formal_call()
                self.assertFalse(self.compose_starts)
        self.book.write_bytes(original)
        self.slot_meta["test-nas-blue-1"]["writer_epoch"] += 1
        self.epoch += 1
        with self.assertRaisesRegex(self.refused, "handoff_target_changed"):
            self._formal_call()
        self.assertFalse(self.compose_starts)

    def test_compose_rolling_template_and_timeout_constants(self):
        self.assertEqual(self.ns["WARMUP_TIMEOUT"], 120)
        self.assertEqual(self.ns["HANDOFF_TIMEOUT"], 30)
        self.assertEqual(self.ns["ROLLBACK_TIMEOUT"], 60)
        self.assertEqual(self.ns["DRAIN_GRACE"], 30)
        text = Path(__file__).with_name("compose.rolling.yaml").read_text()
        for svc in ("pg:", "ingress-net:", "worker-net:", "ingress:", "ingress-next:", "worker-supervisor:",
                    "worker-supervisor-next:", "nas-blue:", "nas-green:"):
            self.assertIn(f"  {svc}", text)
        self.assertIn("${LAN_IP:?LAN IPv4 required}:${LAN_PORT:?LAN port required}:8787", text)
        self.assertIn('network_mode: "service:ingress-net"', text)
        self.assertIn('network_mode: "service:worker-net"', text)
        self.assertIn("${ANALYZER_SOCKETS_ROOT:?dedicated analyzer sockets directory required}", text)
        self.assertIn("${CLIENT_SOCKETS_ROOT:?dedicated client sockets directory required}", text)
        self.assertIn("--analyzer-sockets-dir", text)
        self.assertIn("--client-sockets-dir", text)
        self.assertIn("${SLOTS_ROOT:?dedicated slots directory required}", text)
        self.assertEqual(text.count("ports:"), 1)
        self.assertEqual(text.count("PG_ROOT"), 1)
        self.assertEqual(text.count("/var/lib/postgresql"), 1)

    def test_warmup_failure_and_timeout_leave_active_slot_a_untouched(self):
        for fault, code in (("warmup_exit", "candidate_warmup_failed"),
                            ("never_ready", "warmup_timeout"),
                            ("standby_takes_lock", "standby_lock_violation")):
            with self.subTest(fault=fault):
                self.clock = 0.0
                self.events.clear()
                self.ns["facts"].clear()
                self.faults = {fault: True}
                with self.assertRaisesRegex(self.refused, code):
                    self.ns["rolling_deploy"]("r2")
                self.assertFalse(any(ev[0] == "host-handoff-prepare" for ev in self.events))
                self.assertFalse(any(ev[0] == "host-promote" for ev in self.events))
                self.assertNotIn("test-nas-green-1", self.containers)
                self.assertTrue(self.ns["facts"]["old_host_untouched"])
                self.assertEqual(self.slot_meta["test-nas-blue-1"]["role"], "active")
                self.assertTrue(self.slot_meta["test-nas-blue-1"]["holds_root_lock"])
                self.assertEqual(self.ns["pointer"]("current"), "r1")
                self.assertEqual(self.ns["active_slot_pointer"](), "blue")
                self.assertEqual(self.containers["analyzer-1"]["State"]["Pid"], 9999)

    def test_unproven_old_writer_demotion_refuses_candidate_promotion(self):
        for fault in ("prepare_keeps_lock", "lost_prepare_reply", "recheck_still_locked"):
            with self.subTest(fault=fault):
                self.events.clear()
                self.ns["facts"].clear()
                self.faults = {fault: True, "check_pending_before_demote": True}
                self.slot_meta["test-nas-blue-1"].update(role="active", holds_root_lock=True)
                self.lock_holder = "inst-a-1"
                self.ingress_held = False
                with self.assertRaisesRegex(self.refused, "old_writer_unproven"):
                    self.ns["rolling_deploy"]("r2")
                # Verify ingress-hold ran strictly BEFORE host-handoff-prepare, and ingress-release-hold ran on abort!
                hold_idx = next(i for i, ev in enumerate(self.events) if ev[:2] == ("ingress-hold", "test-ingress-1"))
                prep_idx = next(i for i, ev in enumerate(self.events) if ev[:2] == ("host-handoff-prepare", "test-nas-blue-1"))
                rel_idx = next(i for i, ev in enumerate(self.events) if ev[:2] == ("ingress-release-hold", "test-ingress-1"))
                self.assertLess(hold_idx, prep_idx)
                self.assertGreater(rel_idx, prep_idx)
                self.assertFalse(self.ingress_held)
                self.assertFalse(any(ev[0] == "host-promote" for ev in self.events))
                self.assertEqual(self.dual_writes, [])
                self.assertEqual(self.ns["facts"]["alert"], "old_writer_unproven")
                self.assertFalse(self.ns["facts"]["candidate_promoted"])
                self.assertNotIn("test-nas-green-1", self.containers)
                self.assertEqual(self.slot_meta["test-nas-blue-1"]["role"], "active")
                self.assertTrue(self.slot_meta["test-nas-blue-1"]["holds_root_lock"])
                self.assertEqual(self.ns["pointer"]("current"), "r1")
                self.assertIsNone(self.ns["pending_rollback"]())

    def test_full_a_to_b_post_cutover_failure_auto_rollback_and_retry_with_analyzer(self):
        analyzer_before = json.loads(json.dumps(self.containers["analyzer-1"]))
        # Attempt 1: B promotes at E+1 (11) and commits writes, then fails post-cutover healthcheck -> auto rollback to A at E+2 (12)!
        self.faults = {"fail_healthcheck_once": True, "candidate_writes_on_promote": True,
                       "check_pending_before_demote": True}
        with self.assertRaisesRegex(self.refused, "candidate_healthcheck_failed"):
            self.ns["rolling_deploy"]("r2")
        self.assertEqual(self.dual_writes, [])
        self.assertTrue(self.ns["facts"]["rolled_back"])
        self.assertEqual(self.ns["facts"]["rollback_epoch"], 12)
        self.assertEqual(self.ns["facts"]["active_slot"], "blue")
        self.assertEqual(self.ingress_slot, "blue")
        self.assertFalse(self.ingress_held)
        self.assertEqual(self.ns["pointer"]("current"), "r1")
        self.assertEqual(self.ns["active_slot_pointer"](), "blue")
        self.assertIsNone(self.ns["pending_rollback"]())
        # Confirmed writes committed by B at epoch 11 MUST be preserved!
        self.assertIn("write-b-epoch-11", self.confirmed_writes)
        self.assertEqual(self.slot_meta["test-nas-blue-1"]["writer_epoch"], 12)
        self.assertEqual(self.containers["analyzer-1"], analyzer_before)
        committed_after_rb = self.ns["read_committed_slot"]()
        self.assertEqual(committed_after_rb["active_slot"], "blue")
        self.assertEqual((self.root / "slots/committed-slot.json").lstat().st_mode & 0o777, 0o600)

        # Attempt 2: A->B succeeds at strictly monotonic E+3 (13) with BOTH slots reporting pid == 1!
        self.ns["facts"].clear()
        self.events.clear()
        self.ns["rolling_deploy"]("r2")
        hold_idx = next(i for i, ev in enumerate(self.events) if ev[:2] == ("ingress-hold", "test-ingress-1"))
        prep_idx = next(i for i, ev in enumerate(self.events) if ev[:2] == ("host-handoff-prepare", "test-nas-blue-1"))
        self.assertLess(hold_idx, prep_idx)
        self.assertFalse(self.ingress_held)
        self.assertEqual(self.dual_writes, [])
        self.assertFalse(self.ns["facts"]["rolled_back"])
        self.assertEqual(self.ns["facts"]["active_slot"], "green")
        self.assertEqual(self.ns["facts"]["writer_epoch"], 13)
        self.assertEqual(self.ns["facts"]["previous_epoch"], 12)
        self.assertEqual(self.ns["facts"]["build_digest"], "build-b")
        self.assertEqual(self.ns["facts"]["pid"], 1)
        self.assertEqual(self.ns["facts"]["previous_pid"], 1)
        self.assertNotEqual(self.ns["facts"]["container_id"], self.ns["facts"]["previous_container_id"])
        self.assertNotEqual(self.ns["facts"]["instance_id"], self.ns["facts"]["previous_instance_id"])
        self.assertEqual(self.ns["pointer"]("current"), "r2")
        self.assertEqual(self.ns["pointer"]("previous"), "r1")
        self.assertEqual(self.ns["active_slot_pointer"](), "green")
        self.assertEqual(self.ns["read_committed_slot"]()["active_slot"], "green")
        self.assertEqual(self.ingress_slot, "green")
        self.assertFalse(self.containers["test-nas-blue-1"]["State"]["Running"])
        self.assertTrue(self.containers["test-nas-green-1"]["State"]["Running"])
        self.assertEqual(self.containers["test-nas-green-1"]["HostConfig"]["RestartPolicy"]["Name"], "unless-stopped")
        self.assertEqual(self.containers["analyzer-1"], analyzer_before)
        self.assertTrue(self.ns["facts"]["analyzer"]["verified"])
        self.assertEqual(self.ns["facts"]["analyzer"]["container_id"], "analyzer-1")
        self.assertEqual(self.ns["facts"]["analyzer"]["pid"], 9999)
        self.assertEqual(self.ns["facts"]["analyzer"]["devices"], ["/dev/dri/renderD128"])

        # verify_promoted_slot rejects unchanged container_id or unchanged instance_id even with pid == 1.
        green_host = self.containers["test-nas-green-1"]
        green_meta = self.slot_meta["test-nas-green-1"]
        with self.assertRaisesRegex(self.refused, "post_promote_container_unchanged"):
            self.ns["verify_promoted_slot"](
                green_host, "green", 13, "build-b", green_host["Id"], "other-inst",
                [], self.ns["read_env"](self.root / "releases/r2.env"), {}, 100.0)
        with self.assertRaisesRegex(self.refused, "post_promote_instance_unchanged"):
            self.ns["verify_promoted_slot"](
                green_host, "green", 13, "build-b", "other-cid", green_meta["instance_id"],
                [], self.ns["read_env"](self.root / "releases/r2.env"), {}, 100.0)

        # Explicit rolling rollback B->A promotes A at E+4 (14) cleanly!
        self.ns["facts"].clear()
        self.ns["rolling_rollback"]()
        self.assertEqual(self.ns["facts"]["active_slot"], "blue")
        self.assertEqual(self.ns["facts"]["writer_epoch"], 14)
        self.assertEqual(self.ns["pointer"]("current"), "r1")
        self.assertEqual(self.ns["read_committed_slot"]()["active_slot"], "blue")
        self.assertEqual(self.dual_writes, [])
        self.assertEqual(self.containers["analyzer-1"], analyzer_before)

    def test_authoritative_epoch_recovery_after_candidate_crash_mid_promote(self):
        # Candidate advances PG epoch from 10 -> 11 and crashes/exits before replying!
        for mode, extra_faults in (
            ("host-epoch", {"crash_after_db_advance": True}),
            ("host-status-fallback", {"crash_after_db_advance": True, "no_host_epoch": True,
                                      "status_reports_db_epoch": True}),
        ):
            with self.subTest(mode=mode):
                self.setUp()
                self.faults = dict(extra_faults)
                with self.assertRaises(subprocess.CalledProcessError):
                    self.ns["rolling_deploy"]("r2")
                self.assertTrue(self.ns["facts"]["rolled_back"])
                self.assertEqual(self.ns["facts"]["rollback_epoch"], 12)
                self.assertEqual(self.epoch, 12)
                self.assertEqual(self.slot_meta["test-nas-blue-1"]["writer_epoch"], 12)
                self.assertEqual(self.slot_meta["test-nas-blue-1"]["role"], "active")
                self.assertFalse(self.ingress_held)
                self.assertEqual(self.ingress_slot, "blue")
                self.assertEqual(self.ns["pointer"]("current"), "r1")
                self.assertEqual(self.ns["active_slot_pointer"](), "blue")
                self.assertIsNone(self.ns["pending_rollback"]())

    def test_durable_journal_recovery_between_demote_and_promote_and_between_current_and_active_slot(self):
        # Case A: Simulated hard crash between demotion (phase='demoted') and promotion!
        self.ns["rolling_deploy"]("r2")
        # Reset back to r1/blue with a clean committed-slot.json, then start a crash simulation:
        self.setUp()
        self.ns["write_committed_slot"](self.ns["build_committed_slot"](
            self.ns["read_env"](self.root / "releases/r1.env"), active_slot="blue"))
        # Simulate that blue was demoted and green warmed up in standby, then deploy crashed BEFORE promote:
        self.slot_meta["test-nas-blue-1"].update(role="demoted", holds_root_lock=False)
        self.lock_holder = None
        self.containers["test-nas-green-1"] = self._mk_container("test-nas-green-1", "nas-green", self.img_b, restart="no")
        self.networks[0]["Containers"]["test-nas-green-1"] = {}
        self.slot_meta["test-nas-green-1"] = {
            "slot": "green", "role": "standby", "standby_ready": True, "holds_root_lock": False,
            "writer_epoch": 10, "instance_id": "inst-green-99", "build_digest": "build-b", "pid": 1,
        }
        pending = dict(
            mode="rolling", phase="demoted", session="sess-roll",
            base="r1", previous=None, candidate="r2",
            old_release="r1", new_release="r2", old_slot="blue", cand_slot="green",
            prev_slot="blue", candidate_slot="green",
            old_epoch=10, old_holder_id="inst-a-1", prev_epoch=10, prev_instance_id="inst-a-1",
            candidate_env=self.ns["sha256_file"](self.root / "releases/r2.env"),
            base_env=self.ns["sha256_file"](self.root / "releases/r1.env"),
            image=self.img_b, owner=[None, None], container="test-nas-green-1",
            started=self.containers["test-nas-green-1"]["State"]["StartedAt"], plugins=[],
            prev_container="test-nas-blue-1", prev_started=self.containers["test-nas-blue-1"]["State"]["StartedAt"],
            prev_image=self.img_a,
        )
        (self.root / "pending-rollback.json").write_text(json.dumps(pending))
        (self.root / "pending-rollback.json").chmod(0o600)
        self.ns["facts"].clear()
        self.ns["rolling_rollback"]()
        self.assertTrue(self.ns["facts"]["rolled_back"])
        self.assertEqual(self.ns["facts"]["active_slot"], "blue")
        self.assertEqual(self.ns["facts"]["writer_epoch"], 11)
        self.assertEqual(self.ns["pointer"]("current"), "r1")
        self.assertIsNone(self.ns["pointer"]("previous"))
        self.assertEqual(self.ns["active_slot_pointer"](), "blue")
        self.assertEqual(self.ns["read_committed_slot"]()["active_slot"], "blue")
        self.assertIsNone(self.ns["pending_rollback"]())

        # Case B: Simulated crash AFTER writing 'current=r2' and BEFORE writing 'active_slot=green'!
        self.setUp()
        self.ns["write_committed_slot"](self.ns["build_committed_slot"](
            self.ns["read_env"](self.root / "releases/r1.env"), active_slot="blue"))
        real_write = self.ns["write"]

        def crash_on_active_slot(path, data, *a, **kw):
            if Path(path).name == "active_slot" and data in ("green\n", b"green\n"):
                raise OSError("injected_crash_before_active_slot")
            return real_write(path, data, *a, **kw)

        with patch.dict(self.ns, write=crash_on_active_slot):
            with self.assertRaisesRegex(OSError, "injected_crash_before_active_slot"):
                self.ns["rolling_deploy"]("r2")
        # Automatic rollback reconciled current, previous, active_slot, and committed-slot.json!
        self.assertTrue(self.ns["facts"]["rolled_back"])
        self.assertEqual(self.ns["pointer"]("current"), "r1")
        self.assertIsNone(self.ns["pointer"]("previous"))
        self.assertEqual(self.ns["active_slot_pointer"](), "blue")
        self.assertEqual(self.ns["read_committed_slot"]()["active_slot"], "blue")
        self.assertIsNone(self.ns["pending_rollback"]())

        # Also simulate an unrecovered SIGKILL right after writing current=r2 (pending-rollback.json still on disk):
        self.setUp()
        self.ns["write_committed_slot"](self.ns["build_committed_slot"](
            self.ns["read_env"](self.root / "releases/r1.env"), active_slot="blue"))
        self.slot_meta["test-nas-blue-1"].update(role="demoted", holds_root_lock=False)
        self.containers["test-nas-green-1"] = self._mk_container("test-nas-green-1", "nas-green", self.img_b)
        self.networks[0]["Containers"]["test-nas-green-1"] = {}
        self.epoch = 11
        self.lock_holder = "inst-green-77"
        self.db_holder = "inst-green-77"
        self.slot_meta["test-nas-green-1"] = {
            "slot": "green", "role": "active", "standby_ready": True, "holds_root_lock": True,
            "writer_epoch": 11, "instance_id": "inst-green-77", "build_digest": "build-b", "pid": 1,
        }
        (self.root / "previous").write_text("r1\n")
        (self.root / "current").write_text("r2\n")
        (self.root / "active_slot").write_text("blue\n")
        pending_split = dict(
            mode="rolling", phase="switched", session="sess-roll",
            base="r1", previous=None, candidate="r2",
            old_release="r1", new_release="r2", old_slot="blue", cand_slot="green",
            prev_slot="blue", candidate_slot="green",
            old_epoch=10, old_holder_id="inst-a-1", prev_epoch=10, prev_instance_id="inst-a-1",
            last_epoch=11, last_holder_id="inst-green-77",
            candidate_env=self.ns["sha256_file"](self.root / "releases/r2.env"),
            base_env=self.ns["sha256_file"](self.root / "releases/r1.env"),
            image=self.img_b, owner=[None, None], container="test-nas-green-1",
            started=self.containers["test-nas-green-1"]["State"]["StartedAt"], plugins=[],
            prev_container="test-nas-blue-1", prev_started=self.containers["test-nas-blue-1"]["State"]["StartedAt"],
            prev_image=self.img_a,
        )
        (self.root / "pending-rollback.json").write_text(json.dumps(pending_split))
        (self.root / "pending-rollback.json").chmod(0o600)
        self.assertIsNotNone(self.ns["pending_rollback"]())
        self.ns["facts"].clear()
        self.ns["rolling_rollback"]()
        self.assertTrue(self.ns["facts"]["rolled_back"])
        self.assertEqual(self.ns["pointer"]("current"), "r1")
        self.assertIsNone(self.ns["pointer"]("previous"))
        self.assertEqual(self.ns["active_slot_pointer"](), "blue")
        self.assertEqual(self.ns["read_committed_slot"]()["active_slot"], "blue")
        self.assertEqual(self.ns["facts"]["writer_epoch"], 12)
        self.assertIsNone(self.ns["pending_rollback"]())

    def test_ingress_hot_self_replacement_repeatable_and_rollback_after_ingress_upgrade(self):
        analyzer_before = json.loads(json.dumps(self.containers["analyzer-1"]))
        # First move to r2/green so we have a previous release for rollback after ingress-upgrade.
        self.ns["rolling_deploy"]("r2")
        self.assertEqual(self.ns["read_committed_slot"]()["active_slot"], "green")

        # 1. Unverified/unlabeled/wrong-revision coordinator image is strictly rejected BEFORE startup!
        unlabeled = "sha256:" + "9" * 64
        self.images[unlabeled] = {"Id": unlabeled, "Os": "linux", "Architecture": "amd64", "Config": {"Labels": {}}}
        with self.assertRaisesRegex(self.refused, "build_image_identity_mismatch"):
            self.ns["ingress_upgrade"](target_image=unlabeled)
        with self.assertRaisesRegex(self.refused, "build_image_identity_mismatch"):
            self.ns["ingress_upgrade"](target_image=self.ing_img2, expected_revision="0" * 40)
        self.assertNotIn("test-ingress-next-1", self.containers)

        # 2. First ingress upgrade: ingress -> ingress-next (ingress-net stays untouched!).
        self.ns["facts"].clear()
        self.ingress_inflight = [2, 1, 0]
        self.ns["ingress_upgrade"](target_image=self.ing_img2, expected_revision=self.rev_b)
        self.assertEqual(self.ns["facts"]["upgraded"], "ingress")
        self.assertEqual(self.ns["facts"]["active_ingress"], "ingress-next")
        self.assertTrue(self.ns["facts"]["handoff"]["handed_off"])
        self.assertTrue(self.ns["facts"]["old_stopped"])
        self.assertTrue(self.containers["test-ingress-net-1"]["State"]["Running"])
        self.assertFalse(self.containers["test-ingress-1"]["State"]["Running"])
        self.assertTrue(self.containers["test-ingress-next-1"]["State"]["Running"])
        self.assertEqual(self.containers["test-ingress-next-1"]["Image"], self.ing_img2)
        self.assertEqual(self.containers["test-ingress-next-1"]["HostConfig"]["RestartPolicy"]["Name"], "unless-stopped")
        committed = self.ns["read_committed_slot"]()
        self.assertEqual(committed["active_ingress"], "ingress-next")
        self.assertEqual(committed["active_ingress_image"], self.ing_img2)

        # 3. Rollback AFTER ingress-upgrade dynamically uses ingress-next!
        self.ns["facts"].clear()
        self.events.clear()
        self.ns["rolling_rollback"]()
        self.assertEqual(self.ns["facts"]["active_slot"], "blue")
        self.assertTrue(any(ev[:2] == ("ingress-switch", "test-ingress-next-1") for ev in self.events))
        self.assertEqual(self.ns["read_committed_slot"]()["active_ingress"], "ingress-next")
        self.assertEqual(self.ns["read_committed_slot"]()["active_slot"], "blue")

        # 4. Second ingress-upgrade alternates cleanly: ingress-next -> ingress!
        self.ns["facts"].clear()
        self.ingress_inflight = [1, 0]
        self.ns["ingress_upgrade"](target_image=self.ing_img3, expected_revision=self.rev_c)
        self.assertEqual(self.ns["facts"]["active_ingress"], "ingress")
        self.assertEqual(self.ns["facts"]["old_service"], "ingress-next")
        self.assertFalse(self.containers["test-ingress-next-1"]["State"]["Running"])
        self.assertTrue(self.containers["test-ingress-1"]["State"]["Running"])
        self.assertEqual(self.containers["test-ingress-1"]["Image"], self.ing_img3)
        self.assertEqual(self.ns["read_committed_slot"]()["active_ingress"], "ingress")
        self.assertEqual(self.ns["read_committed_slot"]()["active_ingress_image"], self.ing_img3)
        self.assertEqual(self.containers["analyzer-1"], analyzer_before)

    def _script_update(self):
        candidate = self.base / "candidate"
        candidate.mkdir()
        for name in ("deploy", "compose.rolling.yaml"):
            (candidate / name).write_bytes(Path(__file__).with_name(name).read_bytes())
        script = candidate / "deploy"
        script.write_bytes(script.read_bytes() + b"\n# candidate\n")
        self.ns["SCRIPT"] = script
        return ["enable-rolling", "--from-deploy-sha256", self.ns["sha256_file"](self.root / "deploy"),
                "--to-deploy-sha256", self.ns["sha256_file"](script),
                "--to-rolling-compose-sha256", self.ns["sha256_file"](candidate / "compose.rolling.yaml")]

    def test_live_script_upgrade_keeps_current_stack_and_transfers(self):
        self._publisher()
        installed = self.root / "deploy"
        installed.write_bytes(b"#!/bin/sh\n# trove-nas-deploy-protocol: 1\n# trove-nas-handoff: 1\n")
        marker = self.ns["marker"]
        reg = json.loads(marker.read_bytes())
        reg.update(deploy_sha256=self.ns["sha256_file"](installed))
        marker.write_text(json.dumps(reg))
        update = self._script_update()
        controls = [self.root / name for name in ("compose.rolling.yaml", "session-manifest.json", "active_slot", "current")]
        originals = [(p.stat().st_ino, p.read_bytes()) for p in controls]
        services = json.loads(json.dumps(self.containers))
        before = marker.read_bytes(), installed.read_bytes()
        preview = self._target_main(*update, "--dry-run")
        self.assertTrue(preview["analyzer"]["verified"])
        self.assertEqual(preview["from_rolling_compose_sha256"], update[6])
        self.assertEqual((marker.read_bytes(), installed.read_bytes()), before)
        self.assertEqual(self._target_main(*update, "--apply")["installed_deploy"], update[4])
        receipt = json.loads(marker.read_bytes())["rolling_enable_receipt"]
        self.assertEqual(receipt["from_rolling_compose_sha256"], receipt["to_rolling_compose_sha256"])
        self.assertEqual(installed.read_bytes(), self.ns["SCRIPT"].read_bytes())
        after = marker.stat().st_ino, installed.stat().st_ino
        self._target_main(*update, "--apply")
        self.assertEqual((marker.stat().st_ino, installed.stat().st_ino), after)
        self.assertEqual([(p.stat().st_ino, p.read_bytes()) for p in controls], originals)
        self.assertEqual(self.containers, services)
        self.assertEqual(self.sup_transfers["test-worker-supervisor-1"], [2, 1, 0])
        self.assertTrue(all(event[0] == "host-status" for event in self.events))
        self.assertFalse(self.book.exists())

    def test_live_script_requires_pins_and_rejects_legacy_authority(self):
        self._publisher()
        update = self._script_update()
        marker = self.ns["marker"]
        before = marker.read_bytes()
        for mode in ("--dry-run", "--apply"):
            for i in (1, 3, 5):
                with self.assertRaisesRegex(self.refused, "rolling_template_checksums_required"):
                    self._target_main(*update[:i], *update[i + 2:], mode)
            for name in ("trove-nas-authority.json", "trove-nas-operations.json"):
                path = self.registry / name
                self.ns["write"](path, "{}")
                with self.assertRaisesRegex(self.refused, "legacy_handoff_registry"):
                    self._target_main(*update, mode)
                self.assertEqual(path.read_bytes(), b"{}")
                path.unlink()
        # A matching checksum does not make an earlier protocol a valid candidate.
        candidate = self.ns["SCRIPT"]
        candidate.write_bytes(b"#!/bin/sh\n# trove-nas-handoff: 2\n")
        update[4] = self.ns["sha256_file"](candidate)
        with self.assertRaisesRegex(self.refused, "unsupported_handoff_protocol"):
            self._target_main(*update, "--apply")
        self.assertEqual(marker.read_bytes(), before)
        self.assertEqual(self.ns["sha256_file"](self.root / "deploy"), update[2])

    def test_live_script_preserves_registered_publisher_through_interruption(self):
        self._publisher()
        self._register()
        update = self._script_update()
        marker = self.ns["marker"]
        policy = json.loads(marker.read_bytes())["rolling_publisher"]
        book = self.book.read_bytes()
        write = self.ns["write"]

        def interrupted(path, data, **kwargs):
            write(path, data, **kwargs)
            if path == self.root / "deploy":
                raise OSError("interrupted")

        with patch.dict(self.ns, write=interrupted), self.assertRaisesRegex(OSError, "interrupted"):
            self._target_main(*update, "--apply")
        self.assertIn("pending_rolling_enable", json.loads(marker.read_bytes()))
        self.assertTrue(self._target_main(*update, "--dry-run")["resuming_enable"])
        self._target_main(*update, "--apply")
        self.assertEqual(json.loads(marker.read_bytes())["rolling_publisher"], policy)
        self.assertEqual(self.book.read_bytes(), book)
        self.ns["SCRIPT"] = self.root / "deploy"
        self._formal_stage("one", "r2")
        self.assertEqual(self._formal_call()["operation_state"], "verified")

    def test_live_script_refuses_unresolved_handoff(self):
        self._publisher()
        self._register()
        self._formal_prepare("one", "r2")
        update = self._script_update()
        for stage in ("prepared", "staged"):
            if stage == "staged":
                with patch.dict(self.ns, SCRIPT=self.root / "deploy"):
                    self._formal_call("rolling-prepare")
                self._advance(638)
            before = self.book.read_bytes(), self.ns["marker"].read_bytes()
            for mode in ("--dry-run", "--apply"):
                with self.assertRaisesRegex(self.refused, "handoff_reconciliation_required"):
                    self._target_main(*update, mode)
            self.assertEqual((self.book.read_bytes(), self.ns["marker"].read_bytes()), before)
            self.assertEqual(self.ns["sha256_file"](self.root / "deploy"), update[2])

    def prepare_live_template(self):
        # Reconstruct the exact preceding template by removing only the
        # supervisor entry. Neither the NAS slot nor any service may differ.
        bind = (b"    - type: bind\n"
                b"      source: ${SCRATCH_ROOT:?dedicated scratch directory required}\n"
                b"      target: /scratch\n      bind:\n        create_host_path: false\n")
        candidate = self.base / "candidate"
        candidate.mkdir()
        for name in ("deploy", "compose.rolling.yaml"):
            (candidate / name).write_bytes(Path(__file__).with_name(name).read_bytes())
        self.ns["SCRIPT"] = candidate / "deploy"
        template = (candidate / "compose.rolling.yaml").read_bytes()
        head, anchor, rest = template.partition(b"x-worker-supervisor-common: &worker-supervisor-common\n")
        self.assertEqual(head.count(bind), 1)
        self.assertEqual(rest.partition(b"\nnetworks:")[0].count(bind), 1)
        old = head + anchor + rest.replace(bind, b"", 1)
        self.assertEqual(hashlib.sha256(old).hexdigest(), self.ns["PRE_SUPERVISOR_SCRATCH_SHA256"])
        self.assertEqual(hashlib.sha256(template).hexdigest(), self.ns["SUPERVISOR_SCRATCH_SHA256"])
        (self.root / "compose.rolling.yaml").write_bytes(old)
        (self.root / "deploy").write_bytes(b"#!/bin/sh\n# previous deployment\n")
        (self.root / "deploy").chmod(0o700)
        old_script = self.ns["sha256_file"](self.root / "deploy")
        ids = {name: self.ns["bind_path"](name).stat().st_ino
               for name in (".", *self.ns["BINDS"], *self.ns["ROLLING_BINDS"])}
        self.ns["session"].update(created_dirs=ids, rolling_compose_sha256=hashlib.sha256(old).hexdigest())
        self.ns["save_session"]()
        reg = dict(root=str(self.root), volume_root=str(self.volume), scratch_root=str(self.scratch),
                   rolling=True, deploy_sha256=old_script, root_identity=ids["."],
                   volume_identity=ids["volume"], scratch_identity=ids["scratch"])
        self.ns["marker"].write_text(json.dumps(reg))
        self.ns["write_committed_slot"](self.ns["build_committed_slot"]({"NAS_IMAGE": self.img_a}))
        self.containers["test-worker-supervisor-1"]["Mounts"].clear()
        self.containers["test-worker-supervisor-1"]["HostConfig"]["Mounts"].clear()
        return SimpleNamespace(
            project="test", session=None, release=None, analyzer_image=None, plugins_only=False,
            from_deploy_sha256=old_script, to_deploy_sha256=self.ns["sha256_file"](self.ns["SCRIPT"]),
            to_rolling_compose_sha256=hashlib.sha256(template).hexdigest(), apply=True,
        )

    def test_live_template_only_publishes_scratch_bind_and_preserves_running_services(self):
        args = self.prepare_live_template()
        receipt = self.ns["marker"]
        registered = json.loads(receipt.read_bytes())
        registered["rolling_enable_receipt"] = dict(
            from_deploy_sha256="a" * 64, to_deploy_sha256=args.from_deploy_sha256,
            to_rolling_compose_sha256=self.ns["PRE_SUPERVISOR_SCRATCH_SHA256"])
        receipt.write_text(json.dumps(registered))
        session = self.root / "session-manifest.json"
        template = self.root / "compose.rolling.yaml"
        controls = [self.root / "compose.yaml", self.root / "current", self.root / "active_slot",
                    self.ns["committed_slot_path"](), *self.root.glob("releases/*.env")]
        originals = {p: (p.stat().st_ino, p.read_bytes()) for p in controls}
        services = json.loads(json.dumps(self.containers))
        files = [receipt, session, template, self.root / "deploy"]
        before = [p.read_bytes() for p in files]
        with self.assertRaisesRegex(self.refused, "worker_supervisor_scratch_required"):
            self.ns["worker_supervisor_upgrade"](self.sup_img2)
        self.assertFalse(self.compose_starts)
        args.apply = False
        old_script, args.from_deploy_sha256 = args.from_deploy_sha256, None
        self.ns["locked"]("enable-rolling", args)
        facts = self.ns["facts"]
        self.assertTrue(facts["live_supervisor_scratch"] and facts["dry_run"] and facts["analyzer"]["verified"])
        self.assertEqual(facts["from_rolling_compose_sha256"], self.ns["PRE_SUPERVISOR_SCRATCH_SHA256"])
        self.assertEqual(facts["from_deploy_sha256"], old_script)
        args.apply = True
        with self.assertRaisesRegex(self.refused, "rolling_template_checksums_required"):
            self.ns["locked"]("enable-rolling", args)
        self.assertEqual([p.read_bytes() for p in files], before)
        args.from_deploy_sha256 = old_script
        self.ns["locked"]("enable-rolling", args)
        self.assertEqual(self.ns["sha256_file"](template), args.to_rolling_compose_sha256)
        self.assertEqual(json.loads(session.read_bytes())["rolling_compose_sha256"], args.to_rolling_compose_sha256)
        self.assertEqual(json.loads(receipt.read_bytes())["rolling_enable_receipt"], {
            "from_deploy_sha256": old_script, "to_deploy_sha256": args.to_deploy_sha256,
            "from_rolling_compose_sha256": self.ns["PRE_SUPERVISOR_SCRATCH_SHA256"],
            "to_rolling_compose_sha256": args.to_rolling_compose_sha256,
        })
        installed = [(p.stat().st_ino, p.read_bytes()) for p in files]
        self.ns["locked"]("enable-rolling", args)
        self.assertEqual([(p.stat().st_ino, p.read_bytes()) for p in files], installed)
        self.assertEqual(originals, {p: (p.stat().st_ino, p.read_bytes()) for p in controls})
        self.assertEqual(self.containers, services)
        self.assertEqual(self.sup_transfers["test-worker-supervisor-1"], [2, 1, 0])
        self.assertTrue(all(event[0] == "host-status" for event in self.events))
        self.ns["worker_supervisor_upgrade"](self.sup_img2, "/slots/worker-supervisor-v2.sock")
        self.assertTrue(self.ns["facts"]["supervisor_scratch_verified"])
        for cid in ("test-nas-blue-1", "analyzer-1", "test-ingress-1", "test-pg-1"):
            self.assertEqual(self.containers[cid], services[cid])

    def test_live_template_rejects_analyzer_scratch_access_and_replaced_directory(self):
        args = self.prepare_live_template()
        marker = self.ns["marker"].read_bytes()
        mounts = self.containers["analyzer-1"]["Mounts"]
        mounts.append({"Type": "bind", "Source": str(self.scratch), "Destination": "/scratch", "RW": True})
        with self.assertRaisesRegex(self.refused, "overbroad_analyzer_mount"):
            self.ns["locked"]("enable-rolling", args)
        mounts.pop()
        self.scratch.rename(self.base / "other")
        self.scratch.mkdir(mode=0o700)
        with self.assertRaisesRegex(self.refused, "directory_identity_mismatch"):
            self.ns["locked"]("enable-rolling", args)
        self.assertEqual(self.ns["marker"].read_bytes(), marker)
        self.assertFalse(self.events)

    def scratch_ownership_fault(self, fault, *, after_start=False):
        original = Path.lstat
        info = self.scratch.lstat()
        self.write_release("private", self.img_a, owner=(info.st_uid, info.st_gid))
        (self.root / "current").write_text("private\n")
        drift = False

        def change(*_):
            nonlocal drift
            drift = True
            if fault == "mode":
                self.scratch.chmod(0o755)

        def lstat(path):
            result = original(path)
            if drift and path == self.scratch and fault != "mode":
                # Simulate ownership changes without chown or a new inode.
                fields = list(result)
                fields[stat.ST_UID if fault == "owner" else stat.ST_GID] += 1
                return os.stat_result(fields)
            return result

        if after_start:
            self.faults["scratch_fault"] = change
        else:
            change()
        return patch.object(Path, "lstat", lstat)

    def test_live_template_refuses_same_inode_scratch_ownership_drift(self):
        for fault in ("mode", "owner", "group"):
            with self.subTest(fault=fault):
                self.setUp()
                args = self.prepare_live_template()
                files = (self.ns["marker"], self.root / "deploy", self.root / "compose.rolling.yaml",
                         self.root / "session-manifest.json")
                before = [p.read_bytes() for p in files]
                with self.scratch_ownership_fault(fault):
                    for apply in (False, True):
                        args.apply = apply
                        with self.assertRaisesRegex(self.refused, "invalid_scratch_ownership"):
                            self.ns["locked"]("enable-rolling", args)
                self.assertEqual([p.read_bytes() for p in files], before)
                self.assertFalse(self.events)

    def test_worker_supervisor_refuses_same_inode_scratch_ownership_drift_before_and_after_start(self):
        for fault in ("mode", "owner", "group"):
            for after_start in (False, True):
                with self.subTest(fault=fault, after_start=after_start):
                    self.setUp()
                    original = self.active_sup_socket
                    with self.scratch_ownership_fault(fault, after_start=after_start):
                        with self.assertRaisesRegex(self.refused, "invalid_scratch_ownership"):
                            self.ns["worker_supervisor_upgrade"](self.sup_img2, "/slots/worker-supervisor-v2.sock")
                    self.assertEqual(bool(self.compose_starts), after_start)
                    self.assertNotIn("test-worker-supervisor-next-1", self.containers)
                    self.assertEqual(self.active_sup_socket, original)
                    self.assertEqual(self.sup_transfers["test-worker-supervisor-1"], [2, 1, 0])

    def test_live_template_resume_each_publication_and_refuse_changed_inputs(self):
        for phase in ("journal", "deploy", "compose.rolling.yaml", "session-manifest.json", "receipt"):
            with self.subTest(phase=phase):
                self.setUp()
                args = self.prepare_live_template()
                marker = self.ns["marker"]
                write = self.ns["write"]

                def crash_after_write(path, data, **kwargs):
                    write(path, data, **kwargs)
                    step = path.name
                    if path == marker:
                        step = "journal" if "pending_rolling_enable" in json.loads(data) else "receipt"
                    if step == phase:
                        raise OSError("interrupted")

                with patch.dict(self.ns, write=crash_after_write), self.assertRaisesRegex(OSError, "interrupted"):
                    self.ns["locked"]("enable-rolling", args)
                if phase != "receipt":
                    reg = json.loads(marker.read_bytes())
                    self.assertEqual(reg["pending_rolling_enable"]["from_rolling_compose_sha256"],
                                     self.ns["PRE_SUPERVISOR_SCRATCH_SHA256"])
                    with self.assertRaisesRegex(self.refused, "rolling_enable_incomplete"):
                        self.ns["locked"]("state", args)
                    reg["pending_rolling_enable"]["from_rolling_compose_sha256"] = "0" * 64
                    original_marker = marker.read_bytes()
                    marker.write_text(json.dumps(reg))
                    with self.assertRaisesRegex(self.refused, "rolling_enable_conflict"):
                        self.ns["locked"]("enable-rolling", args)
                    marker.write_bytes(original_marker)
                self.ns["locked"]("enable-rolling", args)
                self.assertNotIn("pending_rolling_enable", json.loads(marker.read_bytes()))
                self.assertEqual(self.ns["sha256_file"](self.root / "deploy"), args.to_deploy_sha256)
                self.assertTrue(self.ns["is_rolling_stack"]())
                self.assertTrue(all(event[0] == "host-status" for event in self.events))

    def test_live_template_refuses_other_versions_and_unproven_writer(self):
        args = self.prepare_live_template()
        installed = self.root / "compose.rolling.yaml"
        candidate = self.ns["SCRIPT"].with_name("compose.rolling.yaml")
        marker = self.ns["marker"].read_bytes()
        session = self.root / "session-manifest.json"
        before = session.read_bytes()
        old, new = installed.read_bytes(), candidate.read_bytes()
        # A matching, locally recalculated digest cannot authorize another
        # source version, an extra edit, or a pre-replaced template.
        self.containers.pop("analyzer-1")
        for source, target, saved in [
            (old, new + b"# another change\n", old),
            (old + b"# previous version\n", new + b"# previous version\n", old + b"# previous version\n"),
            (old + b"# another source\n", new, old + b"# another source\n"),
            (new, new, old),
            (new, new, new + b"# changed session\n"),
            (old, old, old),
        ]:
            installed.write_bytes(source)
            candidate.write_bytes(target)
            args.to_rolling_compose_sha256 = hashlib.sha256(target).hexdigest()
            session.write_text(json.dumps(dict(json.loads(before), rolling_compose_sha256=hashlib.sha256(saved).hexdigest())))
            with self.assertRaisesRegex(self.refused, "containers_still_running"):
                self.ns["locked"]("enable-rolling", args)
            self.assertEqual(installed.read_bytes(), source)
            self.assertEqual(self.ns["marker"].read_bytes(), marker)
        installed.write_bytes(new)
        candidate.write_bytes(new)
        args.to_rolling_compose_sha256 = hashlib.sha256(new).hexdigest()
        session.write_text(json.dumps(dict(json.loads(before), rolling_compose_sha256=args.to_rolling_compose_sha256)))
        with self.assertRaisesRegex(self.refused, "unsupported_handoff_protocol"):
            self.ns["locked"]("enable-rolling", args)
        installed.write_bytes(old)
        session.write_bytes(before)
        self.slot_meta["test-nas-blue-1"]["holds_root_lock"] = False
        with self.assertRaisesRegex(self.refused, "active_slot_not_writer"):
            self.ns["locked"]("enable-rolling", args)
        self.assertEqual(self.ns["marker"].read_bytes(), marker)
        self.assertEqual(installed.read_bytes(), old)

    def test_worker_supervisor_rejects_missing_foreign_readonly_or_auto_created_scratch(self):
        for fault, mutate in {
            "missing": lambda c: c["Mounts"].clear(),
            "duplicate": lambda c: c["Mounts"].extend(c["Mounts"]),
            "volume": lambda c: c["Mounts"][0].update(Type="volume"),
            "wrong": lambda c: c["Mounts"][0].update(Source=str(self.volume)),
            "readonly": lambda c: c["Mounts"][0].update(RW=False),
            "no_spec": lambda c: c["HostConfig"]["Mounts"].clear(),
            "spec_source": lambda c: c["HostConfig"]["Mounts"][0].update(Source=str(self.volume)),
            "spec_readonly": lambda c: c["HostConfig"]["Mounts"][0].update(ReadOnly=True),
            "create": lambda c: c["HostConfig"]["Mounts"][0].update(BindOptions={"CreateMountpoint": True}),
            "permission": lambda c: None,
        }.items():
            with self.subTest(fault=fault):
                self.events.clear()
                self.faults = {"scratch_fault": mutate, "scratch_denied": fault == "permission"}
                with self.assertRaisesRegex(self.refused, "worker_supervisor_scratch_"):
                    self.ns["worker_supervisor_upgrade"](self.sup_img2, "/slots/worker-supervisor-v2.sock")
                self.assertFalse(any(ev[0] == "worker-supervisor-switch" for ev in self.events))
                self.assertNotIn("test-worker-supervisor-next-1", self.containers)
                self.assertEqual(self.ns["read_committed_slot"]()["active_supervisor"], "worker-supervisor")
                self.assertEqual(self.sup_transfers["test-worker-supervisor-1"], [2, 1, 0])
                for cid in ("test-worker-supervisor-1", "test-nas-blue-1", "analyzer-1"):
                    self.assertTrue(self.containers[cid]["State"]["Running"])

    def test_worker_supervisor_checks_scratch_before_reconciling_a_lost_reply(self):
        self.faults = {"fail_supervisor_switch_ambiguous_host_unreachable": True}
        sock = "/slots/worker-supervisor-v2.sock"
        with self.assertRaisesRegex(self.refused, "worker_supervisor_switch_ambiguous"):
            self.ns["worker_supervisor_upgrade"](self.sup_img2, sock)
        self.faults.clear()
        self.events.clear()
        self.containers["test-worker-supervisor-next-1"]["Mounts"].clear()
        with self.assertRaisesRegex(self.refused, "worker_supervisor_scratch_mismatch"):
            self.ns["worker_supervisor_upgrade"](self.sup_img2, sock)
        self.assertEqual(self.active_sup_socket, sock)
        self.assertEqual(self.ns["read_committed_slot"]()["active_supervisor"], "worker-supervisor")
        self.assertFalse(any(ev[0] in ("stop", "rm", "compose", "worker-supervisor-switch") for ev in self.events))

    def test_worker_supervisor_upgrade_persists_socket_across_deploy_rollback_and_second_upgrade(self):
        analyzer_before = json.loads(json.dumps(self.containers["analyzer-1"]))
        # 1. First supervisor upgrade: worker-supervisor -> worker-supervisor-next.
        self.sup_transfers["test-worker-supervisor-1"] = [2, 1, 0]
        self.ns["worker_supervisor_upgrade"](
            target_image=self.sup_img2, new_socket="/slots/worker-supervisor-v2.sock", expected_revision=self.rev_b)
        self.assertEqual(self.ns["facts"]["upgraded"], "worker-supervisor")
        self.assertEqual(self.ns["facts"]["active_supervisor"], "worker-supervisor-next")
        self.assertEqual(self.active_sup_socket, "/slots/worker-supervisor-v2.sock")
        self.assertTrue(self.ns["facts"]["supervisor_scratch_verified"])
        self.assertLess(self.events.index(("scratch-check", "test-worker-supervisor-next-1")),
                        next(i for i, ev in enumerate(self.events) if ev[0] == "worker-supervisor-switch"))
        self.assertTrue(self.ns["facts"]["old_drained"])
        self.assertTrue(self.ns["facts"]["old_stopped"])
        self.assertFalse(self.containers["test-worker-supervisor-1"]["State"]["Running"])
        self.assertTrue(self.containers["test-worker-supervisor-next-1"]["State"]["Running"])
        transfer_polls = [i for i, ev in enumerate(self.events) if ev[:2] == ("transfer-status", "test-worker-supervisor-1")]
        stop_idx = next(i for i, ev in enumerate(self.events) if ev == ("stop", "test-worker-supervisor-1"))
        self.assertGreaterEqual(len(transfer_polls), 3)
        self.assertGreater(stop_idx, transfer_polls[-1])
        committed = self.ns["read_committed_slot"]()
        self.assertEqual(committed["active_supervisor"], "worker-supervisor-next")
        self.assertEqual(committed["active_supervisor_socket"], "/slots/worker-supervisor-v2.sock")
        self.assertEqual(committed["active_supervisor_image"], self.sup_img2)

        # 2. Rolling host deploy receives persisted active supervisor socket!
        self.compose_starts.clear()
        self.ns["rolling_deploy"]("r2")
        svc, cfg, env_sock = self.compose_starts[-1]
        self.assertEqual(svc, "nas-green")
        self.assertEqual(cfg["environment"]["TROVE_NAS_WORKER_SUPERVISOR_SOCKET"], "/slots/worker-supervisor-v2.sock")
        self.assertEqual(env_sock, "/slots/worker-supervisor-v2.sock")

        # 3. Rolling rollback ALSO receives persisted active supervisor socket!
        self.compose_starts.clear()
        self.ns["rolling_rollback"]()
        svc, cfg, env_sock = self.compose_starts[-1]
        self.assertEqual(svc, "nas-blue")
        self.assertEqual(cfg["environment"]["TROVE_NAS_WORKER_SUPERVISOR_SOCKET"], "/slots/worker-supervisor-v2.sock")
        self.assertEqual(env_sock, "/slots/worker-supervisor-v2.sock")

        # 4. Second supervisor upgrade alternates cleanly: worker-supervisor-next -> worker-supervisor!
        self.ns["facts"].clear()
        self.sup_transfers["test-worker-supervisor-next-1"] = [1, 0]
        self.ns["worker_supervisor_upgrade"](
            target_image=self.sup_img3, new_socket="/slots/worker-supervisor-v3.sock", expected_revision=self.rev_c)
        self.assertEqual(self.ns["facts"]["active_supervisor"], "worker-supervisor")
        self.assertEqual(self.ns["facts"]["old_service"], "worker-supervisor-next")
        self.assertIn(("scratch-check", "test-worker-supervisor-1"), self.events)
        self.assertFalse(self.containers["test-worker-supervisor-next-1"]["State"]["Running"])
        self.assertTrue(self.containers["test-worker-supervisor-1"]["State"]["Running"])
        self.assertEqual(self.ns["read_committed_slot"]()["active_supervisor"], "worker-supervisor")
        self.assertEqual(self.ns["read_committed_slot"]()["active_supervisor_socket"], "/slots/worker-supervisor-v3.sock")

        # 5. Drain timeout MUST NOT kill old supervisor while active_transfers > 0.
        self.sup_transfers["test-worker-supervisor-1"] = [1]
        self.ns["facts"].clear()
        with self.assertRaisesRegex(self.refused, "worker_supervisor_drain_timeout"):
            self.ns["worker_supervisor_upgrade"](
                target_image=self.sup_img2, new_socket="/slots/worker-supervisor-v4.sock", drain_timeout=1)
        self.assertTrue(self.containers["test-worker-supervisor-1"]["State"]["Running"])
        self.assertEqual(self.ns["facts"]["remaining_transfers"], 1)
        self.assertFalse(self.ns["facts"]["old_drained"])
        self.assertEqual(self.containers["analyzer-1"], analyzer_before)

    def test_plugin_and_executor_rollout_work_on_rolling_stack(self):
        # Seed a plugin version so plugin-select can select it cleanly.
        self.plugin_versions = [
            {"plugin_id": "synthetic.a", "artifact": "demo:1", "release": "", "current": True,
             "state": "resident", "healthy": True, "replicas": 0, "active": 0, "pending": 0,
             "oldest_ms": None, "blockers": []},
            {"plugin_id": "synthetic.a", "artifact": "demo:2", "release": "p2", "current": False,
             "state": "resident", "healthy": True, "replicas": 0, "active": 0, "pending": 0,
             "oldest_ms": None, "blockers": []},
        ]
        p2 = self.root / "plugins/versions/p2"
        p2.mkdir(mode=0o700)
        exe = b"plugin-bin"
        exe_sha = hashlib.sha256(exe).hexdigest()
        exe_path = p2 / f"executable-{exe_sha}"
        exe_path.write_bytes(exe)
        exe_path.chmod(0o500)
        (p2 / "plugins.json").write_text(json.dumps({
            "plugins": [{"plugin_id": "synthetic.a", "artifact": "demo:2",
                         "executable": f"/plugins/versions/p2/executable-{exe_sha}", "env": {}}]
        }))
        (p2 / "plugins.json").chmod(0o400)
        p2.chmod(0o500)

        self.ns["facts"].clear()
        self.events.clear()
        self.ns["rollout_action"]("plugin-status", SimpleNamespace(host_release="r1", release=None))
        self.assertEqual(len(self.ns["facts"]["versions"]), 2)
        self.assertTrue(any(ev[:2] == ("plugin-status", "test-nas-blue-1") for ev in self.events))

        self.ns["facts"].clear()
        self.ns["rollout_action"]("plugin-select", SimpleNamespace(
            host_release="r1", release=None, plugin_id="synthetic.a", artifact="demo:2"))
        self.assertTrue(any(v["artifact"] == "demo:2" and v["current"] for v in self.ns["facts"]["versions"]))

        self.ns["facts"].clear()
        self.events.clear()
        self.ns["rollout_action"]("executor-status", SimpleNamespace(host_release="r1", release=None))
        self.assertEqual(self.ns["facts"]["versions"][0]["version"], "builtin")
        self.assertTrue(any(ev[:2] == ("executor-status", "test-nas-blue-1") for ev in self.events))

        # After rolling deploy to r2/green, rollout commands automatically target test-nas-green-1!
        self.ns["rolling_deploy"]("r2")
        self.ns["facts"].clear()
        self.events.clear()
        self.ns["rollout_action"]("executor-status", SimpleNamespace(host_release="r2", release=None))
        self.assertTrue(any(ev[:2] == ("executor-status", "test-nas-green-1") for ev in self.events))

        # If active slot is NOT writer, refuse with active_slot_not_writer!
        self.slot_meta["test-nas-green-1"]["holds_root_lock"] = False
        with self.assertRaisesRegex(self.refused, "active_slot_not_writer"):
            self.ns["rollout_action"]("executor-status", SimpleNamespace(host_release="r2", release=None))

    def test_history_override_targets_nas_blue_and_nas_green_on_rolling_stack(self):
        ops = self.base / "history-ops"
        ops.mkdir(mode=0o700)
        (ops / "adopt-next").write_text("#!/bin/sh\n")
        (ops / "adopt-next").chmod(0o700)
        rendered = json.loads(self.ns["history_override"](ops))
        self.assertEqual(set(rendered["services"]), {"nas-blue", "nas-green"})
        self.assertNotIn("nas", rendered["services"])
        for svc in ("nas-blue", "nas-green"):
            targets = [v["target"] for v in rendered["services"][svc]["volumes"]]
            self.assertEqual(targets, ["/history-ops", "/history-ops/adopt-next"])

    def test_rolling_stop_refuses_and_resumes_when_transfers_active_and_stops_when_zero(self):
        # Remove analyzer so destructive stop is allowed.
        self.containers.pop("analyzer-1")
        # Losing the host lease during a transfer must not stop any containers.
        self.faults["lost_renewal"] = True
        self.sup_transfers["test-worker-supervisor-1"] = [2]
        self.ns["facts"].clear()
        self.events.clear()
        with self.assertRaisesRegex(self.refused, "drain_timeout"):
            self.ns["drain_stop"](timeout=1)
        self.assertFalse(self.ns["facts"]["drained"])
        self.assertTrue(self.ns["facts"]["drain_resumed"])
        self.assertFalse(self.drain_active)
        self.assertFalse(any(ev[0] == "worker-supervisor-drain" for ev in self.events))
        self.assertTrue(any(ev[:2] == ("drain-resume", "test-nas-blue-1") for ev in self.events))
        self.assertFalse(any(ev[0] == "compose-stop" for ev in self.events))
        self.assertTrue(self.containers["test-worker-supervisor-1"]["State"]["Running"])
        self.assertTrue(self.containers["test-nas-blue-1"]["State"]["Running"])

        # An idle host must stay fenced throughout a long transfer.
        self.faults.pop("lost_renewal")
        self.sup_transfers["test-worker-supervisor-1"] = [2] * 1801 + [1, 0]
        before = self.clock
        self.ns["facts"].clear()
        self.events.clear()
        self.ns["drain_stop"](timeout=30)
        self.assertGreater(self.clock - before, 900)
        self.assertEqual(sum(ev[0] == "drain-begin" for ev in self.events), 1)
        self.assertTrue(self.ns["facts"]["drained"])
        self.assertTrue(any(ev[0] == "compose-stop" for ev in self.events))
        self.assertFalse(self.containers["test-worker-supervisor-1"]["State"]["Running"])
        self.assertFalse(self.containers["test-nas-blue-1"]["State"]["Running"])

    def test_two_consecutive_ingress_upgrades_use_distinct_health_ports_without_collision(self):
        # Verify canonical override helper for initial ingress uses 8788.
        p_init, listen_init, ov_init = self.ns["ingress_service_override"]("ingress")
        self.assertEqual(p_init, 8788)
        self.assertEqual(listen_init, "127.0.0.1:8788")
        self.assertEqual(ov_init["services"]["ingress"]["environment"]["TROVE_HEALTH_PORT"], "8788")
        self.assertEqual(ov_init["services"]["ingress"]["environment"]["TROVE_INGRESS_HEALTH_LISTEN"], "127.0.0.1:8788")
        self.assertIn("--health-listen", ov_init["services"]["ingress"]["command"])
        self.assertIn("127.0.0.1:8788", ov_init["services"]["ingress"]["command"])

        # Upgrade 1: ingress (8788) -> ingress-next (18788), coexisting in ingress-net without collision!
        self.compose_starts.clear()
        self.events.clear()
        self.ns["facts"].clear()
        self.ingress_inflight = [1, 0]
        self.ns["ingress_upgrade"](target_image=self.ing_img2, expected_revision=self.rev_b)
        svc1, cfg1, _ = self.compose_starts[-1]
        self.assertEqual(svc1, "ingress-next")
        self.assertEqual(cfg1["environment"]["TROVE_HEALTH_PORT"], "18788")
        self.assertEqual(cfg1["environment"]["TROVE_INGRESS_HEALTH_LISTEN"], "127.0.0.1:18788")
        self.assertIn("--health-listen", cfg1["command"])
        self.assertEqual(cfg1["command"][cfg1["command"].index("--health-listen") + 1], "127.0.0.1:18788")
        self.assertEqual(self.ns["facts"]["health_port"], 18788)
        self.assertEqual(self.ns["facts"]["health_listen"], "127.0.0.1:18788")
        self.assertIn(("healthcheck", "test-ingress-next-1"), self.events)
        # Management & file service on active slot remain healthy continuously.
        self.assertEqual(self.slot_meta["test-nas-blue-1"]["role"], "active")
        self.assertTrue(self.slot_meta["test-nas-blue-1"]["holds_root_lock"])
        self.assertEqual(self.fake_docker("exec", "test-nas-blue-1", "/usr/local/bin/trove-healthcheck"), b"")

        # Upgrade 2: ingress-next (18788) -> ingress (8788), again distinct non-colliding ports!
        self.compose_starts.clear()
        self.events.clear()
        self.ns["facts"].clear()
        self.ingress_inflight = [1, 0]
        self.ns["ingress_upgrade"](target_image=self.ing_img3, expected_revision=self.rev_c)
        svc2, cfg2, _ = self.compose_starts[-1]
        self.assertEqual(svc2, "ingress")
        self.assertEqual(cfg2["environment"]["TROVE_HEALTH_PORT"], "8788")
        self.assertEqual(cfg2["environment"]["TROVE_INGRESS_HEALTH_LISTEN"], "127.0.0.1:8788")
        self.assertIn("--health-listen", cfg2["command"])
        self.assertEqual(cfg2["command"][cfg2["command"].index("--health-listen") + 1], "127.0.0.1:8788")
        self.assertEqual(self.ns["facts"]["health_port"], 8788)
        self.assertEqual(self.ns["facts"]["health_listen"], "127.0.0.1:8788")
        self.assertIn(("healthcheck", "test-ingress-1"), self.events)
        self.assertEqual(self.slot_meta["test-nas-blue-1"]["role"], "active")
        self.assertTrue(self.slot_meta["test-nas-blue-1"]["holds_root_lock"])
        self.assertEqual(self.fake_docker("exec", "test-nas-blue-1", "/usr/local/bin/trove-healthcheck"), b"")

    def test_ingress_hold_duration_covers_demote_and_delayed_promote_and_renews(self):
        # Case 1: Delayed demote (8s) + delayed promote (18s, >> 10s) completes without hold expiry!
        min_expected_ms = (self.ns["HANDOFF_TIMEOUT"] + self.ns["PROMOTE_TIMEOUT"] + 15) * 1000
        self.faults = {
            "demote_delay_s": 8.0,
            "promote_delay_s": 18.0,
            "assert_hold_not_expired_on_switch": True,
        }
        self.ns["rolling_deploy"]("r2")
        self.assertGreaterEqual(len(self.ingress_hold_calls), 1)
        first_cid, first_max_ms, _ = self.ingress_hold_calls[0]
        self.assertEqual(first_cid, "test-ingress-1")
        self.assertGreaterEqual(first_max_ms, min_expected_ms)
        self.assertGreater(first_max_ms, (self.ns["HANDOFF_TIMEOUT"] + self.ns["PROMOTE_TIMEOUT"]) * 1000)
        self.assertLessEqual(first_max_ms, 180_000)
        self.assertEqual(self.ns["facts"]["active_slot"], "green")
        self.assertFalse(self.ingress_held)

        # Case 2: Slow demote (40s) pushing remaining hold < PROMOTE_TIMEOUT + 10 triggers automatic hold renewal!
        self.setUp()
        self.faults = {
            "demote_delay_s": 40.0,
            "promote_delay_s": 25.0,
            "assert_hold_not_expired_on_switch": True,
        }
        self.ns["rolling_deploy"]("r2")
        self.assertGreaterEqual(len(self.ingress_hold_calls), 2)
        self.assertTrue(self.ns["facts"].get("ingress_hold_renewed"))
        self.assertEqual(self.ns["facts"]["active_slot"], "green")
        self.assertFalse(self.ingress_held)

    def test_post_switch_candidate_crash_acquires_ingress_hold_before_isolation_and_recovery(self):
        # Case 1: Candidate B crashes right AFTER ingress-switch released hold (hold_active=False)!
        self.faults = {"post_switch_crash_candidate": True}
        with self.assertRaisesRegex(self.refused, "candidate_healthcheck_failed"):
            self.ns["rolling_deploy"]("r2")
        sw_to_b = next(i for i, ev in enumerate(self.events) if ev[:3] == ("ingress-switch", "test-ingress-1", "green"))
        rb_hold = next(i for i, ev in enumerate(self.events) if i > sw_to_b and ev[:2] == ("ingress-hold", "test-ingress-1"))
        promote_a = next(i for i, ev in enumerate(self.events) if i > sw_to_b and ev[:2] == ("host-promote", "test-nas-blue-1"))
        sw_to_a = next(i for i, ev in enumerate(self.events) if i > sw_to_b and ev[:3] == ("ingress-switch", "test-ingress-1", "blue"))
        self.assertLess(sw_to_b, rb_hold)
        self.assertLess(rb_hold, promote_a)
        self.assertLess(promote_a, sw_to_a)
        self.assertTrue(self.ns["facts"]["rollback_hold_acquired"])
        self.assertTrue(self.ns["facts"]["rolled_back"])
        self.assertFalse(self.ingress_held)
        self.assertEqual(self.ingress_slot, "blue")

        # Case 2: Running B fails healthcheck post-switch -> ingress-hold MUST precede isolating B (update/host-demote)!
        self.setUp()
        self.faults = {"fail_healthcheck_once": True}
        with self.assertRaisesRegex(self.refused, "candidate_healthcheck_failed"):
            self.ns["rolling_deploy"]("r2")
        sw_to_b = next(i for i, ev in enumerate(self.events) if ev[:3] == ("ingress-switch", "test-ingress-1", "green"))
        rb_hold = next(i for i, ev in enumerate(self.events) if i > sw_to_b and ev[:2] == ("ingress-hold", "test-ingress-1"))
        isolate_b = next(i for i, ev in enumerate(self.events)
                         if i > sw_to_b and ev[1] == "test-nas-green-1" and ev[0] in ("update", "host-demote", "stop"))
        promote_a = next(i for i, ev in enumerate(self.events) if i > sw_to_b and ev[:2] == ("host-promote", "test-nas-blue-1"))
        sw_to_a = next(i for i, ev in enumerate(self.events) if i > sw_to_b and ev[:3] == ("ingress-switch", "test-ingress-1", "blue"))
        self.assertLess(rb_hold, isolate_b)
        self.assertLess(isolate_b, promote_a)
        self.assertLess(promote_a, sw_to_a)

        # Case 3: Catastrophic failure where B crashed post-switch AND A cannot recover -> hold MUST NOT be released!
        self.setUp()
        self.faults = {"post_switch_crash_candidate": True, "fail_promote_slot": "blue"}
        with self.assertRaises(subprocess.CalledProcessError):
            self.ns["rolling_deploy"]("r2")
        sw_to_b = next(i for i, ev in enumerate(self.events) if ev[:3] == ("ingress-switch", "test-ingress-1", "green"))
        rb_hold = next(i for i, ev in enumerate(self.events) if i > sw_to_b and ev[:2] == ("ingress-hold", "test-ingress-1"))
        self.assertFalse(any(i > rb_hold and ev[0] == "ingress-release-hold" for i, ev in enumerate(self.events)))
        self.assertTrue(self.ingress_held)
        self.assertFalse(self.ns["facts"]["rolled_back"])
        self.assertTrue(self.ns["facts"]["rollback_failed"])
        self.assertTrue(self.ns["facts"]["ingress_hold_retained"])
        self.assertIsNotNone(self.ns["pending_rollback"]())

    def test_double_lost_response_preserves_pending_rollback_until_single_writer_verified(self):
        # Inject TWO consecutive lost responses: host-handoff-prepare timeout (after demoting A) + host-resume timeout!
        for extra_fault in ({}, {"timeout_status_after_prepare": True}):
            with self.subTest(extra_fault=extra_fault):
                self.setUp()
                self.faults = {
                    "timeout_prepare_after_demote": True,
                    "timeout_resume": True,
                    **extra_fault,
                }
                with self.assertRaisesRegex(self.refused, "old_writer_unproven"):
                    self.ns["rolling_deploy"]("r2")
                # MUST NOT delete candidate container or unlink pending-rollback.json or release ingress hold!
                self.assertIn("test-nas-green-1", self.containers)
                self.assertTrue((self.root / "pending-rollback.json").is_file())
                self.assertIsNotNone(self.ns["pending_rollback"]())
                self.assertEqual(self.ns["facts"]["pending_rollback"], "r2")
                self.assertTrue(self.ns["facts"]["rollback_required"])
                self.assertFalse(self.ns["facts"]["old_slot_preserved"])
                self.assertTrue(self.ingress_held)
                self.assertFalse(any(ev[0] == "ingress-release-hold" for ev in self.events))

                # Further deploy attempts are strictly blocked by pending-rollback.json.
                with self.assertRaisesRegex(self.refused, "rollback_required"):
                    self.ns["rolling_deploy"]("r2")

                # Operator recovery via rolling_rollback restores a proven single writer and clears journal!
                self.faults.clear()
                self.ns["facts"].clear()
                self.ns["rolling_rollback"]()
                self.assertTrue(self.ns["facts"]["rolled_back"])
                self.assertEqual(self.ns["facts"]["active_slot"], "blue")
                self.assertEqual(self.slot_meta["test-nas-blue-1"]["role"], "active")
                self.assertTrue(self.slot_meta["test-nas-blue-1"]["holds_root_lock"])
                self.assertNotIn("test-nas-green-1", self.containers)
                self.assertIsNone(self.ns["pending_rollback"]())
                self.assertFalse(self.ingress_held)

        # Positive contrast: if prepare + resume both lose reply WITHOUT demoting A, and re-probe
        # host-status + host-epoch + healthcheck positively proves A is single active writer, cleanup proceeds!
        self.setUp()
        self.faults = {"lost_prepare_reply": True, "timeout_resume": True}
        with self.assertRaisesRegex(self.refused, "old_writer_unproven"):
            self.ns["rolling_deploy"]("r2")
        self.assertNotIn("test-nas-green-1", self.containers)
        self.assertIsNone(self.ns["pending_rollback"]())
        self.assertTrue(self.ns["facts"]["old_slot_preserved"])
        self.assertFalse(self.ingress_held)

    def test_leftover_demoted_slot_reconciles_on_next_upgrade_and_rollback(self):
        # Commit r1/blue -> r2/green cleanly.
        self.ns["rolling_deploy"]("r2")
        self.assertEqual(self.ns["read_committed_slot"]()["active_slot"], "green")
        self.assertIsNone(self.ns["pending_rollback"]())

        # Simulate interruption right after commit while old demoted blue container is STILL running!
        self.containers["test-nas-blue-1"]["State"].update(Running=True, Status="running")
        self.slot_meta["test-nas-blue-1"].update(role="demoted", holds_root_lock=False, writer_epoch=10,
                                                  inflight_requests=0, active_connections=0)
        self.write_release("r3", self.img_a, base="r2")

        # 1. Next upgrade r2 -> r3 reconciles leftover blue without touching active writer green!
        self.events.clear()
        self.ns["facts"].clear()
        self.ns["rolling_deploy"]("r3")
        stop_blue_idx = next(i for i, ev in enumerate(self.events) if ev == ("stop", "test-nas-blue-1"))
        prep_green_idx = next(i for i, ev in enumerate(self.events) if ev[:2] == ("host-handoff-prepare", "test-nas-green-1"))
        self.assertLess(stop_blue_idx, prep_green_idx)
        # Active writer green was NEVER stopped or touched before handoff-prepare.
        self.assertFalse(any(i < prep_green_idx and ev[1] == "test-nas-green-1"
                             and ev[0] in ("stop", "rm", "update", "host-demote")
                             for i, ev in enumerate(self.events)))
        self.assertEqual(self.ns["facts"]["leftover_candidate_reconciled"], "test-nas-blue-1")
        self.assertEqual(self.ns["facts"]["active_slot"], "blue")
        self.assertEqual(self.ns["facts"]["writer_epoch"], 12)
        self.assertEqual(self.ns["pointer"]("current"), "r3")

        # 2. Explicit rollback r3 -> r2 while leftover demoted green is STILL running!
        self.containers["test-nas-green-1"]["State"].update(Running=True, Status="running")
        self.slot_meta["test-nas-green-1"].update(role="demoted", holds_root_lock=False, writer_epoch=11,
                                                   inflight_requests=0, active_connections=0)
        self.events.clear()
        self.ns["facts"].clear()
        self.ns["rolling_rollback"]()
        stop_green_idx = next(i for i, ev in enumerate(self.events) if ev == ("stop", "test-nas-green-1"))
        prep_blue_idx = next(i for i, ev in enumerate(self.events) if ev[:2] == ("host-handoff-prepare", "test-nas-blue-1"))
        self.assertLess(stop_green_idx, prep_blue_idx)
        self.assertEqual(self.ns["facts"]["leftover_candidate_reconciled"], "test-nas-green-1")
        self.assertEqual(self.ns["facts"]["active_slot"], "green")
        self.assertEqual(self.ns["facts"]["writer_epoch"], 13)
        self.assertEqual(self.ns["pointer"]("current"), "r2")

        # 3. Safety refusal: if candidate slot claims holds_root_lock=True, MUST refuse and NOT stop either container!
        self.containers["test-nas-blue-1"]["State"].update(Running=True, Status="running")
        self.slot_meta["test-nas-blue-1"].update(role="active", holds_root_lock=True, writer_epoch=13)
        self.events.clear()
        with self.assertRaisesRegex(self.refused, "candidate_slot_busy"):
            self.ns["rolling_deploy"]("r3")
        self.assertFalse(any(ev[0] == "stop" for ev in self.events))

    def test_long_media_streams_preserve_old_slot_past_drain_grace(self):
        # Active long media stream on old slot blue exceeds DRAIN_GRACE!
        self.slot_meta["test-nas-blue-1"]["inflight_requests"] = 2
        self.slot_meta["test-nas-blue-1"]["active_connections"] = 1
        self.events.clear()
        self.ns["facts"].clear()
        self.ns["rolling_deploy"]("r2")
        self.assertEqual(self.ns["facts"]["active_slot"], "green")
        self.assertNotIn(("stop", "test-nas-blue-1"), self.events)
        self.assertTrue(self.containers["test-nas-blue-1"]["State"]["Running"])
        self.assertEqual(self.containers["test-nas-blue-1"]["HostConfig"]["RestartPolicy"]["Name"], "no")
        self.assertTrue(self.ns["facts"]["old_slot_draining"])
        self.assertFalse(self.ns["facts"]["old_slot_stopped"])
        self.assertEqual(self.ns["facts"]["old_slot_drain"], {
            "drained": False, "stopped": False, "inflight_requests": 2, "active_connections": 1,
        })

        # While the long media stream is still running on blue, next upgrade refuses to kill it!
        self.write_release("r3", self.img_a, base="r2")
        self.events.clear()
        with self.assertRaisesRegex(self.refused, "candidate_slot_busy"):
            self.ns["rolling_deploy"]("r3")
        self.assertNotIn(("stop", "test-nas-blue-1"), self.events)
        self.assertTrue(self.containers["test-nas-blue-1"]["State"]["Running"])

        # Once the long media stream finishes, next upgrade stops blue cleanly and proceeds!
        self.slot_meta["test-nas-blue-1"]["inflight_requests"] = 0
        self.slot_meta["test-nas-blue-1"]["active_connections"] = 0
        self.ns["facts"].clear()
        self.ns["rolling_deploy"]("r3")
        self.assertEqual(self.ns["facts"]["active_slot"], "blue")
        self.assertTrue(self.ns["facts"]["old_slot_stopped"])
        self.assertFalse(self.ns["facts"]["old_slot_draining"])

    def commit_supervisor_before_policy_failure(self):
        sock = "/slots/worker-supervisor-v2.sock"
        self.faults = {"fail_update_policy_cid": "test-worker-supervisor-next-1"}
        self.events.clear()
        self.ns["facts"].clear()
        with self.assertRaisesRegex(self.refused, "startup_restart_policy_mismatch"):
            self.ns["worker_supervisor_upgrade"](
                target_image=self.sup_img2, new_socket=sock, expected_revision=self.rev_b)
        # Newly active supervisor MUST NOT be stopped or deleted, and committed-slot.json MUST be persisted!
        self.assertNotIn(("stop", "test-worker-supervisor-next-1"), self.events)
        self.assertNotIn(("rm", "test-worker-supervisor-next-1"), self.events)
        self.assertTrue(self.containers["test-worker-supervisor-next-1"]["State"]["Running"])
        committed = self.ns["read_committed_slot"]()
        self.assertEqual(committed["active_supervisor"], "worker-supervisor-next")
        self.assertEqual(committed["active_supervisor_socket"], sock)
        self.assertEqual(committed["active_supervisor_image"], self.sup_img2)
        self.faults.clear()
        self.events.clear()
        self.ns["facts"].clear()
        return sock

    def test_worker_supervisor_same_socket_restores_policy_and_resumes_drain_until_stopped(self):
        old, active = "test-worker-supervisor-1", "test-worker-supervisor-next-1"
        old_sock = self.active_sup_socket
        # The outgoing supervisor can still be running the pre-bind template.
        self.containers[old]["Mounts"].clear()
        self.containers[old]["HostConfig"]["Mounts"].clear()
        sock = self.commit_supervisor_before_policy_failure()
        record = self.ns["committed_slot_path"]()
        before = (record.stat().st_ino, record.read_bytes())
        preserved = {cid: json.loads(json.dumps(self.containers[cid]))
                     for cid in ("test-nas-blue-1", "test-pg-1", "test-ingress-1", "analyzer-1")}
        upgrade = self.ns["worker_supervisor_upgrade"]
        self.sup_transfers[old] = [2]
        self.sup_transfers[active] = [1]
        self.faults["fail_update_policy_cid"] = active
        with self.assertRaisesRegex(self.refused, "startup_restart_policy_mismatch"):
            upgrade(self.sup_img2, sock)
        self.assertNotIn(old, self.sup_draining)
        self.faults.clear()
        with self.assertRaisesRegex(self.refused, "worker_supervisor_drain_timeout"):
            upgrade(self.sup_img2, sock, drain_timeout=1)
        self.assertEqual(self.ns["facts"]["remaining_transfers"], 2)
        self.assertFalse(self.ns["facts"]["old_drained"])
        self.assertTrue(self.containers[old]["State"]["Running"])
        self.assertEqual(self.ns["restart_policy"](self.containers[active]), "unless-stopped")
        self.assertLess(self.events.index(("update", active, "unless-stopped")),
                        self.events.index(("worker-supervisor-drain", old, "--supervisor-socket", old_sock)))
        self.assertFalse(any(ev[0] in ("stop", "rm", "compose", "worker-supervisor-switch") for ev in self.events))

        self.events.clear()
        self.sup_transfers[old] = [1, 0, 0]
        upgrade(self.sup_img2, sock)
        self.assertTrue(self.ns["facts"]["supervisor_switch_reconciled"])
        self.assertEqual(self.ns["facts"]["active_supervisor"], "worker-supervisor-next")
        self.assertEqual(self.ns["facts"]["old_container"], old)
        self.assertFalse(self.containers[old]["State"]["Running"])
        self.assertEqual(self.sup_transfers[old], [0])
        self.assertTrue(all(ev[2:] == ("--supervisor-socket", old_sock) for ev in self.events
                            if ev[:2] == ("transfer-status", old)))
        self.assertEqual([ev for ev in self.events if ev[0] in ("stop", "rm", "compose", "worker-supervisor-switch")],
                         [("stop", old)])
        for removed in (False, True):
            if removed:
                self.containers.pop(old)
                self.networks[0]["Containers"].pop(old)
            self.events.clear()
            upgrade(self.sup_img2, sock)
            self.assertTrue(self.ns["facts"]["old_stopped"] and self.ns["facts"]["supervisor_scratch_verified"])
            self.assertFalse(any(ev[1] == old or ev[0] in ("update", "compose", "stop", "rm", "worker-supervisor-switch")
                                 for ev in self.events))
        self.assertTrue(self.containers[active]["State"]["Running"])
        self.assertEqual((record.stat().st_ino, record.read_bytes()), before)
        self.assertEqual({cid: self.containers[cid] for cid in preserved}, preserved)

    def test_worker_supervisor_same_socket_refuses_unproven_owner_or_mismatched_target(self):
        active = "test-worker-supervisor-next-1"
        old = "test-worker-supervisor-1"
        sock = self.commit_supervisor_before_policy_failure()
        committed = self.ns["read_committed_slot"]()
        for fault, mutate in {
            "host socket": lambda: patch.object(self, "active_sup_socket", "/slots/worker-supervisor-other.sock"),
            "missing socket": lambda: patch.dict(self.faults, omit_active_supervisor_socket=True),
            "writer": lambda: patch.dict(self.slot_meta["test-nas-blue-1"], holds_root_lock=False),
            "role": lambda: patch.dict(self.slot_meta["test-nas-blue-1"], role="demoted"),
            "host image": lambda: patch.dict(self.containers["test-nas-blue-1"], Image=self.img_b),
            "requested image": lambda: patch.object(self, "sup_img2", self.sup_img3),
            "running image": lambda: patch.dict(self.containers[active], Image=self.sup_img3),
            "active command": lambda: patch.dict(self.containers[active]["Config"], Cmd=self.containers[old]["Config"]["Cmd"]),
            "shared socket": lambda: patch.dict(self.containers[old]["Config"], Cmd=self.containers[active]["Config"]["Cmd"]),
            "scratch": lambda: patch.dict(self.containers[active], Mounts=[]),
            "permission": lambda: patch.dict(self.faults, scratch_denied=True),
            "draining": lambda: patch.dict(self.sup_draining, {active: True}),
        }.items():
            with self.subTest(fault=fault), mutate():
                with self.assertRaises(self.refused):
                    self.ns["worker_supervisor_upgrade"](self.sup_img2, sock)
                self.assertEqual(self.ns["read_committed_slot"](), committed)
                self.assertEqual(self.ns["restart_policy"](self.containers[active]), "no")
                self.assertEqual(self.sup_transfers[old], [2, 1, 0])
                self.assertTrue(all(ev[0] in ("host-status", "scratch-check", "transfer-status") for ev in self.events))

    def test_worker_supervisor_same_socket_rechecks_container_identity_before_recovery(self):
        sock = self.commit_supervisor_before_policy_failure()
        active = "test-worker-supervisor-next-1"
        old = "test-worker-supervisor-1"
        for cid in ("test-nas-blue-1", active, old):
            with self.subTest(cid=cid):
                def changed_container(*args, **kwargs):
                    result = self.fake_docker(*args, **kwargs)
                    if args == ("container", "inspect", cid):
                        item, = json.loads(result)
                        item["State"]["StartedAt"] = "restarted"
                        return json.dumps([item]).encode()
                    return result

                with patch.dict(self.ns, docker=changed_container), self.assertRaisesRegex(self.refused, "drain_host_changed"):
                    self.ns["worker_supervisor_upgrade"](self.sup_img2, sock)
                self.assertEqual(self.ns["restart_policy"](self.containers[active]), "no")
                self.assertNotIn(old, self.sup_draining)
                self.assertTrue(self.containers[old]["State"]["Running"])

    def test_worker_supervisor_reverse_switch_retries_only_after_confirmed_zero(self):
        upgrade = self.ns["worker_supervisor_upgrade"]
        old, active = "test-worker-supervisor-next-1", "test-worker-supervisor-1"
        old_sock, sock = "/slots/worker-supervisor-v2.sock", "/slots/worker-supervisor-v3.sock"
        upgrade(self.sup_img2, old_sock)
        self.faults["fail_update_policy_cid"] = active
        with self.assertRaisesRegex(self.refused, "startup_restart_policy_mismatch"):
            upgrade(self.sup_img3, sock)
        self.faults.clear()
        self.events.clear()
        self.sup_transfers[old] = [0, 1]
        with self.assertRaisesRegex(self.refused, "worker_supervisor_drain_timeout"):
            upgrade(self.sup_img3, sock)
        self.assertTrue(self.containers[old]["State"]["Running"])
        self.assertEqual(self.ns["restart_policy"](self.containers[active]), "unless-stopped")
        self.assertIn(("worker-supervisor-drain", old, "--supervisor-socket", old_sock), self.events)
        self.sup_transfers[old] = [0]
        upgrade(self.sup_img3, sock)
        self.assertEqual(self.ns["facts"]["active_supervisor"], "worker-supervisor")
        self.assertEqual(self.active_sup_socket, sock)
        self.assertTrue(self.containers[active]["State"]["Running"])
        self.assertFalse(self.containers[old]["State"]["Running"])
        self.assertFalse(any(ev[0] in ("compose", "rm", "worker-supervisor-switch") for ev in self.events))

    def test_worker_supervisor_upgrade_retry_with_new_socket_refuses_busy_slot(self):
        # After drain timeout leaves old supervisor running with active_transfers > 0,
        # retry MUST refuse with worker_supervisor_slot_busy without calling compose --force-recreate!
        self.sup_transfers["test-worker-supervisor-1"] = [1]
        with self.assertRaisesRegex(self.refused, "worker_supervisor_drain_timeout"):
            self.ns["worker_supervisor_upgrade"](
                target_image=self.sup_img2, new_socket="/slots/worker-supervisor-v2.sock", drain_timeout=1)
        self.assertTrue(self.containers["test-worker-supervisor-1"]["State"]["Running"])
        self.assertEqual(self.ns["read_committed_slot"]()["active_supervisor"], "worker-supervisor-next")

        self.events.clear()
        self.compose_starts.clear()
        self.ns["facts"].clear()
        with self.assertRaisesRegex(self.refused, "worker_supervisor_slot_busy"):
            self.ns["worker_supervisor_upgrade"](
                target_image=self.sup_img3, new_socket="/slots/worker-supervisor-v3.sock", expected_revision=self.rev_c)
        self.assertEqual(self.compose_starts, [])
        self.assertFalse(any(ev[0] == "compose" for ev in self.events))
        self.assertTrue(self.containers["test-worker-supervisor-1"]["State"]["Running"])
        self.assertEqual(self.ns["facts"]["active_transfers"], 1)

        # Once active_transfers drain to 0, retry proceeds cleanly!
        self.sup_transfers["test-worker-supervisor-1"] = [0]
        self.sup_transfers["test-worker-supervisor-next-1"] = [0]
        self.ns["worker_supervisor_upgrade"](
            target_image=self.sup_img3, new_socket="/slots/worker-supervisor-v3.sock", expected_revision=self.rev_c)
        self.assertEqual(self.ns["read_committed_slot"]()["active_supervisor"], "worker-supervisor")
        self.assertEqual(self.ns["read_committed_slot"]()["active_supervisor_socket"], "/slots/worker-supervisor-v3.sock")

    def test_rolling_stop_drain_timeout_resumes_all_drained_supervisors(self):
        # Remove analyzer so destructive stop is permitted, and have TWO running supervisors!
        self.containers.pop("analyzer-1")
        self.containers["test-worker-supervisor-next-1"] = self._mk_container(
            "test-worker-supervisor-next-1", "worker-supervisor-next", self.sup_img2)
        self.networks[0]["Containers"]["test-worker-supervisor-next-1"] = {}
        # A transfer raced the final fence after the first empty snapshot.
        self.sup_transfers["test-worker-supervisor-1"] = [0, 1]
        self.sup_transfers["test-worker-supervisor-next-1"] = [0, 2]
        self.ns["facts"].clear()
        self.events.clear()
        with self.assertRaisesRegex(self.refused, "drain_timeout"):
            self.ns["drain_stop"](timeout=1)
        self.assertFalse(self.ns["facts"]["drained"])
        self.assertTrue(self.ns["facts"]["drain_resumed"])
        for sup_cid in ("test-worker-supervisor-1", "test-worker-supervisor-next-1"):
            self.assertIn(("worker-supervisor-drain", sup_cid), self.events)
            self.assertIn(("worker-supervisor-resume", sup_cid), self.events)
            self.assertFalse(self.sup_draining[sup_cid])
            self.assertLess(self.events.index(("worker-supervisor-resume", sup_cid)),
                            self.events.index(("drain-resume", "test-nas-blue-1", "tok-roll")))
            self.assertTrue(self.containers[sup_cid]["State"]["Running"])
        self.assertEqual(set(self.ns["facts"]["supervisors_resumed"]),
                         {"test-worker-supervisor-1", "test-worker-supervisor-next-1"})

    def test_compose_rolling_worker_net_topology_distinct_slot_health_ports_and_supervisor_input_mount(self):
        text = Path(__file__).with_name("compose.rolling.yaml").read_text()
        # Extract top-level blocks to verify #12 (worker-net + distinct slot health ports) and #13 (/input mount).
        nas_slot_block = text.split("x-nas-slot: &nas-slot\n", 1)[1].split("\nx-ingress-common:", 1)[0]
        sup_block = text.split("x-worker-supervisor-common: &worker-supervisor-common\n", 1)[1].split("\nnetworks:", 1)[0]
        services_block = text.split("\nservices:\n", 1)[1]
        worker_net_block = services_block.split("  worker-net:\n", 1)[1].split("\n  worker-supervisor:\n", 1)[0]
        sup_svc_block = services_block.split("  worker-supervisor:\n", 1)[1].split("\n  worker-supervisor-next:\n", 1)[0]
        sup_next_block = services_block.split("  worker-supervisor-next:\n", 1)[1].split("\n  nas-blue:\n", 1)[0]
        blue_block = services_block.split("  nas-blue:\n", 1)[1].split("\n  nas-green:\n", 1)[0]
        green_block = services_block.split("  nas-green:\n", 1)[1]

        # #12: worker-net + shared network_mode: "service:worker-net" across nas-blue/nas-green/worker-supervisor(-next).
        self.assertIn("restart: unless-stopped", worker_net_block)
        self.assertIn("read_only: true", worker_net_block)
        self.assertNotIn("ports:", worker_net_block)
        for blk in (nas_slot_block, sup_block):
            self.assertIn('network_mode: "service:worker-net"', blk)
            self.assertIn("worker-net:\n      condition: service_started", blk)
        self.assertIn("<<: *nas-slot", blue_block)
        self.assertIn("<<: *nas-slot", green_block)
        self.assertIn("<<: *worker-supervisor-common", sup_svc_block)
        self.assertIn("<<: *worker-supervisor-common", sup_next_block)
        # Distinct loopback health ports on nas-blue (8788) and nas-green (18788).
        self.assertIn('TROVE_HEALTH_PORT: "8788"', blue_block)
        self.assertIn('TROVE_NAS_HEALTH_LISTEN: "127.0.0.1:8788"', blue_block)
        self.assertIn('"127.0.0.1:8788"', blue_block)
        self.assertIn('TROVE_HEALTH_PORT: "18788"', green_block)
        self.assertIn('TROVE_NAS_HEALTH_LISTEN: "127.0.0.1:18788"', green_block)
        self.assertIn('"127.0.0.1:18788"', green_block)

        # #13: read-only /input mount on both worker-supervisor and worker-supervisor-next.
        self.assertIn("source: ${INPUT_ROOT:?local import input directory required}", sup_block)
        self.assertIn("target: /input\n      read_only: true", sup_block)
        self.assertNotIn("volumes:", sup_svc_block)
        self.assertNotIn("volumes:", sup_next_block)

        # Transition when worker-net is missing on a legacy rolling stack: rolling_deploy starts worker-net first!
        self.containers.pop("test-worker-net-1")
        self.networks[0]["Containers"].pop("test-worker-net-1", None)
        self.compose_starts.clear()
        self.events.clear()
        self.ns["facts"].clear()
        self.ns["rolling_deploy"]("r2")
        self.assertEqual([svc for svc, _, _ in self.compose_starts], ["worker-net", "nas-green"])
        self.assertTrue(self.containers["test-worker-net-1"]["State"]["Running"])
        _, green_cfg, _ = self.compose_starts[1]
        self.assertEqual(green_cfg["environment"]["TROVE_HEALTH_PORT"], "18788")
        self.assertEqual(green_cfg["environment"]["TROVE_NAS_HEALTH_LISTEN"], "127.0.0.1:18788")
        self.assertEqual(green_cfg["command"][green_cfg["command"].index("--health-listen") + 1], "127.0.0.1:18788")
        self.assertEqual(self.ns["facts"]["active_slot"], "green")

        # Rolling rollback back to blue starts nas-blue on 8788 while green is on 18788 (zero collision!).
        self.compose_starts.clear()
        self.ns["rolling_rollback"]()
        self.assertEqual([svc for svc, _, _ in self.compose_starts], ["nas-blue"])
        _, blue_cfg, _ = self.compose_starts[0]
        self.assertEqual(blue_cfg["environment"]["TROVE_HEALTH_PORT"], "8788")
        self.assertEqual(blue_cfg["environment"]["TROVE_NAS_HEALTH_LISTEN"], "127.0.0.1:8788")
        self.assertEqual(blue_cfg["command"][blue_cfg["command"].index("--health-listen") + 1], "127.0.0.1:8788")

        # Transition when worker-net is missing during worker_supervisor_upgrade: starts worker-net first!
        self.setUp()
        self.containers.pop("test-worker-net-1")
        self.networks[0]["Containers"].pop("test-worker-net-1", None)
        self.compose_starts.clear()
        self.ns["worker_supervisor_upgrade"](
            target_image=self.sup_img2, new_socket="/slots/worker-supervisor-v2.sock", expected_revision=self.rev_b)
        self.assertEqual([svc for svc, _, _ in self.compose_starts], ["worker-net", "worker-supervisor-next"])
        self.assertTrue(self.containers["test-worker-net-1"]["State"]["Running"])

    def test_ingress_handoff_lost_reply_reconciles_ownership_and_never_destroys_owner(self):
        # Case A: Lost ingress-handoff reply AFTER FD transfer committed -> reconciles owner="next", preserves owner!
        self.faults = {"lost_handoff_reply_after_transfer": True}
        self.ingress_inflight = [1, 0]
        self.ns["facts"].clear()
        self.events.clear()
        self.ns["ingress_upgrade"](target_image=self.ing_img2, expected_revision=self.rev_b)
        self.assertTrue(self.ns["facts"]["ingress_handoff_reconciled"])
        self.assertEqual(self.ns["facts"]["active_ingress"], "ingress-next")
        self.assertTrue(self.ns["facts"]["old_stopped"])
        self.assertTrue(self.containers["test-ingress-next-1"]["State"]["Running"])
        self.assertEqual(self.containers["test-ingress-next-1"]["HostConfig"]["RestartPolicy"]["Name"], "unless-stopped")
        self.assertNotIn(("stop", "test-ingress-next-1"), self.events)
        self.assertNotIn(("rm", "test-ingress-next-1"), self.events)
        self.assertFalse(self.containers["test-ingress-1"]["State"]["Running"])
        self.assertEqual(self.ns["read_committed_slot"]()["active_ingress"], "ingress-next")
        self.assertIsNone(self.ns["read_ingress_handoff"]())

        # Case B: Failure BEFORE FD transfer -> positively proves owner="old" via shared + receiver private sockets!
        self.setUp()
        self.faults = {"fail_handoff_before_transfer": True}
        self.ns["facts"].clear()
        self.events.clear()
        with self.assertRaises(subprocess.TimeoutExpired):
            self.ns["ingress_upgrade"](target_image=self.ing_img2, expected_revision=self.rev_b)
        self.assertNotIn("test-ingress-next-1", self.containers)
        self.assertTrue(self.containers["test-ingress-1"]["State"]["Running"])
        self.assertEqual(self.ingress_shared_owner, "test-ingress-1")
        self.assertIsNone(self.ns["read_ingress_handoff"]())

        # Case C: Failure before transfer when receiver private socket is unreachable -> MUST NOT delete receiver!
        self.setUp()
        self.faults = {"fail_handoff_before_transfer": True, "timeout_ingress_priv_cids": {"test-ingress-next-1"}}
        self.ns["facts"].clear()
        self.events.clear()
        with self.assertRaisesRegex(self.refused, "ingress_handoff_ambiguous"):
            self.ns["ingress_upgrade"](target_image=self.ing_img2, expected_revision=self.rev_b)
        self.assertTrue(self.containers["test-ingress-next-1"]["State"]["Running"])
        self.assertTrue(self.containers["test-ingress-1"]["State"]["Running"])
        self.assertNotIn(("rm", "test-ingress-next-1"), self.events)
        journal = self.ns["read_ingress_handoff"]()
        self.assertIsNotNone(journal)
        self.assertEqual(journal["phase"], "handoff_pending")
        self.assertEqual((self.root / "slots/ingress-handoff.json").lstat().st_mode & 0o777, 0o600)

        # Case D: Ambiguous lost reply with shared control socket unreachable -> preserves BOTH containers & journal,
        # and retry once shared control socket is reachable reconciles owner="next" without destroying owner!
        self.setUp()
        self.faults = {"handoff_ambiguous_shared_unreachable": True}
        self.ns["facts"].clear()
        self.events.clear()
        with self.assertRaisesRegex(self.refused, "ingress_handoff_ambiguous"):
            self.ns["ingress_upgrade"](target_image=self.ing_img2, expected_revision=self.rev_b)
        self.assertTrue(self.ns["facts"]["ingress_handoff_ambiguous"])
        self.assertTrue(self.containers["test-ingress-1"]["State"]["Running"])
        self.assertTrue(self.containers["test-ingress-next-1"]["State"]["Running"])
        self.assertNotIn(("stop", "test-ingress-next-1"), self.events)
        self.assertNotIn(("rm", "test-ingress-next-1"), self.events)
        self.assertIsNotNone(self.ns["read_ingress_handoff"]())

        # Retry once shared socket is reachable again: reconciles ingress-next as committed owner, drains old, then upgrades cleanly!
        self.faults.clear()
        self.ingress_inflight = [0]
        self.ns["facts"].clear()
        self.events.clear()
        self.ns["ingress_upgrade"](target_image=self.ing_img3, expected_revision=self.rev_c)
        # Reconciled ingress-next became committed active, stopped old ingress, then upgraded ingress-next -> ingress (ing_img3).
        self.assertEqual(self.ns["facts"]["old_service"], "ingress-next")
        self.assertEqual(self.ns["facts"]["active_ingress"], "ingress")
        self.assertEqual(self.containers["test-ingress-1"]["Image"], self.ing_img3)
        self.assertEqual(self.ns["read_committed_slot"]()["active_ingress"], "ingress")
        self.assertIsNone(self.ns["read_ingress_handoff"]())

        # Case E: Brief post-handoff ENOENT/ECONNREFUSED socket takeover window is retried cleanly!
        self.setUp()
        self.faults = {"delay_shared_takeover_after_handoff": 2}
        self.ingress_inflight = [0]
        self.ns["ingress_upgrade"](target_image=self.ing_img2, expected_revision=self.rev_b)
        self.assertEqual(self.ns["facts"]["active_ingress"], "ingress-next")
        self.assertTrue(self.containers["test-ingress-next-1"]["State"]["Running"])
        self.assertEqual(self.faults.get("delay_shared_takeover_polls"), 0)

    def test_worker_supervisor_switch_lost_reply_reconciles_via_host_status_and_never_deletes_selected(self):
        # Case A: Lost reply AFTER host switched active_supervisor_socket -> reconciles via host-status!
        self.faults = {"lost_supervisor_switch_after_commit": True}
        self.sup_transfers["test-worker-supervisor-1"] = [1, 0]
        self.ns["facts"].clear()
        self.events.clear()
        self.ns["worker_supervisor_upgrade"](
            target_image=self.sup_img2, new_socket="/slots/worker-supervisor-v2.sock", expected_revision=self.rev_b)
        self.assertTrue(self.ns["facts"]["supervisor_switch_reconciled"])
        self.assertEqual(self.ns["facts"]["active_supervisor"], "worker-supervisor-next")
        self.assertTrue(self.containers["test-worker-supervisor-next-1"]["State"]["Running"])
        self.assertEqual(self.containers["test-worker-supervisor-next-1"]["HostConfig"]["RestartPolicy"]["Name"], "unless-stopped")
        self.assertNotIn(("stop", "test-worker-supervisor-next-1"), self.events)
        self.assertNotIn(("rm", "test-worker-supervisor-next-1"), self.events)
        self.assertFalse(self.containers["test-worker-supervisor-1"]["State"]["Running"])
        self.assertEqual(self.ns["read_committed_slot"]()["active_supervisor_socket"], "/slots/worker-supervisor-v2.sock")

        # Case B: Lost reply BEFORE host switched -> host-status still reports old_sock -> resumes old & cleans candidate!
        self.setUp()
        self.faults = {"fail_supervisor_switch_before_commit": True}
        self.events.clear()
        with self.assertRaises(subprocess.TimeoutExpired):
            self.ns["worker_supervisor_upgrade"](
                target_image=self.sup_img2, new_socket="/slots/worker-supervisor-v2.sock", expected_revision=self.rev_b)
        self.assertNotIn("test-worker-supervisor-next-1", self.containers)
        self.assertTrue(self.containers["test-worker-supervisor-1"]["State"]["Running"])
        self.assertIn(("worker-supervisor-resume", "test-worker-supervisor-1"), self.events)

        # Case C: Ambiguous lost reply AND host-status unreachable -> NEVER deletes possibly selected supervisor!
        self.setUp()
        self.faults = {"fail_supervisor_switch_ambiguous_host_unreachable": True}
        self.sup_transfers["test-worker-supervisor-1"] = [0]
        self.sup_transfers["test-worker-supervisor-next-1"] = [0]
        self.ns["facts"].clear()
        self.events.clear()
        with self.assertRaisesRegex(self.refused, "worker_supervisor_switch_ambiguous"):
            self.ns["worker_supervisor_upgrade"](
                target_image=self.sup_img2, new_socket="/slots/worker-supervisor-v2.sock", expected_revision=self.rev_b)
        self.assertTrue(self.ns["facts"]["switch_ambiguous"])
        self.assertTrue(self.containers["test-worker-supervisor-next-1"]["State"]["Running"])
        self.assertNotIn(("stop", "test-worker-supervisor-next-1"), self.events)
        self.assertNotIn(("rm", "test-worker-supervisor-next-1"), self.events)

        # While host-status is STILL unreachable, retry MUST refuse without recreating worker-supervisor-next!
        self.compose_starts.clear()
        self.events.clear()
        with self.assertRaisesRegex(self.refused, "worker_supervisor_switch_ambiguous"):
            self.ns["worker_supervisor_upgrade"](
                target_image=self.sup_img3, new_socket="/slots/worker-supervisor-v3.sock", expected_revision=self.rev_c)
        self.assertEqual(self.compose_starts, [])
        self.assertTrue(self.containers["test-worker-supervisor-next-1"]["State"]["Running"])

        # Once host-status recovers (reporting v2), retrying with same target v2 finishes reconciliation cleanly!
        self.faults.clear()
        self.compose_starts.clear()
        self.ns["facts"].clear()
        self.events.clear()
        self.ns["worker_supervisor_upgrade"](
            target_image=self.sup_img2, new_socket="/slots/worker-supervisor-v2.sock", expected_revision=self.rev_b)
        self.assertEqual(self.compose_starts, [])
        self.assertTrue(self.ns["facts"]["supervisor_switch_reconciled"])
        self.assertTrue(self.containers["test-worker-supervisor-next-1"]["State"]["Running"])
        self.assertEqual(self.containers["test-worker-supervisor-next-1"]["HostConfig"]["RestartPolicy"]["Name"], "unless-stopped")
        self.assertFalse(self.containers["test-worker-supervisor-1"]["State"]["Running"])
        self.assertEqual(self.ns["read_committed_slot"]()["active_supervisor"], "worker-supervisor-next")
        self.assertEqual(self.ns["read_committed_slot"]()["active_supervisor_socket"], "/slots/worker-supervisor-v2.sock")

        # Also test retrying with a NEW target v3 directly after ambiguous switch to v2 (must NOT recreate v2!).
        self.setUp()
        self.faults = {"fail_supervisor_switch_ambiguous_host_unreachable": True}
        self.sup_transfers["test-worker-supervisor-1"] = [0]
        self.sup_transfers["test-worker-supervisor-next-1"] = [0]
        with self.assertRaisesRegex(self.refused, "worker_supervisor_switch_ambiguous"):
            self.ns["worker_supervisor_upgrade"](
                target_image=self.sup_img2, new_socket="/slots/worker-supervisor-v2.sock", expected_revision=self.rev_b)
        self.faults.clear()
        self.compose_starts.clear()
        self.events.clear()
        self.ns["worker_supervisor_upgrade"](
            target_image=self.sup_img3, new_socket="/slots/worker-supervisor-v3.sock", expected_revision=self.rev_c)
        # Reconciled v2 as old active supervisor and recreated ONLY worker-supervisor for v3!
        self.assertEqual([svc for svc, _, _ in self.compose_starts], ["worker-supervisor"])
        self.assertEqual(self.ns["read_committed_slot"]()["active_supervisor"], "worker-supervisor")
        self.assertEqual(self.ns["read_committed_slot"]()["active_supervisor_socket"], "/slots/worker-supervisor-v3.sock")

    def test_ingress_upgrade_polls_outgoing_private_socket_and_defers_stop_for_progressing_streams(self):
        # Outgoing ingress has actively progressing stream; receiver on shared socket immediately reports 0!
        self.ingress_instances["test-ingress-1"]["inflight"] = [2]
        self.ingress_instances["test-ingress-1"]["active_connections"] = [1]
        self.ingress_instances["test-ingress-1"]["last_stream_activity_ms"] = [1000, 2000, 3000, 4000]
        self.ns["facts"].clear()
        self.events.clear()
        self.ns["ingress_upgrade"](target_image=self.ing_img2, expected_revision=self.rev_b, drain_timeout=2)

        # Verify drain polled ONLY outgoing's OWN private per-instance control socket!
        handoff_idx = next(i for i, ev in enumerate(self.events) if ev[:2] == ("ingress-handoff", "test-ingress-1"))
        old_polls = [ev for ev in self.events[handoff_idx + 1:] if ev[:2] == ("ingress-status", "test-ingress-1")]
        self.assertGreaterEqual(len(old_polls), 2)
        for ev in old_polls:
            self.assertEqual(ev[2:], ("--socket", "/slots/ingress-instance-ing-1.sock"))

        # Must defer stop/removal rather than truncating live client stream!
        self.assertNotIn(("stop", "test-ingress-1"), self.events)
        self.assertTrue(self.containers["test-ingress-1"]["State"]["Running"])
        self.assertEqual(self.containers["test-ingress-1"]["HostConfig"]["RestartPolicy"]["Name"], "no")
        self.assertTrue(self.containers["test-ingress-next-1"]["State"]["Running"])
        self.assertFalse(self.ns["facts"]["old_stopped"])
        self.assertTrue(self.ns["facts"]["old_draining"])
        self.assertTrue(self.ns["facts"]["old_cleanup_deferred"])
        self.assertTrue(self.ns["facts"]["old_drain"]["stream_progressing"])
        self.assertEqual(self.ns["facts"]["old_drain"]["inflight"], 2)
        self.assertEqual(self.ns["facts"]["old_drain"]["active_connections"], 1)
        self.assertEqual(self.ns["facts"]["old_drain"]["last_stream_activity_ms"], 4000)
        self.assertIn("outgoing_ingress_drain_deferred", self.ns["facts"]["warnings"])
        self.assertEqual(self.ns["read_ingress_handoff"]()["phase"], "draining_deferred")

        # Next upgrade while stream is still active MUST refuse with ingress_slot_busy without killing old ingress!
        self.events.clear()
        self.compose_starts.clear()
        with self.assertRaisesRegex(self.refused, "ingress_slot_busy"):
            self.ns["ingress_upgrade"](target_image=self.ing_img3, expected_revision=self.rev_c)
        self.assertEqual(self.compose_starts, [])
        self.assertNotIn(("stop", "test-ingress-1"), self.events)
        self.assertTrue(self.containers["test-ingress-1"]["State"]["Running"])

        # Once outgoing stream drains to 0, next upgrade stops old ingress, clears journal, and proceeds!
        self.ingress_instances["test-ingress-1"]["inflight"] = [0]
        self.ingress_instances["test-ingress-1"]["active_connections"] = [0]
        self.ingress_inflight = [0]
        self.ns["facts"].clear()
        self.events.clear()
        self.ns["ingress_upgrade"](target_image=self.ing_img3, expected_revision=self.rev_c)
        self.assertIn(("stop", "test-ingress-1"), self.events)
        self.assertEqual(self.ns["facts"]["active_ingress"], "ingress")
        self.assertEqual(self.containers["test-ingress-1"]["Image"], self.ing_img3)
        self.assertIsNone(self.ns["read_ingress_handoff"]())

        # Also verify deferred outgoing container that already exited on its own clears journal cleanly!
        self.setUp()
        self.ingress_instances["test-ingress-1"]["inflight"] = [1]
        self.ingress_instances["test-ingress-1"]["active_connections"] = [1]
        self.ns["ingress_upgrade"](target_image=self.ing_img2, expected_revision=self.rev_b, drain_timeout=1)
        self.assertEqual(self.ns["read_ingress_handoff"]()["phase"], "draining_deferred")
        self.containers["test-ingress-1"]["State"].update(Running=False, Status="exited", ExitCode=0)
        self.ingress_inflight = [0]
        self.ns["ingress_upgrade"](target_image=self.ing_img3, expected_revision=self.rev_c)
        self.assertEqual(self.ns["facts"]["active_ingress"], "ingress")
        self.assertIsNone(self.ns["read_ingress_handoff"]())

    def test_ambiguous_ingress_hold_retains_pending_rollback_until_writer_and_hold_confirmed(self):
        # Case A & B: Ambiguous ingress-hold reply + single-writer verification fails (lost lock OR unreachable host)!
        for label, extra in (
            ("old_lost_lock", {"hold_fault_demote_old": "test-nas-blue-1"}),
            ("old_unreachable", {"hold_fault_timeout_host_status_cid": "test-nas-blue-1"}),
        ):
            with self.subTest(case=label):
                self.setUp()
                self.faults = {"lost_ingress_hold_reply": True, **extra}
                self.ns["facts"].clear()
                self.events.clear()
                with self.assertRaises(subprocess.TimeoutExpired):
                    self.ns["rolling_deploy"]("r2")
                self.assertTrue((self.root / "pending-rollback.json").is_file())
                self.assertIsNotNone(self.ns["pending_rollback"]())
                self.assertIn("test-nas-green-1", self.containers)
                self.assertTrue(self.ingress_held)
                self.assertFalse(any(ev[0] == "ingress-release-hold" for ev in self.events))
                self.assertTrue(self.ns["facts"]["rollback_required"])
                self.assertTrue(self.ns["facts"]["ingress_hold_retained"])
                self.assertFalse(self.ns["facts"]["old_slot_preserved"])

                # Further deploys are blocked until operator runs rolling_rollback!
                with self.assertRaisesRegex(self.refused, "rollback_required"):
                    self.ns["rolling_deploy"]("r2")

                # Operator rollback positively confirms active writer + switches ingress (releasing hold) + clears journal!
                self.faults.clear()
                self.ns["facts"].clear()
                self.ns["rolling_rollback"]()
                self.assertTrue(self.ns["facts"]["rolled_back"])
                self.assertEqual(self.ns["facts"]["active_slot"], "blue")
                self.assertTrue(self.slot_meta["test-nas-blue-1"]["holds_root_lock"])
                self.assertFalse(self.ingress_held)
                self.assertNotIn("test-nas-green-1", self.containers)
                self.assertIsNone(self.ns["pending_rollback"]())

        # Case C: Ambiguous ingress-hold + single-writer proven, BUT ingress-release-hold fails/unconfirmed!
        self.setUp()
        self.faults = {"lost_ingress_hold_reply": True, "fail_ingress_release_hold": True}
        self.ns["facts"].clear()
        self.events.clear()
        with self.assertRaises(subprocess.TimeoutExpired):
            self.ns["rolling_deploy"]("r2")
        self.assertTrue((self.root / "pending-rollback.json").is_file())
        self.assertIsNotNone(self.ns["pending_rollback"]())
        self.assertIn("test-nas-green-1", self.containers)
        self.assertTrue(self.ingress_held)
        self.assertTrue(self.ns["facts"]["rollback_required"])
        self.assertTrue(self.ns["facts"]["ingress_hold_retained"])
        self.assertFalse(self.ns["facts"]["old_slot_preserved"])
        with self.assertRaisesRegex(self.refused, "rollback_required"):
            self.ns["rolling_deploy"]("r2")
        self.faults.clear()
        self.ns["facts"].clear()
        self.ns["rolling_rollback"]()
        self.assertTrue(self.ns["facts"]["rolled_back"])
        self.assertFalse(self.ingress_held)
        self.assertIsNone(self.ns["pending_rollback"]())

        # Case D (positive contrast): Ambiguous ingress-hold, BOTH single-writer AND hold release positively confirmed!
        self.setUp()
        self.faults = {"lost_ingress_hold_reply": True}
        self.ns["facts"].clear()
        self.events.clear()
        with self.assertRaises(subprocess.TimeoutExpired):
            self.ns["rolling_deploy"]("r2")
        self.assertNotIn("test-nas-green-1", self.containers)
        self.assertIsNone(self.ns["pending_rollback"]())
        self.assertFalse(self.ingress_held)
        self.assertTrue(self.ns["facts"]["old_slot_preserved"])
        self.assertFalse(self.ns["facts"]["ingress_hold_retained"])


class LegacyToRollingTransition(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name).resolve()
        self.root = self.base / "stack"
        self.registry = self.base / "registry"
        self.registry.mkdir(mode=0o700)
        self.src_dir = self.base / "candidate"
        self.src_dir.mkdir(mode=0o700)
        self.deploy_src = Path(__file__).with_name("deploy")
        self.compose_src = Path(__file__).with_name("compose.yaml")
        self.rolling_compose_src = Path(__file__).with_name("compose.rolling.yaml")
        self.candidate_deploy_bytes = self.deploy_src.read_bytes()
        self.candidate_rolling_bytes = self.rolling_compose_src.read_bytes()
        self.compose_bytes = self.compose_src.read_bytes()
        (self.src_dir / "deploy").write_bytes(self.candidate_deploy_bytes)
        (self.src_dir / "deploy").chmod(0o700)
        (self.src_dir / "compose.yaml").write_bytes(self.compose_bytes)
        (self.src_dir / "compose.rolling.yaml").write_bytes(self.candidate_rolling_bytes)

        self.root.mkdir(mode=0o700)
        self.volume = self.root / "volume"
        self.scratch = self.root / "remux-scratch"
        for name in ("pg", "volume", "remux-scratch", "config", "plugins", "input", "releases"):
            (self.root / name).mkdir(mode=0o700)
        (self.root / "plugins/versions").mkdir(mode=0o700)
        (self.root / "plugins/plugins.json").write_text('{"plugins":[]}')
        (self.root / "plugins/plugins.json").chmod(0o400)
        (self.root / "config/nas.json").write_text(json.dumps({
            "workspace_id": "vnext-cand",
            "volume": {"id": "91265068-371c-4acd-9c58-0ba298732d35"},
            "plugins_file": "/plugins/plugins.json",
        }))

        self.legacy_img = "sha256:" + "1" * 64
        self.v8_img_a = "sha256:" + "2" * 64
        self.v8_img_b = "sha256:" + "3" * 64
        self.pg_img = "sha256:" + "4" * 64
        self.rev_a = "a" * 40
        self.rev_b = "b" * 40
        self.images = {
            self.v8_img_a: {"Id": self.v8_img_a, "Os": "linux", "Architecture": "amd64",
                            "Config": {"User": "", "Labels": {"io.frain.trove.nas.managed": "true",
                                                              "io.frain.trove.nas.revision": self.rev_a}}},
            self.v8_img_b: {"Id": self.v8_img_b, "Os": "linux", "Architecture": "amd64",
                            "Config": {"User": "", "Labels": {"io.frain.trove.nas.managed": "true",
                                                              "io.frain.trove.nas.revision": self.rev_b}}},
            self.pg_img: {"Id": self.pg_img, "Os": "linux", "Architecture": "amd64",
                          "Config": {"User": "", "Labels": {}}},
        }

        self.session_id = "faa1418e-1111-4111-8111-111111111111"
        self.write_legacy_release("finish17-legacy", self.legacy_img)
        self.write_legacy_release("outage19-legacy", self.legacy_img)
        (self.root / "previous").write_text("finish17-legacy\n")
        (self.root / "current").write_text("outage19-legacy\n")

        (self.root / "compose.yaml").write_bytes(self.compose_bytes)
        (self.root / "compose.yaml").chmod(0o600)
        self.legacy_deploy_bytes = self.candidate_deploy_bytes + b"\n# legacy-dec19\n"
        (self.root / "deploy").write_bytes(self.legacy_deploy_bytes)
        (self.root / "deploy").chmod(0o700)
        self.legacy_deploy_sha = hashlib.sha256(self.legacy_deploy_bytes).hexdigest()
        self.candidate_deploy_sha = hashlib.sha256(self.candidate_deploy_bytes).hexdigest()
        self.candidate_rolling_sha = hashlib.sha256(self.candidate_rolling_bytes).hexdigest()
        self.compose_sha = hashlib.sha256(self.compose_bytes).hexdigest()

        self.uuid = "22222222-2222-4222-8222-222222222222"
        self.created_dirs = {
            ".": [self.uuid, self.root.lstat().st_ino],
            "pg": [self.uuid, (self.root / "pg").lstat().st_ino],
            "volume": [self.uuid, self.volume.lstat().st_ino],
            "scratch": [self.uuid, self.scratch.lstat().st_ino],
            "config": [self.uuid, (self.root / "config").lstat().st_ino],
            "plugins": [self.uuid, (self.root / "plugins").lstat().st_ino],
            "input": [self.uuid, (self.root / "input").lstat().st_ino],
            "releases": [self.uuid, (self.root / "releases").lstat().st_ino],
        }
        self.session = {
            "project": "cand",
            "root": str(self.root),
            "volume_root": str(self.volume),
            "scratch_root": str(self.scratch),
            "session": self.session_id,
            "ephemeral": False,
            "admission_started": True,
            "created_dirs": dict(self.created_dirs),
            "imported_images": {},
            "compose_sha256": self.compose_sha,
            "drained_stop": {"session": self.session_id, "release": "outage19-legacy", "containers": []},
        }
        (self.root / "session-manifest.json").write_text(json.dumps(self.session))
        (self.root / "session-manifest.json").chmod(0o600)

        self.marker = self.registry / "trove-nas-project.cand.json"
        self.reg = {
            "root": str(self.root),
            "volume_root": str(self.volume),
            "scratch_root": str(self.scratch),
            "root_identity": self.created_dirs["."],
            "volume_identity": self.created_dirs["volume"],
            "scratch_identity": self.created_dirs["scratch"],
            "deploy_sha256": self.legacy_deploy_sha,
        }
        self.marker.write_text(json.dumps(self.reg))
        self.marker.chmod(0o600)

        self.managed_labels = {
            "io.frain.trove.nas.managed": "true",
            "io.frain.trove.nas.project": "cand",
            "io.frain.trove.nas.session": self.session_id,
            "io.frain.trove.nas.ephemeral": "false",
            "com.docker.compose.project": "cand",
        }
        self.clock = 0.0
        self.epoch = 0
        self.lock_holder = None
        self.db_holder = None
        self.ingress_slot = None
        self.ingress_held = False
        self.next_inst = 1
        self.events = []
        self.faults = {}
        self.slot_meta = {}
        self.containers = {
            "cand-pg-1": self._mk_container("cand-pg-1", "pg", self.pg_img, running=True),
            "cand-nas-1": self._mk_container("cand-nas-1", "nas", self.legacy_img, running=False),
        }
        self.networks = [{
            "Id": "cand_default", "Name": "cand_default", "Labels": dict(self.managed_labels),
            "Containers": {"cand-pg-1": {}, "cand-nas-1": {}},
        }]

        self.ns = deploy_namespace()
        self.ns.update(
            SCRIPT=self.src_dir / "deploy",
            root=self.root,
            volume_root=self.volume,
            scratch_root=self.scratch,
            project="cand",
            registry=self.registry,
            marker=self.marker,
            session=self.session,
            object_identity=lambda p: [self.uuid, p.lstat().st_ino],
            read_mounts=lambda: [],
            guard_tree=lambda p: None,
            available_bytes=lambda p: self.ns["SCRATCH_MIN_FREE_BYTES"],
            resolve_db_volume_shared_path=lambda *a: None,
            docker=self.fake_docker,
            resources=lambda deadline=None: (list(self.containers.values()), list(self.networks)),
            time=SimpleNamespace(monotonic=lambda: self.clock, sleep=self._advance),
            facts={},
        )
        self.refused = self.ns["Refused"]

    def _advance(self, seconds):
        self.clock += max(0.0, seconds)

    def _mk_container(self, cid, service, image, *, running=True, restart="unless-stopped"):
        mounts = []
        if service in ("nas", "nas-blue", "nas-green"):
            mounts.append({"Type": "bind", "Source": str(self.root / "plugins"), "Destination": "/plugins", "RW": False})
        return {
            "Id": cid, "Name": "/" + cid, "Image": image,
            "Config": {"Labels": {**self.managed_labels, "com.docker.compose.service": service}},
            "HostConfig": {"RestartPolicy": {"Name": restart}},
            "State": {"Running": running, "Status": "running" if running else "exited",
                      "StartedAt": f"t-{self.clock}-{cid}", "ExitCode": 0},
            "Mounts": mounts,
        }

    def write_legacy_release(self, name, nas_image):
        (self.root / "releases" / name).mkdir(mode=0o700, exist_ok=True)
        lines = [
            "COMPOSE_PROJECT_NAME=cand", f"NAS_IMAGE={nas_image}", f"PG_IMAGE={self.pg_img}",
            f"PG_ROOT={self.root}/pg", f"VOLUME_ROOT={self.volume}", f"SCRATCH_ROOT={self.scratch}",
            f"CONFIG_ROOT={self.root}/config", f"PLUGIN_ROOT={self.root}/plugins", f"INPUT_ROOT={self.root}/input",
            "LAN_IP=127.0.0.1", "LAN_PORT=8787", "TROVE_EPHEMERAL=false",
            f"TROVE_SESSION_ID={self.session_id}", "VERIFY_PLUGINS_MANIFEST=true",
        ]
        ep = self.root / "releases" / f"{name}.env"
        ep.write_text("\n".join(lines) + "\n")
        ep.chmod(0o400)

    def write_rolling_release(self, name, nas_image, base=None):
        (self.root / "releases" / name).mkdir(mode=0o700, exist_ok=True)
        lines = [
            "COMPOSE_PROJECT_NAME=cand", f"NAS_IMAGE={nas_image}", f"PG_IMAGE={self.pg_img}",
            f"INGRESS_IMAGE={nas_image}", f"WORKER_SUPERVISOR_IMAGE={nas_image}",
            f"PG_ROOT={self.root}/pg", f"VOLUME_ROOT={self.volume}", f"SCRATCH_ROOT={self.scratch}",
            f"CONFIG_ROOT={self.root}/config", f"PLUGIN_ROOT={self.root}/plugins", f"INPUT_ROOT={self.root}/input",
            f"SLOTS_ROOT={self.root}/slots", f"CLIENT_SOCKETS_ROOT={self.root}/client-sockets",
            f"ANALYZER_SOCKETS_ROOT={self.root}/analyzer-sockets",
            "LAN_IP=127.0.0.1", "LAN_PORT=8787", "TROVE_EPHEMERAL=false",
            f"TROVE_SESSION_ID={self.session_id}", "VERIFY_PLUGINS_MANIFEST=true",
        ]
        if base:
            lines.append(f"BASE_RELEASE={base}")
        ep = self.root / "releases" / f"{name}.env"
        ep.write_text("\n".join(lines) + "\n")
        ep.chmod(0o400)

    def _enable_args(self, **overrides):
        base = dict(
            project="cand", session=None, analyzer_image=None, release=None, plugins_only=False,
            apply=False, dry_run=False, from_deploy_sha256=None,
            to_deploy_sha256=self.candidate_deploy_sha,
            to_rolling_compose_sha256=self.candidate_rolling_sha,
            drain_timeout=30, keep=2, rolling=False,
        )
        base.update(overrides)
        return SimpleNamespace(**base)

    def fake_docker(self, *args, stdin=None, timeout=None):
        if args[:2] == ("image", "ls"):
            return ("\n".join(self.images) + "\n").encode()
        if args[:2] == ("image", "inspect"):
            img = args[-1]
            if img not in self.images:
                raise subprocess.CalledProcessError(1, args)
            if "--format" in args:
                return (img + "\n").encode()
            return json.dumps([self.images[img]]).encode()
        if args[:2] == ("container", "inspect"):
            return json.dumps([self.containers[cid] for cid in args[2:]]).encode()
        if args[0] == "update":
            policy = args[1].removeprefix("--restart=")
            cid = args[2]
            if self.faults.get("fail_update_cid") == cid:
                self.events.append(("update-failed", cid, policy))
                raise subprocess.CalledProcessError(1, args)
            self.containers[cid]["HostConfig"]["RestartPolicy"]["Name"] = policy
            self.events.append(("update", cid, policy))
            return cid.encode()
        if args[0] == "stop":
            cid = args[-1]
            self.containers[cid]["State"].update(Running=False, Status="exited", ExitCode=0)
            if cid in self.slot_meta:
                self.slot_meta[cid]["holds_root_lock"] = False
                if self.lock_holder == self.slot_meta[cid]["instance_id"]:
                    self.lock_holder = None
            self.events.append(("stop", cid))
            return cid.encode()
        if args[0] == "rm":
            cid = args[-1]
            if self.faults.get("fail_rm_cid") == cid:
                self.events.append(("rm-failed", cid))
                raise subprocess.CalledProcessError(1, args)
            self.containers.pop(cid, None)
            self.slot_meta.pop(cid, None)
            self.networks[0]["Containers"].pop(cid, None)
            self.events.append(("rm", cid))
            return cid.encode()
        if args[0] == "compose":
            env_path = Path(args[args.index("--env-file") + 1])
            vals = dict(line.split("=", 1) for line in env_path.read_text().splitlines())
            compose_path = Path(args[args.index("-f") + 1])
            if args[-2:] == ("config", "--images"):
                return f"{vals['PG_IMAGE']}\n{vals['NAS_IMAGE']}\n".encode()
            assert compose_path.name == "compose.rolling.yaml"
            if "stop" in args:
                self.events.append(("compose-stop", env_path.stem))
                for cid, c in self.containers.items():
                    c["State"].update(Running=False, Status="exited", ExitCode=0)
                    if cid in self.slot_meta:
                        self.slot_meta[cid]["holds_root_lock"] = False
                self.lock_holder = None
                return b"stopped"
            override = json.loads(stdin.decode()) if stdin else {}
            profiles = [args[i + 1] for i, tok in enumerate(args) if tok == "--profile"]
            if "--no-deps" in args:
                svcs = [args[-1]]
            else:
                slot = profiles[0] if profiles else "blue"
                svcs = ["pg", "ingress-net", "worker-net", "worker-supervisor", "ingress", f"nas-{slot}"]
            for svc in svcs:
                svc_cfg = (override.get("services") or {}).get(svc, {})
                img = svc_cfg.get("image") or (vals["PG_IMAGE"] if svc == "pg" else vals["NAS_IMAGE"])
                restart = svc_cfg.get("restart", "unless-stopped")
                cid = f"cand-{svc}-1"
                self.containers[cid] = self._mk_container(cid, svc, img, running=True, restart=restart)
                self.networks[0]["Containers"][cid] = {}
                if svc in ("nas-blue", "nas-green"):
                    slot = svc.removeprefix("nas-")
                    standby = "--standby" in (svc_cfg.get("command") or [])
                    self.next_inst += 1
                    inst_id = f"inst-{slot}-{self.next_inst}"
                    if not standby:
                        self.epoch += 1
                        self.lock_holder = inst_id
                        self.db_holder = inst_id
                        self.ingress_slot = slot
                    self.slot_meta[cid] = {
                        "slot": slot, "role": "standby" if standby else "active",
                        "standby_ready": True, "holds_root_lock": not standby,
                        "writer_epoch": self.epoch, "instance_id": inst_id,
                        "build_digest": img[-12:], "pid": 1,
                        "inflight_requests": 0, "active_connections": 0,
                        "active_supervisor_socket": "/slots/worker-supervisor.sock",
                    }
                self.events.append(("compose-up", svc))
            return b"ok"
        if args[0] == "exec":
            cid = args[1]
            if args[2] == "/usr/local/bin/trove-healthcheck":
                if self.faults.get("fail_healthcheck_once"):
                    self.faults["fail_healthcheck_once"] = False
                    raise subprocess.CalledProcessError(1, args)
                return b""
            if args[2] == "trove":
                return json.dumps({"plugins": []}).encode()
            cmd, rest = args[6], args[7:]
            self.events.append((cmd, cid, *rest))
            if cmd == "plugin-status":
                return json.dumps({"versions": [], "retired": ""}).encode()
            if cmd == "transfer-status":
                return json.dumps({"active_transfers": 0, "healthy": True}).encode()
            if cmd == "worker-supervisor-drain":
                return json.dumps({"active_transfers": 0, "draining": True}).encode()
            if cmd == "worker-supervisor-resume":
                return json.dumps({"active_transfers": 0, "draining": False}).encode()
            if cmd == "drain-begin":
                return json.dumps({"token": "tok-cand", "active": 0, "queued": 0, "routes": 0,
                                   "ready": True, "remaining_ms": int(rest[0])}).encode()
            if cmd == "drain-status":
                self.assertEqual(tuple(rest), ("--renew", "tok-cand"))
                return json.dumps({"token": "tok-cand", "renewed": True, "active": 0, "queued": 0,
                                   "routes": 0, "ready": True, "remaining_ms": 30000}).encode()
            if cmd == "drain-resume":
                return json.dumps({"token": rest[0], "resumed": True}).encode()
            if cmd == "host-epoch":
                return json.dumps({"writer_epoch": self.epoch, "writer_holder_id": self.db_holder}).encode()
            if cmd == "host-status":
                return json.dumps(dict(self.slot_meta[cid])).encode()
            if cmd == "host-handoff-prepare":
                meta = self.slot_meta[cid]
                meta["role"] = "demoted"
                meta["holds_root_lock"] = False
                self.lock_holder = None
                return json.dumps(meta).encode()
            if cmd == "host-promote":
                exp = int(rest[rest.index("--expected-prev-epoch") + 1])
                self.assertEqual(exp, self.epoch)
                self.assertIsNone(self.lock_holder)
                meta = self.slot_meta[cid]
                self.epoch += 1
                meta["role"] = "active"
                meta["holds_root_lock"] = True
                meta["writer_epoch"] = self.epoch
                self.lock_holder = meta["instance_id"]
                self.db_holder = meta["instance_id"]
                return json.dumps(meta).encode()
            if cmd == "ingress-hold":
                self.ingress_held = True
                return json.dumps({"held": True, "max_ms": int(rest[1])}).encode()
            if cmd == "ingress-switch":
                self.ingress_slot = rest[0]
                self.ingress_held = False
                return json.dumps({"active_slot": self.ingress_slot, "switched": True}).encode()
        raise AssertionError(f"unexpected docker call: {args}")

    def test_enable_rolling_dry_run_apply_idempotent_and_validation(self):
        # Dry-run rejects wrong checksums or tampered files before touching anything.
        with self.assertRaisesRegex(self.refused, "wrong_installed_deploy"):
            self.ns["locked"]("enable-rolling", self._enable_args(from_deploy_sha256="0" * 64))
        with self.assertRaisesRegex(self.refused, "candidate_deploy_changed"):
            self.ns["locked"]("enable-rolling", self._enable_args(to_deploy_sha256="0" * 64))
        with self.assertRaisesRegex(self.refused, "candidate_rolling_compose_changed"):
            self.ns["locked"]("enable-rolling", self._enable_args(to_rolling_compose_sha256="0" * 64))

        # Pending image is reported without mutating session-manifest.json on --dry-run!
        pending_img = "sha256:" + "9" * 64
        self.session["pending_image"] = pending_img
        (self.root / "session-manifest.json").write_text(json.dumps(self.session))
        before_session = (self.root / "session-manifest.json").read_bytes()
        before_reg = self.marker.read_bytes()

        self.ns["facts"].clear()
        self.ns["locked"]("enable-rolling", self._enable_args(
            dry_run=True, from_deploy_sha256=self.legacy_deploy_sha))
        self.assertTrue(self.ns["facts"]["dry_run"])
        self.assertFalse(self.ns["facts"]["rolling_enabled"])
        self.assertEqual(self.ns["facts"]["created_dirs"], ["slots", "client-sockets", "analyzer-sockets"])
        self.assertEqual(self.ns["facts"]["legacy_pre_rolling_release"], "outage19-legacy")
        self.assertEqual(self.ns["facts"]["pending_image_recovery"], pending_img)
        self.assertEqual((self.root / "session-manifest.json").read_bytes(), before_session)
        self.assertEqual(self.marker.read_bytes(), before_reg)
        self.assertFalse((self.root / "compose.rolling.yaml").exists())
        for name in ("slots", "client-sockets", "analyzer-sockets"):
            self.assertFalse((self.root / name).exists())

        # --apply installs compose.rolling.yaml, updates deploy & marker, creates ROLLING_BINDS, preserves legacy files!
        self.ns["facts"].clear()
        self.ns["locked"]("enable-rolling", self._enable_args(
            apply=True, from_deploy_sha256=self.legacy_deploy_sha))
        self.assertFalse(self.ns["facts"]["dry_run"])
        self.assertTrue(self.ns["facts"]["rolling_enabled"])
        self.assertEqual(self.ns["facts"]["rolling_compose_sha256"], self.candidate_rolling_sha)
        self.assertEqual(self.ns["facts"]["installed_deploy"], self.candidate_deploy_sha)
        self.assertEqual(self.ns["facts"]["created_dirs"], ["slots", "client-sockets", "analyzer-sockets"])
        self.assertEqual(self.ns["facts"]["legacy_pre_rolling_release"], "outage19-legacy")

        self.assertEqual((self.root / "compose.rolling.yaml").read_bytes(), self.candidate_rolling_bytes)
        self.assertEqual((self.root / "compose.rolling.yaml").lstat().st_mode & 0o777, 0o600)
        self.assertEqual((self.root / "deploy").read_bytes(), self.candidate_deploy_bytes)
        self.assertEqual((self.root / "deploy").lstat().st_mode & 0o777, 0o700)
        # Old compose.yaml and legacy release .env files are preserved intact!
        self.assertEqual((self.root / "compose.yaml").read_bytes(), self.compose_bytes)
        self.assertTrue((self.root / "releases/outage19-legacy.env").is_file())
        self.assertTrue((self.root / "releases/finish17-legacy.env").is_file())

        saved_session = json.loads((self.root / "session-manifest.json").read_text())
        self.assertTrue(saved_session["rolling"])
        self.assertEqual(saved_session["rolling_compose_sha256"], self.candidate_rolling_sha)
        self.assertEqual(saved_session["legacy_pre_rolling_release"], "outage19-legacy")
        self.assertNotIn("pending_image", saved_session)
        for name in ("slots", "client-sockets", "analyzer-sockets"):
            d = self.root / name
            self.assertTrue(d.is_dir())
            self.assertEqual(d.lstat().st_mode & 0o777, 0o700)
            self.assertEqual(saved_session["created_dirs"][name], [self.uuid, d.lstat().st_ino])

        saved_reg = json.loads(self.marker.read_text())
        self.assertEqual(saved_reg["deploy_sha256"], self.candidate_deploy_sha)
        self.assertTrue(saved_reg["rolling"])
        self.assertNotIn("pending_rolling_enable", saved_reg)

        # Idempotent re-run of enable-rolling --apply succeeds cleanly with zero dir creations.
        self.ns["facts"].clear()
        self.ns["locked"]("enable-rolling", self._enable_args(apply=True))
        self.assertTrue(self.ns["facts"]["rolling_enabled"])
        self.assertTrue(self.ns["facts"]["already_enabled"])
        self.assertEqual(self.ns["facts"]["created_dirs"], [])
        self.assertEqual(self.ns["facts"]["legacy_pre_rolling_release"], "outage19-legacy")

        # Replacing one of ROLLING_BINDS with a different inode fails object_identity verification!
        (self.root / "slots").rmdir()
        (self.root / "slots").mkdir(mode=0o700)
        with self.assertRaisesRegex(self.refused, "directory_identity_mismatch"):
            self.ns["locked"]("enable-rolling", self._enable_args(apply=True))

    def test_enable_rolling_refuses_running_containers_and_recovers_after_crashes(self):
        # Running legacy nas MUST be refused on both dry-run and apply!
        self.containers["cand-nas-1"]["State"].update(Running=True, Status="running")
        for apply in (False, True):
            with self.subTest(apply=apply), self.assertRaisesRegex(self.refused, "containers_still_running"):
                self.ns["locked"]("enable-rolling", self._enable_args(apply=apply))
        self.containers["cand-nas-1"]["State"].update(Running=False, Status="exited")

        # Running rolling services (nas-blue / ingress / worker-supervisor) are ALSO refused!
        for svc in ("nas-blue", "nas-green", "ingress", "worker-supervisor"):
            cid = f"cand-{svc}-1"
            self.containers[cid] = self._mk_container(cid, svc, self.v8_img_a, running=True)
            self.networks[0]["Containers"][cid] = {}
            with self.subTest(svc=svc), self.assertRaisesRegex(self.refused, "containers_still_running"):
                self.ns["locked"]("enable-rolling", self._enable_args(apply=True))
            self.containers.pop(cid)
            self.networks[0]["Containers"].pop(cid, None)

        # Both stopped pg and running pg are allowed during cold maintenance window.
        self.containers["cand-pg-1"]["State"].update(Running=False, Status="exited")
        self.ns["facts"].clear()
        self.ns["locked"]("enable-rolling", self._enable_args(dry_run=True))
        self.assertEqual(self.ns["facts"]["created_dirs"], ["slots", "client-sockets", "analyzer-sockets"])

        # Crash Cut Point 1: interrupted after pending_rolling_enable + slots (recorded) + client-sockets (unrecorded).
        (self.root / "slots").mkdir(mode=0o700)
        (self.root / "client-sockets").mkdir(mode=0o700)
        reg_cut1 = dict(self.reg, pending_rolling_enable={
            "to_deploy_sha256": self.candidate_deploy_sha,
            "to_rolling_compose_sha256": self.candidate_rolling_sha,
            "from_deploy_sha256": self.legacy_deploy_sha,
            "dir_identities": {"slots": [self.uuid, (self.root / "slots").lstat().st_ino]},
        })
        self.marker.write_text(json.dumps(reg_cut1))
        # Normal actions refuse until enable-rolling finishes; mismatched candidate refuses with conflict.
        with self.assertRaisesRegex(self.refused, "rolling_enable_incomplete"):
            self.ns["locked"]("state", self._enable_args())
        self.marker.write_text(json.dumps(dict(self.reg, pending_rolling_enable=dict(
            reg_cut1["pending_rolling_enable"], to_deploy_sha256="0" * 64))))
        with self.assertRaisesRegex(self.refused, "rolling_enable_conflict"):
            self.ns["locked"]("enable-rolling", self._enable_args(apply=True))
        self.marker.write_text(json.dumps(reg_cut1))
        # Dry-run on Cut Point 1 reports resuming_enable=True without mutating session!
        self.ns["facts"].clear()
        self.ns["locked"]("enable-rolling", self._enable_args(dry_run=True, from_deploy_sha256=self.legacy_deploy_sha))
        self.assertTrue(self.ns["facts"]["resuming_enable"])
        self.assertEqual(self.ns["facts"]["created_dirs"], ["analyzer-sockets"])
        self.assertFalse((self.root / "analyzer-sockets").exists())
        # Resume Cut Point 1 with --apply completes cleanly!
        self.ns["facts"].clear()
        self.ns["locked"]("enable-rolling", self._enable_args(apply=True, from_deploy_sha256=self.legacy_deploy_sha))
        self.assertTrue(self.ns["facts"]["resuming_enable"])
        self.assertTrue(self.ns["facts"]["rolling_enabled"])
        self.assertTrue((self.root / "analyzer-sockets").is_dir())
        self.assertNotIn("pending_rolling_enable", json.loads(self.marker.read_text()))

        # Crash Cut Point 2: interrupted AFTER writing compose.rolling.yaml, deploy & session, BEFORE updating marker!
        reg_cut2 = dict(self.reg, pending_rolling_enable={
            "to_deploy_sha256": self.candidate_deploy_sha,
            "to_rolling_compose_sha256": self.candidate_rolling_sha,
            "from_deploy_sha256": self.legacy_deploy_sha,
            "dir_identities": {
                name: [self.uuid, (self.root / name).lstat().st_ino]
                for name in ("slots", "client-sockets", "analyzer-sockets")
            },
        })
        self.marker.write_text(json.dumps(reg_cut2))
        self.ns["facts"].clear()
        self.ns["locked"]("enable-rolling", self._enable_args(apply=True, from_deploy_sha256=self.legacy_deploy_sha))
        self.assertTrue(self.ns["facts"]["rolling_enabled"])
        self.assertEqual(json.loads(self.marker.read_text())["deploy_sha256"], self.candidate_deploy_sha)
        self.assertNotIn("pending_rolling_enable", json.loads(self.marker.read_text()))

    def test_cold_first_slot_boot_rollback_boundary_and_subsequent_rolling_lifecycle(self):
        # Note: self.legacy_img is intentionally NOT in self.images, proving cold first boot never calls
        # prepare_release() on the legacy single-container 'current' release!
        self.assertNotIn(self.legacy_img, self.images)
        self.ns["locked"]("enable-rolling", self._enable_args(apply=True, from_deploy_sha256=self.legacy_deploy_sha))

        # state reports rolling=True and active_slot=None prior to cold first boot.
        self.ns["facts"].clear()
        self.ns["locked"]("state", self._enable_args())
        self.assertTrue(self.ns["facts"]["rolling"])
        self.assertIsNone(self.ns["facts"]["active_slot"])
        self.assertEqual(self.ns["facts"]["current"], "outage19-legacy")

        # Stage v8 rolling release r_v8_1 (base = outage19-legacy).
        self.write_rolling_release("r_v8_1", self.v8_img_a, base="outage19-legacy")

        # Cold first-slot boot MUST refuse if legacy nas (or any host/ingress/supervisor) is still running!
        self.containers["cand-nas-1"]["State"].update(Running=True, Status="running")
        with self.assertRaisesRegex(self.refused, "containers_still_running"):
            self.ns["rolling_deploy"]("r_v8_1")
        self.containers["cand-nas-1"]["State"].update(Running=False, Status="exited")

        # Execute cold first-slot boot after enable-rolling!
        self.ns["facts"].clear()
        self.events.clear()
        self.ns["rolling_deploy"]("r_v8_1")
        self.assertTrue(self.ns["facts"]["cold_transition"])
        self.assertEqual(self.ns["facts"]["legacy_previous_release"], "outage19-legacy")
        self.assertEqual(self.ns["facts"]["active_slot"], "blue")
        self.assertEqual(self.ns["facts"]["release"], "r_v8_1")
        self.assertEqual(self.ns["facts"]["removed_legacy_nas"], "cand-nas-1")
        self.assertNotIn("cand-nas-1", self.containers)
        self.assertEqual(self.ns["pointer"]("current"), "r_v8_1")
        self.assertEqual(self.ns["active_slot_pointer"](), "blue")
        self.assertEqual(self.ns["read_committed_slot"]()["active_slot"], "blue")
        self.assertTrue(self.containers["cand-nas-blue-1"]["State"]["Running"])
        self.assertTrue(self.containers["cand-ingress-1"]["State"]["Running"])
        self.assertTrue(self.containers["cand-worker-supervisor-1"]["State"]["Running"])
        self.assertNotIn("drained_stop", json.loads((self.root / "session-manifest.json").read_text()))

        # CRITICAL ROLLBACK BOUNDARY: legacy 'previous' was cleared and rolling-rollback to v7 is refused!
        self.assertIsNone(self.ns["pointer"]("previous"))
        self.assertFalse((self.root / "previous").exists())
        with self.assertRaisesRegex(self.refused, "missing_previous_release"):
            self.ns["rolling_rollback"]()

        # Even if 'previous' is manually pointed back to a legacy single-container .env (no SLOTS_ROOT),
        # rolling_rollback strictly refuses with legacy_release_rollback_refused!
        (self.root / "previous").write_text("outage19-legacy\n")
        with self.assertRaisesRegex(self.refused, "legacy_release_rollback_refused"):
            self.ns["rolling_rollback"]()
        (self.root / "previous").unlink()

        # Subsequent live rolling deploy (blue -> green) and rolling rollback (green -> blue) work seamlessly!
        self.write_rolling_release("r_v8_2", self.v8_img_b, base="r_v8_1")
        self.ns["facts"].clear()
        self.ns["rolling_deploy"]("r_v8_2")
        self.assertEqual(self.ns["facts"]["active_slot"], "green")
        self.assertEqual(self.ns["facts"]["writer_epoch"], 2)
        self.assertEqual(self.ns["pointer"]("current"), "r_v8_2")
        self.assertEqual(self.ns["pointer"]("previous"), "r_v8_1")
        self.assertEqual(self.ns["active_slot_pointer"](), "green")
        self.assertEqual(self.ns["read_committed_slot"]()["active_slot"], "green")

        self.ns["facts"].clear()
        self.ns["rolling_rollback"]()
        self.assertEqual(self.ns["facts"]["active_slot"], "blue")
        self.assertEqual(self.ns["facts"]["writer_epoch"], 3)
        self.assertEqual(self.ns["pointer"]("current"), "r_v8_1")
        self.assertEqual(self.ns["active_slot_pointer"](), "blue")
        self.assertEqual(self.ns["read_committed_slot"]()["active_slot"], "blue")

    def test_enable_rolling_resume_mkdir_failure_never_strands_fences_early_and_fsyncs(self):
        # P1 #1 & #2: Fresh run failing on 2nd mkdir fences root/deploy BEFORE 1st mkdir,
        # fsyncs each created dir & root BEFORE journaling, and rolls back journal before deleting dir!
        real_mkdir = self.ns["mkdir_private"]
        real_fsync = os.fsync
        fsync_inodes = []
        observed_deploy_at_first_mkdir = []

        def tracked_fsync(fd):
            fsync_inodes.append(os.fstat(fd).st_ino)
            return real_fsync(fd)

        def fail_second_mkdir(path):
            if path.name == "slots":
                observed_deploy_at_first_mkdir.append((self.root / "deploy").read_bytes())
                return real_mkdir(path)
            if path.name == "client-sockets":
                raise OSError("injected_mkdir_failure")
            return real_mkdir(path)

        with patch.object(os, "fsync", side_effect=tracked_fsync), \
             patch.dict(self.ns, mkdir_private=fail_second_mkdir):
            with self.assertRaisesRegex(OSError, "injected_mkdir_failure"):
                self.ns["locked"]("enable-rolling", self._enable_args(
                    apply=True, from_deploy_sha256=self.legacy_deploy_sha))
        # P1 #2: root/deploy was ALREADY fenced with candidate_deploy_bytes before 1st mkdir ran!
        self.assertEqual(observed_deploy_at_first_mkdir, [self.candidate_deploy_bytes])
        # Fresh rollback cleanly removed slots, restored legacy deploy, and cleared pending_rolling_enable.
        self.assertFalse((self.root / "slots").exists())
        self.assertEqual((self.root / "deploy").read_bytes(), self.legacy_deploy_bytes)
        self.assertNotIn("pending_rolling_enable", json.loads(self.marker.read_text()))

        # P1 #1: Resumed run where slots is ALREADY journaled, client-sockets is created & journaled,
        # and analyzer-sockets mkdir fails -> MUST NOT delete slots or client-sockets and MUST NOT strand!
        (self.root / "slots").mkdir(mode=0o700)
        slots_ino = (self.root / "slots").lstat().st_ino
        reg_resume = dict(self.reg, pending_rolling_enable={
            "to_deploy_sha256": self.candidate_deploy_sha,
            "to_rolling_compose_sha256": self.candidate_rolling_sha,
            "from_deploy_sha256": self.legacy_deploy_sha,
            "dir_identities": {"slots": [self.uuid, slots_ino]},
        })
        self.marker.write_text(json.dumps(reg_resume))
        fsync_inodes.clear()

        def fail_third_mkdir(path):
            if path.name == "analyzer-sockets":
                raise OSError("injected_resume_mkdir_failure")
            return real_mkdir(path)

        with patch.object(os, "fsync", side_effect=tracked_fsync), \
             patch.dict(self.ns, mkdir_private=fail_third_mkdir):
            with self.assertRaisesRegex(OSError, "injected_resume_mkdir_failure"):
                self.ns["locked"]("enable-rolling", self._enable_args(
                    apply=True, from_deploy_sha256=self.legacy_deploy_sha))
        # Both journaled dirs MUST remain intact and match marker dir_identities; root/deploy stays fenced!
        self.assertTrue((self.root / "slots").is_dir())
        self.assertTrue((self.root / "client-sockets").is_dir())
        cs_ino = (self.root / "client-sockets").lstat().st_ino
        self.assertIn(cs_ino, fsync_inodes)
        self.assertIn(self.root.lstat().st_ino, fsync_inodes)
        mid_reg = json.loads(self.marker.read_text())
        self.assertEqual(mid_reg["pending_rolling_enable"]["dir_identities"]["slots"], [self.uuid, slots_ino])
        self.assertEqual(mid_reg["pending_rolling_enable"]["dir_identities"]["client-sockets"], [self.uuid, cs_ino])
        self.assertEqual((self.root / "deploy").read_bytes(), self.candidate_deploy_bytes)
        # Normal actions are fenced while pending_rolling_enable is active.
        with self.assertRaisesRegex(self.refused, "rolling_enable_incomplete"):
            self.ns["locked"]("state", self._enable_args())
        # Retry completes cleanly with zero stranding!
        self.ns["facts"].clear()
        self.ns["locked"]("enable-rolling", self._enable_args(
            apply=True, from_deploy_sha256=self.legacy_deploy_sha))
        self.assertTrue(self.ns["facts"]["rolling_enabled"])
        self.assertTrue(self.ns["facts"]["resuming_enable"])
        self.assertEqual(self.ns["facts"]["created_dirs"], ["analyzer-sockets"])
        self.assertNotIn("pending_rolling_enable", json.loads(self.marker.read_text()))

    def test_from_deploy_sha256_strict_binding_and_completed_retry_receipt(self):
        # P1 #3: NEVER accept --from-deploy-sha256 == candidate_deploy when installed & registered is legacy!
        for apply in (False, True):
            with self.subTest(apply=apply), self.assertRaisesRegex(self.refused, "wrong_installed_deploy"):
                self.ns["locked"]("enable-rolling", self._enable_args(
                    apply=apply, from_deploy_sha256=self.candidate_deploy_sha))
        # Also reject unrelated digest.
        with self.assertRaisesRegex(self.refused, "wrong_installed_deploy"):
            self.ns["locked"]("enable-rolling", self._enable_args(
                apply=True, from_deploy_sha256="f" * 64))

        # Apply with the genuine legacy source digest succeeds and writes transition receipt.
        self.ns["locked"]("enable-rolling", self._enable_args(
            apply=True, from_deploy_sha256=self.legacy_deploy_sha))
        saved_reg = json.loads(self.marker.read_text())
        self.assertEqual(saved_reg["rolling_enable_receipt"], {
            "from_deploy_sha256": self.legacy_deploy_sha,
            "to_deploy_sha256": self.candidate_deploy_sha,
            "to_rolling_compose_sha256": self.candidate_rolling_sha,
        })
        saved_session = json.loads((self.root / "session-manifest.json").read_text())
        self.assertEqual(saved_session["legacy_from_deploy_sha256"], self.legacy_deploy_sha)

        # Unacknowledged completed transition retry with ORIGINAL --from-deploy-sha256 succeeds idempotently!
        self.ns["facts"].clear()
        self.ns["locked"]("enable-rolling", self._enable_args(
            apply=True, from_deploy_sha256=self.legacy_deploy_sha))
        self.assertTrue(self.ns["facts"]["rolling_enabled"])
        self.assertTrue(self.ns["facts"]["already_enabled"])
        self.assertEqual(self.ns["facts"]["created_dirs"], [])
        # Retry with candidate_deploy_sha also succeeds; unrelated digest is still rejected!
        self.ns["locked"]("enable-rolling", self._enable_args(
            apply=True, from_deploy_sha256=self.candidate_deploy_sha))
        with self.assertRaisesRegex(self.refused, "wrong_installed_deploy"):
            self.ns["locked"]("enable-rolling", self._enable_args(
                apply=True, from_deploy_sha256="f" * 64))

    def test_stray_compose_rolling_yaml_rejected_on_registered_legacy_root(self):
        # P1 #4: Planting a stray compose.rolling.yaml on a registered legacy root MUST NOT enable rolling!
        (self.root / "compose.rolling.yaml").write_bytes(self.candidate_rolling_bytes)
        (self.root / "compose.rolling.yaml").chmod(0o600)
        self.assertFalse(self.ns["is_rolling_stack"]())
        self.ns["facts"].clear()
        self.ns["locked"]("state", self._enable_args())
        self.assertNotIn("rolling", self.ns["facts"])
        self.write_rolling_release("r_stray", self.v8_img_a, base="outage19-legacy")
        with self.assertRaisesRegex(self.refused, "rolling_compose_required"):
            self.ns["rolling_deploy"]("r_stray")
        with self.assertRaisesRegex(self.refused, "rolling_compose_required"):
            self.ns["compose_rolling"]("r_stray", "ps")

        # Unmanaged (session=None) stack still detects compose.rolling.yaml via file presence.
        saved_session = self.ns["session"]
        try:
            self.ns["session"] = None
            self.assertTrue(self.ns["is_rolling_stack"]())
        finally:
            self.ns["session"] = saved_session

        # Registered rolling stack fails closed if registry rolling flag or compose hash is tampered!
        (self.root / "compose.rolling.yaml").unlink()
        self.ns["locked"]("enable-rolling", self._enable_args(
            apply=True, from_deploy_sha256=self.legacy_deploy_sha))
        self.assertTrue(self.ns["is_rolling_stack"]())
        reg_doc = json.loads(self.marker.read_text())
        reg_doc.pop("rolling")
        self.marker.write_text(json.dumps(reg_doc))
        with self.assertRaisesRegex(self.refused, "rolling_state_mismatch"):
            self.ns["is_rolling_stack"]()
        reg_doc["rolling"] = True
        self.marker.write_text(json.dumps(reg_doc))
        (self.root / "compose.rolling.yaml").write_bytes(self.candidate_rolling_bytes + b"\n# tampered\n")
        with self.assertRaisesRegex(self.refused, "compose_file_changed"):
            self.ns["is_rolling_stack"]()

    def test_failed_cold_boot_recovers_via_same_candidate_retry_and_controlled_stop(self):
        # P1 #5: Failed cold first-slot boot after compose up persists pending-cold-start.json and
        # recovers cleanly via EITHER (a) same-candidate retry OR (b) controlled stop!
        self.ns["locked"]("enable-rolling", self._enable_args(
            apply=True, from_deploy_sha256=self.legacy_deploy_sha))
        self.write_rolling_release("r_v8_1", self.v8_img_a, base="outage19-legacy")
        self.write_rolling_release("r_v8_2", self.v8_img_b, base="outage19-legacy")

        # (a) Inject post-start verification failure (healthcheck fails after compose up started rolling stack).
        self.faults = {"fail_healthcheck_once": True}
        with self.assertRaisesRegex(self.refused, "candidate_healthcheck_failed"):
            self.ns["rolling_deploy"]("r_v8_1")
        self.assertTrue((self.root / "pending-cold-start.json").is_file())
        self.assertEqual(self.ns["pointer"]("current"), "outage19-legacy")
        self.assertIsNone(self.ns["active_slot_pointer"]())
        self.assertTrue(self.containers["cand-nas-blue-1"]["State"]["Running"])
        # state surfaces pending_cold_start; unrelated candidate & rollback are refused.
        self.ns["facts"].clear()
        self.ns["locked"]("state", self._enable_args())
        self.assertEqual(self.ns["facts"]["pending_cold_start"], "r_v8_1")
        with self.assertRaisesRegex(self.refused, "cold_start_recovery_required"):
            self.ns["rolling_deploy"]("r_v8_2")
        with self.assertRaisesRegex(self.refused, "cold_start_recovery_required"):
            self.ns["rolling_rollback"]()

        # Retry with the SAME candidate r_v8_1 cleans up incomplete boot and completes cleanly!
        self.ns["facts"].clear()
        self.ns["rolling_deploy"]("r_v8_1")
        self.assertTrue(self.ns["facts"]["resumed_cold_start"])
        self.assertEqual(self.ns["facts"]["active_slot"], "blue")
        self.assertEqual(self.ns["pointer"]("current"), "r_v8_1")
        self.assertIsNone(self.ns["pointer"]("previous"))
        self.assertFalse((self.root / "pending-cold-start.json").exists())

        # (b) Controlled stop recovery from a failed cold boot (current still legacy, pending-cold-start active).
        self.setUp()
        self.ns["locked"]("enable-rolling", self._enable_args(
            apply=True, from_deploy_sha256=self.legacy_deploy_sha))
        self.write_rolling_release("r_v8_1", self.v8_img_a, base="outage19-legacy")
        self.write_rolling_release("r_v8_2", self.v8_img_b, base="outage19-legacy")
        self.faults = {"fail_healthcheck_once": True}
        with self.assertRaisesRegex(self.refused, "candidate_healthcheck_failed"):
            self.ns["rolling_deploy"]("r_v8_1")
        self.assertTrue((self.root / "pending-cold-start.json").is_file())
        self.events.clear()
        self.ns["facts"].clear()
        self.ns["locked"]("stop", self._enable_args())
        self.assertIn(("compose-stop", "r_v8_1"), self.events)
        self.assertEqual(self.ns["facts"]["cleared_pending_cold_start"], "r_v8_1")
        self.assertFalse((self.root / "pending-cold-start.json").exists())
        # After clean stop, a fresh cold deploy with a NEW candidate release r_v8_2 succeeds!
        self.ns["facts"].clear()
        self.ns["rolling_deploy"]("r_v8_2")
        self.assertEqual(self.ns["pointer"]("current"), "r_v8_2")
        self.assertEqual(self.ns["active_slot_pointer"](), "blue")

    def test_cold_boot_fails_closed_on_legacy_nas_cleanup_failure_and_checks_net_helpers(self):
        # P1 #6 & #8: Fail closed if legacy nas update/rm fails, BEFORE starting nas-blue;
        # and reject running ingress-net / worker-net in BOTH enable-rolling and cold rolling_deploy!
        for net_svc in ("ingress-net", "worker-net"):
            cid = f"cand-{net_svc}-1"
            self.containers[cid] = self._mk_container(cid, net_svc, self.v8_img_a, running=True)
            self.networks[0]["Containers"][cid] = {}
            with self.subTest(enable_net=net_svc), self.assertRaisesRegex(self.refused, "containers_still_running"):
                self.ns["locked"]("enable-rolling", self._enable_args(apply=True))
            self.containers.pop(cid)
            self.networks[0]["Containers"].pop(cid, None)

        self.ns["locked"]("enable-rolling", self._enable_args(
            apply=True, from_deploy_sha256=self.legacy_deploy_sha))
        self.write_rolling_release("r_v8_1", self.v8_img_a, base="outage19-legacy")

        # P1 #8: Fresh cold rolling_deploy refuses running ingress-net / worker-net!
        for net_svc in ("ingress-net", "worker-net"):
            cid = f"cand-{net_svc}-1"
            self.containers[cid] = self._mk_container(cid, net_svc, self.v8_img_a, running=True)
            self.networks[0]["Containers"][cid] = {}
            with self.subTest(deploy_net=net_svc), self.assertRaisesRegex(self.refused, "containers_still_running"):
                self.ns["rolling_deploy"]("r_v8_1")
            self.containers.pop(cid)
            self.networks[0]["Containers"].pop(cid, None)

        # P1 #6: docker update --restart=no failure -> fails closed BEFORE starting nas-blue!
        self.faults = {"fail_update_cid": "cand-nas-1"}
        self.events.clear()
        with self.assertRaisesRegex(self.refused, "legacy_nas_cleanup_failed"):
            self.ns["rolling_deploy"]("r_v8_1")
        self.assertFalse(any(ev[0] == "compose-up" for ev in self.events))
        self.assertFalse((self.root / "pending-cold-start.json").exists())

        # P1 #6: docker rm failure -> fails closed BEFORE starting nas-blue!
        self.faults = {"fail_rm_cid": "cand-nas-1"}
        self.events.clear()
        with self.assertRaisesRegex(self.refused, "legacy_nas_cleanup_failed"):
            self.ns["rolling_deploy"]("r_v8_1")
        self.assertFalse(any(ev[0] == "compose-up" for ev in self.events))
        self.assertFalse((self.root / "pending-cold-start.json").exists())

        # Clean run disables restart policy and removes legacy nas STRICTLY BEFORE starting nas-blue!
        self.faults.clear()
        self.events.clear()
        self.ns["rolling_deploy"]("r_v8_1")
        upd_idx = next(i for i, ev in enumerate(self.events) if ev == ("update", "cand-nas-1", "no"))
        rm_idx = next(i for i, ev in enumerate(self.events) if ev == ("rm", "cand-nas-1"))
        up_idx = next(i for i, ev in enumerate(self.events) if ev == ("compose-up", "nas-blue"))
        self.assertLess(upd_idx, rm_idx)
        self.assertLess(rm_idx, up_idx)

    def test_plain_deploy_and_rollback_prohibited_once_rolling_enabled(self):
        # P1 #7: Immediately after enable-rolling (cold window, active_slot is still None),
        # plain `deploy` and plain `rollback` MUST NOT invoke legacy activate()!
        self.ns["locked"]("enable-rolling", self._enable_args(
            apply=True, from_deploy_sha256=self.legacy_deploy_sha))
        self.write_rolling_release("r_v8_1", self.v8_img_a, base="outage19-legacy")

        with patch.dict(self.ns, activate=lambda *a, **kw: self.fail("legacy activate() must never run")):
            with self.assertRaisesRegex(self.refused, "legacy_release_rollback_refused"):
                self.ns["locked"]("rollback", self._enable_args())
            with self.assertRaisesRegex(self.refused, "rolling_deploy_required"):
                self.ns["locked"]("deploy", self._enable_args(release="r_v8_1", rolling=False))

            # Cold first-slot boot via deploy --rolling works cleanly.
            self.ns["locked"]("deploy", self._enable_args(release="r_v8_1", rolling=True))
            self.assertEqual(self.ns["active_slot_pointer"](), "blue")
            self.assertIsNone(self.ns["pointer"]("previous"))

            # After cold boot (previous is None), plain rollback fails cleanly with missing_previous_release
            # and plain deploy still refuses with rolling_deploy_required.
            with self.assertRaisesRegex(self.refused, "missing_previous_release"):
                self.ns["locked"]("rollback", self._enable_args())
            with self.assertRaisesRegex(self.refused, "rolling_deploy_required"):
                self.ns["locked"]("deploy", self._enable_args(release="r_v8_1", rolling=False))
