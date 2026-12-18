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
        command, arg = args[6:]
        self.events.append((self.active, command))
        if command == "drain-begin":
            if self.failure == "legacy":
                raise subprocess.CalledProcessError(1, args)
            self.assertTrue(self.accepting)
            self.accepting = False
            self.expires = self.clock + arg / 1000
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
        status = dict(token="lease-id", active=0, queued=0, routes=0, ready=True,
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
        self.status = {"queued": 1, "ready": False}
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
        self.status = {"active": 1, "ready": False}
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
        self.status = {"queued": 1, "ready": False}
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
