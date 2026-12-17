"""Exercise source selection without building a platform SDK."""
import importlib
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

with patch.object(sys, "path", [str(Path(__file__).parent), *sys.path]):
    sources = importlib.import_module("apple_sources")

NAMES = ("rust-runtime", "rust-state")


class RuntimeSources(unittest.TestCase):
    def setUp(self):
        base = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.platform, self.product = base / "weft", base / "app"
        self.platform.mkdir()
        self.product.mkdir()
        self.enterContext(patch.object(sources, "ROOT", self.product))
        self.git = {"packages": [{"name": "weft-core", "source": "git+weft"}]}
        self.local = {"packages": [{"name": "weft-core", "source": None}]}
        pins = ["[workspace.dependencies]"]
        patches = ["# BEGIN Managed by tools/workspace.py dev-link; do not commit."]
        for name in NAMES:
            url, rev = f"https://github.com/EverglowStudio/{name}.git", "a" * 40
            pins.append(f'{name} = {{ git = "{url}", rev = "{rev}" }}')
            patches += [f'[patch."{url}"]', f'{name} = {{ path = "../weft/{name}" }}']
            manifest = self.platform / name / "Cargo.toml"
            manifest.parent.mkdir()
            manifest.touch()
            self.git["packages"].append({"name": name, "source": f"git+{url}?rev={rev}#{rev}", "id": name})
            self.local["packages"].append({"name": name, "source": None, "id": f"local:{name}",
                                            "manifest_path": str(manifest)})
        (self.platform / "Cargo.toml").write_text("\n".join(pins))
        patches.append("# END Managed by tools/workspace.py dev-link; do not commit.")
        self.patch = "\n".join(patches)
        self.manifest = self.product / "Cargo.toml"
        self.manifest.write_text("")

    def test_published_graph_requires_the_pinned_git_sources(self):
        self.assertEqual(sources.runtime_sources(self.git, self.platform), {n: n for n in NAMES})
        self.git["packages"][1]["source"] += "-other"
        with self.assertRaises(RuntimeError):
            sources.runtime_sources(self.git, self.platform)

    def test_local_requires_a_managed_pair_of_relative_patches(self):
        for invalid in ("", self.patch.split("\n", 1)[1], self.patch.rsplit("\n", 1)[0],
                        self.patch.replace("../weft/rust-state", "/tmp/rust-state")):
            with self.subTest(invalid=invalid), self.assertRaises(RuntimeError):
                self.manifest.write_text(invalid)
                sources.runtime_sources(self.local, self.platform)
        self.manifest.write_text(self.patch)
        self.assertEqual(sources.runtime_sources(self.local, self.platform), {n: f"local:{n}" for n in NAMES})

    def test_managed_graph_rejects_mixed_sources_stray_paths_and_duplicates(self):
        self.manifest.write_text(self.patch)
        packages = self.local["packages"]
        for bad in (packages[:2] + self.git["packages"][2:], packages + packages[1:2],
                    packages[:2] + [{**packages[-1], "manifest_path": str(self.manifest)}]):
            with self.subTest(bad=bad), self.assertRaises(RuntimeError):
                sources.runtime_sources({"packages": bad}, self.platform)
