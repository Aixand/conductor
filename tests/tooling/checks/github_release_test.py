import hashlib
import importlib.util
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

script = Path(__file__).resolve().parents[3] / "scripts/checks/github-release.py"
spec = importlib.util.spec_from_file_location("github_release", script)
release = importlib.util.module_from_spec(spec)
spec.loader.exec_module(release)


class ReleaseAssetsTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.output = Path(temp.name) / "assets"
        self.source = Path(temp.name) / "native"
        target = "windows-x86_64-msvc"
        self.workspace = dict(version="1.0.0-beta.2", targets=[target])
        folder = self.source / f"conductor-product-{target}"
        folder.mkdir(parents=True)
        self.archive = folder / f"conductor-1.0.0-beta.2-{target}.zip"
        self.archive.write_bytes(b"qualified")
        self.digest = hashlib.sha256(self.archive.read_bytes()).hexdigest()
        (folder / "bundle.json").write_text(json.dumps(dict(
            file=self.archive.name, target=target, version=self.workspace["version"],
            sha256=self.digest,
        )))

    def test_only_archive_and_checksums_are_published(self):
        release.prepare(self.source, self.output, self.workspace, "v1.0.0-beta.2")
        self.assertEqual({p.name for p in self.output.iterdir()}, {self.archive.name, "SHA256SUMS"})
        self.assertEqual((self.output / "SHA256SUMS").read_text(), f"{self.digest}  {self.archive.name}\n")

    def test_wrong_tag(self):
        with self.assertRaisesRegex(ValueError, "tag"):
            release.prepare(self.source, self.output, self.workspace, "v1.0.0")

    def test_missing_platform(self):
        self.workspace["targets"].append("macos-arm64")
        with self.assertRaisesRegex(ValueError, "target"):
            release.prepare(self.source, self.output, self.workspace)

    def test_modified_archive(self):
        self.archive.write_bytes(b"changed")
        with self.assertRaisesRegex(ValueError, "checksum"):
            release.prepare(self.source, self.output, self.workspace)
