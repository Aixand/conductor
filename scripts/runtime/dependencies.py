"""Pinned inputs for the extracted Runner product and its platform adapter."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[2]
LOCK = Path(__file__).with_name("dependencies.lock.json")
sys.path.insert(0, str(ROOT / "workflow/runner/scripts/dev"))
from core import digest
from runtime_support import download as download_archive, unpack


def locked():
    value = json.loads(LOCK.read_text(encoding="utf-8"))
    if value["schema"] != 1:
        raise ValueError("Unsupported Runner dependency lock")
    return value


def verified(record, path):
    if path.is_symlink() or not path.is_file() or digest(path) != record["sha256"]:
        raise ValueError("Runner dependency checksum mismatch: " + str(path))


def download(record, destination):
    destination = Path(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)
    if not destination.exists() and not destination.is_symlink():
        with tempfile.TemporaryDirectory(prefix=".runner-dependency-", dir=destination.parent) as temporary:
            candidate = Path(temporary) / "download"
            download_archive(record["url"], candidate, record["sha256"])
            candidate.replace(destination)
    verified(record, destination)
    return destination


def prepare_undercurrent(output, archive=None):
    record = locked()["sources"]["undercurrent"]
    if output.exists() or output.is_symlink():
        raise ValueError("Use a fresh Undercurrent source directory")
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".runner-platform-", dir=output.parent) as temporary:
        temporary = Path(temporary)
        if archive is None:
            archive = download(record, temporary / "undercurrent.tar.gz")
        else:
            verified(record, archive)
        source = temporary / "source"
        source.mkdir()
        unpack(archive, source, {"strip": 1})
        if not (source / "crates/undercurrent-platform-windows/Cargo.toml").is_file():
            raise ValueError("Pinned Undercurrent source is missing the Windows adapter")
        source.rename(output)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--archive", type=Path, help="Previously downloaded pinned Undercurrent archive")
    args = parser.parse_args()
    prepare_undercurrent(args.output.absolute(), args.archive)
