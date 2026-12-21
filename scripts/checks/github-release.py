"""Collect only the qualified Conductor CLI archives from one native build."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import shutil
import tomllib

ROOT = Path(__file__).resolve().parents[2]


def prepare(source, output, workspace, tag=None):
    version = workspace["version"]
    if not re.fullmatch(r"\d+\.\d+\.\d+(?:-(?:alpha|beta|rc)(?:\.\d+)?)?", version):
        raise ValueError("Expected a Conductor version")
    if tag is not None and tag != f"v{version}":
        raise ValueError(f"Select the existing v{version} tag as the workflow ref")
    targets = workspace["targets"]
    if not targets or {p.name for p in source.iterdir()} != {
        f"conductor-product-{target}" for target in targets
    }:
        raise ValueError("Expected one native build per Conductor target")
    checksums = []
    output.mkdir()
    for target in sorted(targets):
        directory = source / f"conductor-product-{target}"
        bundle = json.loads((directory / "bundle.json").read_bytes())
        suffix = "zip" if target.startswith("windows-") else "tar.gz"
        name = f"conductor-{version}-{target}.{suffix}"
        if (bundle["file"], bundle["target"], bundle["version"]) != (name, target, version):
            raise ValueError(f"Unexpected bundle for {target}")
        archive = directory / name
        if archive.is_symlink() or not archive.is_file() or not archive.stat().st_size:
            raise ValueError(f"Missing archive for {target}")
        with archive.open("rb") as stream:
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
        if digest != bundle["sha256"]:
            raise ValueError(f"Archive checksum mismatch for {target}")
        shutil.copyfile(archive, output / name)
        checksums.append(f"{digest}  {name}\n")
    (output / "SHA256SUMS").write_text("".join(checksums), encoding="ascii")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--tag")
    args = parser.parse_args()
    with (ROOT / "installation.toml").open("rb") as manifest:
        prepare(args.source, args.output, tomllib.load(manifest)["workspace"], args.tag)
