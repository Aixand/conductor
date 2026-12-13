"""Build the Conductor payload for the Aixand product engine."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tomllib

ROOT = Path(__file__).resolve().parents[2]
HERE = Path(__file__).resolve().parent


def checked_file(path, expected):
    with path.open("rb") as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != expected:
            raise ValueError(f"Node distribution checksum differs: {path.name}")
    return path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--target", required=True)
    args = parser.parse_args()
    pin = json.loads((HERE / "dependencies.lock.json").read_text())["node"].get(args.target)
    if pin is None:
        parser.error("No qualified Node distribution is pinned for this target")
    node_root = os.environ.get("CONDUCTOR_NODE_ROOT")
    if not node_root:
        parser.error("Set CONDUCTOR_NODE_ROOT to the pinned Node distribution directory")

    runtime = Path(node_root).resolve(strict=True)
    windows = args.target == "windows-x86_64-msvc"
    filename = "node.exe" if windows else "node"
    node = checked_file(runtime / ("node.exe" if windows else "bin/node"), pin["sha256"])
    pnpm = shutil.which("pnpm")
    if pnpm is None:
        parser.error("Install pnpm before packaging Conductor")
    license_file = checked_file(runtime / "LICENSE", pin["licenseSha256"])
    metadata = tomllib.loads((ROOT / "installation.toml").read_text())
    package = json.loads((ROOT / "package.json").read_text())
    if package["version"] != metadata["products"]["conductor"]["version"] or package["version"] != metadata["workspace"]["version"]:
        raise ValueError("Conductor package, workspace and product versions must agree")

    subprocess.run([pnpm, "build"], cwd=ROOT, check=True)
    command = [sys.executable, "-B", str(HERE / "package-suite.py"), "--output", str(args.output / "runtime")]
    if os.environ.get("CONDUCTOR_OFFLINE") == "1":
        command.append("--offline")
    subprocess.run(command, cwd=ROOT, check=True)
    (args.output / "node/bin").mkdir(parents=True)
    shutil.copy2(node, args.output / "node/bin" / filename)
    shutil.copyfile(license_file, args.output / "node/LICENSE")
    shutil.copyfile(HERE / "launch.mjs", args.output / "launch.mjs")
    (args.output / "bin").mkdir()
    if windows:
        subprocess.run([
            "rustup", "run", "1.95.0", "rustc", "--edition=2021", "-O",
            "--target", "x86_64-pc-windows-msvc", "-C", "target-feature=+crt-static",
            str(HERE / "launch-windows.rs"), "-o", str(args.output / "bin/conductor.exe"),
        ], check=True)
        return

    launcher = args.output / "bin/conductor"
    launcher.write_text(
        '#!/bin/sh\nset -eu\n'
        'root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)\n'
        'exec "$root/node/bin/node" "$root/launch.mjs" "$@"\n'
    )
    launcher.chmod(0o755)


if __name__ == "__main__":
    main()
