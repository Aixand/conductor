"""Prepare a link-free Conductor runtime for the native Suite installer."""

import argparse
import json
from pathlib import Path
import shutil
import subprocess
import tempfile


ROOT = Path(__file__).resolve().parents[2]


def package(output, *, offline=False):
    output = output.absolute()
    if output.exists() or output.is_symlink():
        raise ValueError("Choose a fresh Conductor runtime directory")
    pnpm = shutil.which("pnpm")
    if pnpm is None:
        raise FileNotFoundError("Install pnpm before packaging Conductor")
    output.parent.mkdir(parents=True, exist_ok=True)
    package_patterns = (
        "packages/core/*/package.json",
        "packages/integrations/*/package.json",
        "packages/orchestration/*/package.json",
        "packages/workflow/*/package.json",
        "packages/mcps/package.json",
    )
    with tempfile.TemporaryDirectory(prefix=".conductor-suite-", dir=output.parent) as temporary:
        stage = Path(temporary) / "runtime"
        stage.mkdir()
        for name in ("package.json", "pnpm-lock.yaml", "pnpm-workspace.yaml"):
            shutil.copy2(ROOT / name, stage / name)
        manifests = sorted(path for pattern in package_patterns for path in ROOT.glob(pattern))
        for manifest in manifests:
            source = manifest.parent
            destination = stage / source.relative_to(ROOT)
            if not (source / "dist").is_dir():
                raise ValueError(f"Build {source.relative_to(ROOT)} before packaging Conductor")
            destination.mkdir(parents=True)
            shutil.copy2(manifest, destination / "package.json")
            shutil.copytree(
                source / "dist", destination / "dist",
                ignore=shutil.ignore_patterns("*.tsbuildinfo"),
            )
            for name in ("LICENSE", "README.md"):
                if (source / name).is_file():
                    shutil.copy2(source / name, destination / name)

        work_manager_bridge = Path("packages/integrations/manager-suite/python/work_manager_owner.py")
        (stage / work_manager_bridge).parent.mkdir()
        shutil.copy2(ROOT / work_manager_bridge, stage / work_manager_bridge)

        # The pinned SQLite dependency ships native prebuilds. Running node-gyp
        # here also generates makefiles containing the builder's home directory.
        command = [
            pnpm, "install", "--prod", "--frozen-lockfile", "--ignore-scripts",
            "--config.node-linker=hoisted",
        ]
        if offline:
            command.append("--offline")
        subprocess.run(command, cwd=stage, check=True)

        sqlite_build = stage / "node_modules/better-sqlite3/build"
        if sqlite_build.is_dir():
            shutil.rmtree(sqlite_build)

        # Keep external dependencies in the hoisted layout chosen by pnpm.
        # Workspace imports can resolve from the root as ordinary packages.
        for manifest in manifests:
            source = stage / manifest.parent.relative_to(ROOT)
            links = source / "node_modules"
            if links.is_dir():
                shutil.rmtree(links)
            name = json.loads(manifest.read_text())["name"]
            target = stage / "node_modules" / name
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copytree(source, target)
        # The hoisted runtime uses Node resolution. These pnpm files describe
        # the builder's workspace and store, and differ between staging homes.
        for metadata in (".modules.yaml", ".pnpm-workspace-state-v1.json"):
            (stage / "node_modules" / metadata).unlink(missing_ok=True)
        for path in stage.rglob("*"):
            if path.is_symlink():
                raise ValueError(f"Unexpected link in packaged Conductor: {path.relative_to(stage)}")
        stage.rename(output)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--offline", action="store_true")
    arguments = parser.parse_args()
    package(arguments.output, offline=arguments.offline)
