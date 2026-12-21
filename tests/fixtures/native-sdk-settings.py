"""Disposable Suite terminal broker, real Agent Manager and isolated Undercurrent daemon."""

import asyncio
import json
import os
from pathlib import Path
import runpy
import shutil
import subprocess
import sys

from agent_manager import Manager
from undercurrent import Client, UndercurrentError
from orchestration_mcp.backend import LocalBackend
from orchestration_mcp.broker import Host


async def main(root):
    # Let Undercurrent create its product home with the current account's private ACL.
    runtime = root / "uc"
    bins = Path(os.environ["UC_TEST_BIN"])
    os.environ["PATH"] = str(bins) + os.pathsep + os.environ["PATH"]
    windows = os.name == "nt"
    program = root / ("provider.exe" if windows else "provider")
    script = root / "provider.py" if windows else program
    if windows:
        for helper in ("OpenConsole.exe", "conpty.dll"):
            if not (bins / "uc-conpty" / helper).is_file():
                raise RuntimeError(f"UC_TEST_BIN must include uc-conpty/{helper}")
        shutil.copyfile(os.environ["CM_TEST_COMMAND_LAUNCHER"], program)
        (root / "provider.aixand-command.json").write_text(json.dumps({
            "root": str(root), "commands": {"provider": {
                "program": sys.executable, "args": ["-B", str(script)],
            }},
        }), encoding="utf-8")
    script.write_text(
        f"#!{sys.executable}\n"
        "import json, sys, time, runpy\n"
        "from pathlib import Path\n"
        "if sys.argv[1:] == ['app-server', '--listen', 'stdio://']:\n"
        f" runpy.run_path({str(Path(__file__).with_name('codex-exec-payer.py'))!r})['serve'](Path(__file__).parent)\n"
        " raise SystemExit\n"
        "if '--version' in sys.argv:\n print('codex-cli 0.166.0');raise SystemExit\n"
        f"with open({str(root / 'launches')!r}, 'a') as log:\n"
        " print(json.dumps(sys.argv[1:]), file=log)\n"
        "print('abcdefgh-terminal', flush=True)\n"
        "time.sleep(45)\n"
    )
    if not windows:
        program.chmod(0o700)
    config = root / "providers.toml"
    config.write_text("[providers.codex]\nexecutable=" + json.dumps(str(program)) + "\n")
    manager = Manager("codex", config=config, root=root / "agents")
    manager.new_profile("work")
    if sys.argv[2:] == ["payer"]:
        (root / "account.json").write_text(json.dumps(dict(
            payer="private-payer", route="openai", allowed=True, used=20,
        )))
        manager.budget("work", refresh=True, cwd=root / "workspace")
    if sys.argv[2:] == ["openrouter"]:
        runpy.run_path(str(Path(__file__).with_name("opencode-spending-cap.py")))["initialize"](root)
        (root / "provider.json").write_text(json.dumps(dict(remaining=30, connection="fixture-key")))
        manager = Manager("opencode", config=config, root=root / "manager")
        manager.budget("work", refresh=True, cwd=root / "workspace", model="openrouter/openai/fixture")
    backend = LocalBackend(home=root / "broker", config=config, manager_home=manager.root.parent,
                           runtime_home=runtime, groups=["shared", "terminals"])
    host = Host(backend)
    # Simulate an installer acting after the broker has durably prepared a run.
    # Keep the real administrative worker and Undercurrent submission path.
    from agent_manager.interfaces import sdk
    from unittest.mock import patch
    launch_worker = sdk.launch_worker
    spawn = sdk.Client.spawn

    async def lose_refusal(client, **options):
        try:
            return await spawn(client, **options)
        except Exception as error:
            if (root / "drop-refusal").exists() and client.launch_refused_before_submission(error):
                (root / "drop-refusal").unlink()
                raise TimeoutError("The worker reply was lost") from None
            raise

    def handoff(owner, run_id):
        trigger = root / "replace-before-worker"
        if trigger.exists():
            kind = trigger.read_text()
            trigger.unlink()
            if kind == "home":
                home = owner.home("work")
                previous = root / "previous-home"
                home.rename(previous)
                shutil.copytree(previous, home)
            elif kind == "program":
                replacement = program.with_name("replacement" + program.suffix)
                shutil.copy2(program, replacement)
                replacement.replace(program)
            else:
                raise AssertionError("Unknown handoff fixture")
        launch_worker(owner, run_id)

    daemon = subprocess.Popen(
        [str(bins / ("uc-daemon.exe" if windows else "uc-daemon"))], env=os.environ | {"UNDERCURRENT_HOME": str(runtime)},
        stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
    )
    try:
        async with asyncio.timeout(15):
            while True:
                if daemon.poll() is not None:
                    raise RuntimeError(f"Undercurrent failed to start (exit {daemon.returncode})")
                probe = Client(home=runtime)
                try:
                    await probe.list()
                    break
                except UndercurrentError:
                    await asyncio.sleep(.1)
                finally:
                    await probe.close()
        with patch.object(sdk, "launch_worker", side_effect=handoff), patch.object(sdk.Client, "spawn", lose_refusal):
            await host.start()
            print(json.dumps(dict(descriptor=str(host.descriptor),
                                  environmentId=manager.resolve_profile("work").environment_id)), flush=True)
            await asyncio.to_thread(sys.stdin.read)
    finally:
        try:
            if manager.state().get("runs"):
                client = backend.execution_services().terminal_client(manager.provider)
                for run_id in manager.state()["runs"]:
                    handle = await client.get(run_id)
                    await handle.stop(force=True)
                async with asyncio.timeout(10):
                    while manager.state().get("runs"):
                        await asyncio.sleep(.05)
            await host.close()
        finally:
            daemon.terminate()
            try:
                daemon.wait(timeout=5)
            except subprocess.TimeoutExpired:
                daemon.kill()
                daemon.wait()


asyncio.run(main(Path(sys.argv[1])))
