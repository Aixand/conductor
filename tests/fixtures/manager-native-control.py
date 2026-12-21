"""Disposable native writer and app-server for the Manager CLI policy test."""

import asyncio
import errno
import fcntl
import json
import os
from pathlib import Path
import pty
import shutil
import subprocess
import sys
import time
import uuid

from agent_manager import Manager
from agent_manager.profiles.sessions import remember
from agent_manager.runtime.runs import finish_run, update_run


root = Path(sys.argv[2])
workspace = root / "workspace"
config = root / "providers.toml"
home = root / "manager"
run_id = "a" * 32


def manager():
    return Manager("codex", config, home)


def invoke(args):
    master, terminal = pty.openpty()
    try:
        result = subprocess.run(
            [sys.executable, "-m", "agent_manager.interfaces.cli.dispatch",
             "--config", str(config), "--home", str(home), "codex", *args],
            cwd=workspace, stdin=terminal, stdout=terminal, stderr=subprocess.PIPE,
            timeout=14,
        )
        sys.stderr.buffer.write(result.stderr)
        os.close(terminal)
        terminal = None
        try:
            while chunk := os.read(master, 4096):
                sys.stdout.buffer.write(chunk)
        except OSError as error:
            if error.errno != errno.EIO:
                raise
        return result.returncode
    finally:
        if terminal is not None:
            os.close(terminal)
        os.close(master)


def remember_thread(owner, target):
    thread = str(uuid.uuid4())
    provider_home = owner.home(target)
    (provider_home / "sessions").mkdir(exist_ok=True)
    (provider_home / "sessions" / (thread + ".jsonl")).write_text(
        json.dumps({"type": "session_meta", "payload": {"id": thread, "cwd": str(workspace)}}) + "\n"
    )
    locks = provider_home / "thread-writer-locks"
    locks.mkdir(exist_ok=True)
    (locks / ".coordination.lock").touch()
    remember(owner, target, thread, cwd=workspace)
    return thread, locks / (thread + ".lock")


async def host():
    from websockets.asyncio.server import unix_serve

    workspace.mkdir()
    program = root / "attach"
    program.write_text(f"#!{sys.executable}\n"
                       "import json, os, sys\nfrom pathlib import Path\n"
                       f"with Path({str(root / 'attachments.jsonl')!r}).open('a') as log:\n"
                       "    log.write(json.dumps(dict(args=sys.argv[1:], program=sys.argv[0], "
                       "secrets=[key for key in os.environ if key.startswith('CONDUCTOR_SENTINEL_')])) + '\\n')\n")
    program.chmod(0o700)
    shutil.copy2(program, root / "replacement")
    config.write_text("[providers.codex]\nexecutable = " + json.dumps(str(program)) + "\n")
    owner = manager()
    owner.new_profile("work")
    target = owner.resolve_profile("work")
    thread, writer = remember_thread(owner, target)
    direct_thread, direct_lock = remember_thread(owner, target)
    native = root / "codex"
    shutil.copy2(shutil.which("sleep"), native)
    direct = subprocess.Popen([sys.executable, "-c",
        "import fcntl, os, sys; f = open(sys.argv[1], 'w'); fcntl.flock(f, fcntl.LOCK_EX); "
        "os.set_inheritable(f.fileno(), True); os.execv(sys.argv[2], [sys.argv[2], '60'])",
        str(direct_lock), str(native)])
    try:
        deadline = time.monotonic() + 5
        while (Path("/proc") / str(direct.pid) / "exe").resolve().name != "codex":
            if time.monotonic() > deadline:
                raise RuntimeError("The isolated native writer did not start")
            await asyncio.sleep(.01)

        async def rpc(ws):
            async for raw in ws:
                message = json.loads(raw)
                if "id" in message:
                    result = {"data": [thread]} if message["method"] == "thread/loaded/list" else {}
                    await ws.send(json.dumps({"id": message["id"], "result": result}))

        socket = root / "app.sock"
        with writer.open("w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            async with unix_serve(rpc, str(socket)):
                state = owner.state()
                state["runs"][run_id] = dict(
                    agent="work", environment_id=target.environment_id, profile_id=target.profile_id,
                    home=str(owner.home(target)), cwd=str(workspace), runtime="codex-live",
                    pid=os.getpid(), server_pid=os.getpid(), socket=str(socket), thread_id=thread,
                    program=str(program), status="running",
                )
                owner.save(state)
                print(json.dumps(dict(run=run_id, thread=thread, directThread=direct_thread,
                                      directPid=direct.pid, environmentId=target.environment_id)), flush=True)
                end = asyncio.create_task(asyncio.to_thread(sys.stdin.read))
                while not end.done():
                    row = owner.state()["runs"].get(run_id)
                    if row and row.get("stop_requested"):
                        finish_run(owner, run_id, status="finished")
                        fcntl.flock(lock, fcntl.LOCK_UN)
                    direct.poll()
                    await asyncio.sleep(.02)
    finally:
        if direct.poll() is None:
            direct.kill()
        direct.wait(timeout=5)


if sys.argv[1] == "host":
    asyncio.run(host())
elif sys.argv[1] == "replace":
    update_run(manager(), run_id, program=str(root / "replacement"))
else:
    sys.exit(invoke(sys.argv[3:]))
