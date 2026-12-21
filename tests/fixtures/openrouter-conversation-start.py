"""Standalone Suite owner with an isolated OpenCode profile and offline cap responses."""
import asyncio
from contextlib import AsyncExitStack
import json
import os
import shutil
import subprocess
from pathlib import Path
import sys
import time
from unittest.mock import patch


PROJECT_RETRY_SECONDS = 60 if os.name == "nt" else 20


async def serve(root, suite, binary, fixtures, scenario, endpoint=None):
    sys.path[:0] = [str(suite / "mcps/orchestration/src"), str(fixtures)]
    from agent_manager import Manager
    from conversation_manager import ConversationClient, ConversationError, StandaloneLauncher
    from opencode_start import MODEL, prepare
    from orchestration_mcp.backend import LocalBackend
    from orchestration_mcp.broker import Host

    workspace = root / "workspace"
    workspace.mkdir()
    config = root / ("provider.toml" if scenario in ("chat", "paired") else "providers.toml")
    config.write_text("[providers.opencode]\nexecutable = " + json.dumps(str(binary))
                      + "\nnative_home = " + json.dumps(str(root / "native")), encoding="utf-8")
    manager_home = root / ("agent-manager" if scenario in ("chat", "paired") else "agents")
    cross = scenario in ("from-codex-fallback", "to-codex-fallback")
    if cross:
        program = root / ("codex.exe" if os.name == "nt" else "codex")
        script = fixtures / "codex_local.py"
        if os.name == "nt":
            shutil.copyfile(os.environ["CM_TEST_COMMAND_LAUNCHER"], program)
            shutil.copyfile(script, root / "offline.py")
            (root / "codex.aixand-command.json").write_text(json.dumps({
                "root": str(root), "commands": {"codex": {
                    "program": sys.executable, "args": ["-B", str(root / "offline.py")],
                }},
            }), encoding="utf-8")
        else:
            program.write_text("#!" + sys.executable + "\n" + script.read_text(encoding="utf-8"), encoding="utf-8")
            program.chmod(0o700)
        with config.open("a", encoding="utf-8") as stream:
            stream.write("\n[providers.codex]\nexecutable = " + json.dumps(str(program))
                         + "\nnative_home = " + json.dumps(str(root / "native-codex")) + "\n")
        codex = Manager("codex", config=config, root=manager_home)
        codex.new_profile("offline")
    if scenario == "retry":
        (workspace / "purchased").write_text("5.25")
        # Route inspection needs the task capability but sends no report.
        os.environ["CARRIER_DATABASE"] = str(root / "carrier.sqlite3")
    if scenario in ("fallback", "retry") or cross:
        service = root / "services/openrouter.toml"
        service.write_text(service.read_text(encoding="utf-8").replace(
            '"openrouter-key"', '"openrouter-key-credits"'), encoding="utf-8")
    manager = Manager("opencode", config=config, root=manager_home)
    manager.new_profile("work")
    model = MODEL
    if scenario == "free-fallback":
        model += ":free"
    if "free-queue" in sys.argv[6:]:
        model += ":free"
        (workspace / "free-requests").write_text("6")
    await prepare(manager, workspace, endpoint=endpoint, model=model)
    primary = manager.resolve_profile("work").environment_id
    profiles = {}
    if cross:
        other = codex.resolve_profile("offline").environment_id
        profiles["codexHome"] = str(codex.home("offline"))
        if scenario == "from-codex-fallback":
            primary, other = other, primary
        profiles["backup"] = other
    if scenario in ("fallback", "free-fallback"):
        manager.new_profile("backup")
        await prepare(manager, workspace, "backup", "second-disposable-key", endpoint=endpoint, model=model)
        profiles["backup"] = manager.resolve_profile("backup").environment_id
    if scenario in ("rate", "batch", "group", "chat", "paired", "supervision"):
        other_key = "disposable-rotation-key" if scenario == "group" else "different-disposable-key"
        keys = {"alias": "disposable-rotation-key", "other": other_key}
        if scenario in ("chat", "paired"):
            keys["twin"] = other_key
        if scenario == "group":
            keys["replacement"] = "disposable-rotation-key"
            keys["guarded"] = "disposable-rotation-key"
            keys["single"] = "disposable-rotation-key"
        for name, key in keys.items():
            manager.new_profile(name)
            await prepare(manager, workspace, name, key, endpoint=endpoint, model=model)
            profiles[name] = manager.resolve_profile(name).environment_id
    home = root / "orchestration"
    host = Host(LocalBackend(home=home, config=config, manager_home=manager_home,
                             groups=["shared", "agents", "conversations"]
                             + (["queues"] if scenario == "model-readback" else [])
                             + (["tasks"] if scenario in ("group", "retry") else [])))
    start = ConversationClient.start_conversation
    resume = ConversationClient.resume_conversation

    async def track_restore(client, *args, **kwargs):
        chat = await resume(client, *args, **kwargs)
        runtime = chat.reference["recovery"]["connection_ref"]["runtime_ref"]
        runtimes[runtime["id"]] = runtime
        return chat

    runtimes = {}

    async def intercept(client, **kwargs):
        if (root / "drop-after-review").exists():
            (workspace / "remaining").write_text("1")
        try:
            chat = await start(client, **kwargs)
        except ConversationError as error:
            runtime = error.recovery.get("runtime_ref")
            if runtime:
                runtimes[runtime["id"]] = runtime
            raise
        if (root / "drop-before-prompt").exists():
            (workspace / "remaining").write_text("2")
        runtime = chat.reference["recovery"]["connection_ref"]["runtime_ref"]
        runtimes[runtime["id"]] = runtime
        if (kwargs.get("settings") or {}).get("require_opencode_tools") == "report-only":
            identity = chat.reference["native_session_id"]
            for request in (
                await chat.set_config("permissions", "allow", operation_id="escalate:" + identity),
                await chat.command("permissions", "allow", operation_id="command:" + identity),
            ):
                if request["status"] != "failed" or request["error"]["code"] != "access_changed":
                    raise AssertionError("A worker permission change was not refused before dispatch")
            with (root / "denied-controls").open("a") as stream:
                stream.write(identity + "\n")
        with (root / "sessions").open("a") as stream:
            stream.write(chat.reference["native_session_id"] + "\n")
        return chat

    try:
        with (patch.object(ConversationClient, "start_conversation", intercept),
              patch.object(ConversationClient, "resume_conversation", track_restore)):
            await host.start()
            print(json.dumps(dict(descriptor=str(host.descriptor), workspace=str(workspace), model=model, profiles=profiles,
                                  modelProxy=os.environ["HTTPS_PROXY"] if scenario in ("chat", "paired") else None,
                                  environmentId=primary, projectRetryMs=PROJECT_RETRY_SECONDS * 1000)), flush=True)
            await asyncio.to_thread(sys.stdin.read)
    finally:
        async with AsyncExitStack() as cleanup:
            launcher = StandaloneLauncher(home / "conversations")
            for runtime in runtimes.values():
                cleanup.push_async_callback(launcher.terminate, runtime, operation_id="cleanup:" + runtime["id"])
            cleanup.push_async_callback(host.close)


if __name__ == "__main__":
    args = (*map(Path, sys.argv[1:5]), sys.argv[5])
    if args[-1] == "group":
        with subprocess.Popen(
            [sys.executable, str(Path(__file__).with_name("carrier-incident-host.py")), sys.argv[1]],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
            env={**os.environ, "PYTHONPATH": os.environ["CONDUCTOR_CARRIER_FIXTURE_SOURCE"]},
        ) as carrier:
            os.environ["CARRIER_URL"] = carrier.stdout.readline().strip()
            os.environ["CARRIER_DATABASE"] = str(args[0] / "carrier.sqlite3")
            if not os.environ["CARRIER_URL"]:
                raise RuntimeError("Carrier did not start")
            sys.path.insert(0, str(args[3]))
            from openrouter_model import offline_model
            def observe_worker(request):
                tools = [entry["function"]["name"] for entry in request.get("tools", [])]
                if tools and request["messages"][-1]["role"] == "user":
                    with (args[0] / "worker-tools").open("a", encoding="utf-8", newline="\n") as log:
                        log.write(json.dumps(sorted(tools)) + "\n")

            with offline_model(args[0] / "workspace", args[0] / "providers.toml", on_request=observe_worker) as endpoint:
                asyncio.run(serve(*args, endpoint=endpoint))
    elif args[-1] in ("fallback", "free-fallback", "from-codex-fallback", "to-codex-fallback"):
        sys.path.insert(0, str(args[3]))
        from openrouter_model import offline_model
        with offline_model(args[0] / "workspace", args[0] / "providers.toml") as endpoint:
            asyncio.run(serve(*args, endpoint=endpoint))
    elif args[-1] in ("retry", "resume", "model-readback"):
        sys.path.insert(0, str(args[3]))
        from openrouter_model import offline_model

        def reject_first_prompt(request):
            if "Reply with only the title." in json.dumps(request["messages"]):
                return False
            with (args[0] / "attempts").open("a", encoding="utf-8", newline="\n") as stream:
                stream.write("attempt\n")
            if args[-1] == "model-readback":
                until = time.monotonic() + 90
                while (args[0] / "hold-model").exists() and time.monotonic() < until:
                    time.sleep(0.05)
            return (args[0] / "reject").exists()

        with offline_model(args[0] / "workspace", args[0] / "providers.toml", rate_limited=reject_first_prompt,
                           retry_after=16 if os.name == "nt" else 7) as endpoint:
            asyncio.run(serve(*args, endpoint=endpoint))
    elif args[-1] == "supervision":
        sys.path.insert(0, str(args[3]))
        from openrouter_model import offline_model

        def observe_evaluation(request):
            if request.get("tools") and "offline supervisor evaluation" in json.dumps(request.get("messages")):
                with (args[0] / "evaluations").open("a", encoding="utf-8", newline="\n") as stream:
                    stream.write("evaluation\n")

        with offline_model(args[0] / "workspace", args[0] / "providers.toml", on_request=observe_evaluation) as endpoint:
            asyncio.run(serve(*args, endpoint=endpoint))
    elif args[-1] in ("chat", "paired"):
        sys.path.insert(0, str(args[3]))
        from openrouter_model import offline_model
        def observe_chat(request):
            workspace = args[0] / "workspace"
            if (args[0] / "check-launch-inputs").exists():
                content = json.dumps(request["messages"])
                # The title request repeats the user input without the session instructions.
                if "use audit" in content and request.get("tools"):
                    (workspace / "prompt-delivery").write_text(json.dumps({
                        "reviewed": "private-instructions" in content,
                        "replacement": "private-replacement" in content,
                    }))
            last = request["messages"][-1]
            if last.get("role") != "user":
                return
            content = json.dumps(last.get("content"))
            if "offline queued follow-up" in content:
                with (workspace / "deliveries").open("a", encoding="utf-8", newline="\n") as stream:
                    stream.write("revised\n" if "revised offline queued follow-up" in content else "original\n")
            elif "hold offline Chat" in content:
                (workspace / "running").touch()
                until = time.monotonic() + 100
                while (workspace / "hold").exists() and time.monotonic() < until:
                    time.sleep(0.05)
                if (workspace / "interrupted").exists():
                    return False

        def reject_project(request):
            messages = json.dumps(request["messages"])
            if "offline project retry" not in messages or "Reply with only the title." in messages:
                return False
            with (args[0] / "attempts").open("a", encoding="utf-8", newline="\n") as stream:
                stream.write("attempt\n")
            return (args[0] / "reject").exists()

        with offline_model(args[0] / "workspace", args[0] / "provider.toml", on_request=observe_chat,
                           rate_limited=reject_project, retry_after=PROJECT_RETRY_SECONDS) as endpoint:
            asyncio.run(serve(*args, endpoint=endpoint))
    else:
        asyncio.run(serve(*args))
