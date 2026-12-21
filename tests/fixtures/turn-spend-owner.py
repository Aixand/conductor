"""Run the standalone orchestration owner with a private offline Codex profile."""

import asyncio
from contextlib import nullcontext
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import time

from agent_manager import Manager
from conversation_manager import StandaloneLauncher
from offline_codex import model_server


CREATE_SUSPENDED = 0x00000004

root, suite, fixture = map(Path, sys.argv[1:4])
work_delegation = "--work-delegation" in sys.argv[4:]
delegation = "--delegation" in sys.argv[4:] or work_delegation
real_codex = "--native-codex-binary" in sys.argv[4:]
background = "--background-terminal" in sys.argv[4:]
provider_start_rates = "--provider-start-rates" in sys.argv[4:]
if provider_start_rates and (not delegation or real_codex):
    raise ValueError("Provider-start-rate tests require the offline delegated Codex fixture.")
workspace = root / "workspace"
workspace.mkdir()


def write_fixture():
    provider = fixture.read_text(encoding="utf-8")
    if "--record-agent-setting" in sys.argv[4:]:
        marker = "elif method == 'thread/start':"
        if provider.count(marker) != 1:
            raise ValueError("Missing Codex thread startup fixture")
        provider = provider.replace(marker, marker +
            "\n                with (home / 'multi-agent.jsonl').open('a') as log:"
            "\n                    print(json.dumps(params.get('config', {}).get('features.multi_agent')), file=log)")
    if "--meter-supervision" in sys.argv[4:]:
        marker = "if text.startswith('metered:'):"
        if provider.count(marker) != 1:
            raise ValueError("The Codex fixture no longer exposes its meter marker.")
        provider = provider.replace(marker, "if text.startswith(('metered:', 'Evaluate the saved mandate')):")
    if "--meter-command-turn" in sys.argv[4:]:
        marker = "if text.startswith('metered:'):"
        if provider.count(marker) != 1:
            raise ValueError("The Codex fixture no longer exposes its meter marker.")
        provider = provider.replace(
            marker,
            "if text.startswith(('metered:', 'Summarize this conversation,')):",
        )
    if delegation and not work_delegation:
        (workspace / ".fixture-model").write_text("fixture-model")
        # A delegated prompt prepends owner instructions before the fixture's meter marker.
        marker = "if text.startswith('metered:'):"
        if provider.count(marker) != 1:
            raise ValueError("The Codex fixture no longer exposes its meter marker.")
        provider = provider.replace(marker, "if 'metered:' in text:")
    if "--hold-delegation-first-turns" in sys.argv[4:]:
        marker = "    async def turn(socket, thread, identifier, text):\n"
        if provider.count(marker) != 1:
            raise ValueError("The Codex fixture no longer exposes its turn callback.")
        provider = provider.replace(marker, marker + (
            "        if 'metered:assignment-' in text:\n"
            "            release = Path(__file__).with_name('release-delegated-turns')\n"
            "            while not release.exists():\n"
            "                if any('metered:assignment-' + name in text and\n"
            "                       release.with_name('release-delegated-' + name).exists()\n"
            "                       for name in ('one', 'two', 'three')):\n"
            "                    break\n"
            "                await asyncio.sleep(.02)\n"
        ))
    if "--hold-first-turn" in sys.argv[4:]:
        marker = "    async def turn(socket, thread, identifier, text):\n"
        if provider.count(marker) != 1:
            raise ValueError("The Codex fixture no longer exposes its turn callback.")
        tool = ""
        if "--steering-spend" in sys.argv[4:]:
            tool = (
                "            tool = dict(type='commandExecution', id='fixture-tool', status='inProgress')\n"
                "            await socket.send(json.dumps(dict(method='item/started', params=dict(\n"
                "                threadId=thread, turnId=identifier, item=tool))))\n"
                "            while not release.with_name('complete-first-tool').exists() and not release.exists():\n"
                "                await asyncio.sleep(.02)\n"
                "            await socket.send(json.dumps(dict(method='item/completed', params=dict(\n"
                "                threadId=thread, turnId=identifier, item={**tool, 'status': 'completed'}))))\n"
            )
        held = "metered:provider-resume" if "--hold-provider-resume" in sys.argv[4:] else "metered:first"
        provider = provider.replace(marker, marker + (
            ("        if 'metered:assignment-one' in text:\n" if "--hold-assignment-tool" in sys.argv[4:]
             else f"        if text == {held!r}:\n") +
            "            release = Path(__file__).with_name('release-first-turn')\n"
            + tool +
            "            while not release.exists():\n"
            "                await asyncio.sleep(.02)\n"
        ))
    if "--hold-supervision-evaluation" in sys.argv[4:]:
        marker = "    async def turn(socket, thread, identifier, text):\n"
        if provider.count(marker) != 1:
            raise ValueError("The Codex fixture no longer exposes its turn callback.")
        provider = provider.replace(marker, marker + (
            "        if text.startswith('Evaluate the saved mandate'):\n"
            "            release = Path(__file__).with_name('release-supervision-turn')\n"
            "            while not release.exists():\n"
            "                await asyncio.sleep(.02)\n"
        ))
    if provider_start_rates:
        version = "if '--version' in sys.argv:"
        if provider.count(version) != 1:
            raise ValueError("The Codex fixture no longer exposes its version probe.")
        provider = provider.replace(version, (
            "if '--fixture-terminal' in sys.argv:\n"
            "    received = Path.cwd() / 'terminal-lines'\n"
            "    received.touch()\n"
            "    for line in sys.stdin:\n"
            "        with received.open('a', encoding='utf-8') as log:\n"
            "            log.write(line)\n"
            "        print('PRIVATE_OUTPUT', flush=True)\n"
            "elif '--version' in sys.argv:"
        ))
        payer = 'identity = "other-payer" if (home / "changed-payer").exists() else "fixture-payer"'
        rejected = "            elif method == 'turn/start':\n"
        if provider.count(payer) != 2 or provider.count(rejected) != 1:
            raise ValueError("The Codex fixture no longer exposes its payer and turn probes.")
        provider = provider.replace(
            payer,
            payer + "\n                if (home / 'fixture-payer-id').exists():\n"
                    "                    identity = (home / 'fixture-payer-id').read_text().strip()",
        ).replace(rejected, rejected + (
            "                if (home / 'reject-first-turn').exists():\n"
            "                    (home / 'reject-first-turn').unlink()\n"
            "                    with (home / 'rejected-turns.jsonl').open('a') as log:\n"
            "                        log.write(json.dumps({'id': request['id']}) + '\\n')\n"
            "                    await socket.send(json.dumps(dict(id=request['id'], error=dict(\n"
            "                        code=-32602, message='Fixture rejected the first turn before acceptance'))))\n"
            "                    continue\n"
        ))
    if os.name == "nt":
        executable = root / "codex.exe"
        provider_script = root / "codex-fixture.py"
        provider_script.write_text(provider, encoding="utf-8")
        if "--shared-process" in sys.argv[4:]:
            # The Windows guard verifies the PID that owns the native socket.
            # A generic launcher that spawns a listener in a child cannot satisfy it.
            source = Path(__file__).with_name("windows-codex")
            build = root / "fixture-build"
            shutil.copytree(source, build)
            subprocess.run(["dotnet", "build", str(build / "OfflineCodex.csproj"), "--source", str(build),
                            "--output", str(root / "bin"), "--nologo"], check=True, stdout=sys.stderr,
                           env={**os.environ, "DOTNET_CLI_TELEMETRY_OPTOUT": "1", "DOTNET_GENERATE_ASPNET_CERTIFICATE": "false",
                                "DOTNET_NOLOGO": "1"})
            for item in (root / "bin").glob("OfflineCodex.*"):
                shutil.copyfile(item, executable if item.suffix == ".exe" else root / item.name)
            (root / "python.txt").write_text(sys.executable, encoding="utf-8")
        else:
            shutil.copyfile(os.environ["CM_TEST_COMMAND_LAUNCHER"], executable)
        executable.with_name("codex.aixand-command.json").write_text(json.dumps({
            "root": str(root),
            "commands": {"codex": {
                "program": sys.executable,
                "args": ["-B", str(provider_script)],
            }},
        }), encoding="utf-8")
    else:
        executable = root / "codex"
        executable.write_text("#!" + sys.executable + "\n" + provider, encoding="utf-8")
        executable.chmod(0o700)
    return executable


executable = fixture.resolve(strict=True) if real_codex else write_fixture()
config = root / "provider.toml"
config.write_text(
    "[providers.codex]\nexecutable=" + json.dumps(str(executable))
    + "\nnative_home=" + json.dumps(str(root / "native")) + "\n"
)
if "--funded-openrouter" in sys.argv[4:]:
    with config.open("a", encoding="utf-8") as stream:
        stream.write("[providers.opencode]\nexecutable=" + json.dumps(os.environ["CONDUCTOR_NATIVE_OPENCODE_BINARY"])
                     + "\nnative_home=" + json.dumps(str(root / "native-opencode")) + "\n")
    worker = Manager("opencode", config=config, root=root / "agent-manager")
    worker.new_profile("funded")
if "--opencode-parent" in sys.argv[4:]:
    sys.path.insert(0, str(fixture.parent))
    from opencode_start import prepare

    with config.open("a", encoding="utf-8") as stream:
        stream.write("[providers.opencode]\nexecutable=" + json.dumps(os.environ["CONDUCTOR_NATIVE_OPENCODE_BINARY"])
                     + "\nnative_home=" + json.dumps(str(root / "native-opencode")) + "\n")
    controller = Manager("opencode", config=config, root=root / "agent-manager")
    for profile in ("peer", "alternate", "drift"):
        controller.new_profile("controller-" + profile)
        key = "separate-controller-key" if profile == "drift" else "shared-controller-key"
        asyncio.run(prepare(controller, workspace, "controller-" + profile, key))
manager = Manager("codex", config=config, root=root / "agent-manager")
manager.new_profile("work")
environment = manager.resolve_profile("work").environment_id
catalog = "--mcp-tool-inventory" in sys.argv[4:]
if catalog:
    from mcp_manager import Manager as McpManager

    marker = root / "catalog-generation"
    marker.write_text("first", encoding="utf-8")
    mcp_store = root / "mcp"
    catalog_manager = McpManager(mcp_store)
    catalog_manager.ensure_registered("catalog-fixture", {
        "command": sys.executable,
        "args": [str(Path(__file__).with_name("mcp-tool-catalog.py")), str(marker)],
    }, publisher_revision=1)
    inspected = catalog_manager.inspect_managed("catalog-fixture", "default", str(workspace), project=None, strict=True)
    catalog_name = next(iter(inspected["servers"].values()))["server_name"]
profiles = {}
if provider_start_rates:
    for profile, payer in (
        ("work", "fixture-payer"),
        ("peer", "fixture-payer"),
        ("alternate", "other-payer"),
        ("drift", "fixture-drift-payer"),
    ):
        if profile != "work":
            manager.new_profile(profile)
        home = manager.home(profile)
        (home / "fixture-payer-id").write_text(payer, encoding="utf-8")
        profiles[profile] = {
            "environmentId": manager.resolve_profile(profile).environment_id,
            "native": str(home),
        }
    manager.alias_profile("other-payer", profile="peer")
    profiles["aliasEnvironmentId"] = manager.resolve_profile("other-payer").environment_id
    for profile in ("work", "peer", "alternate", "drift"):
        budget = manager.budget(profile, refresh=True, cwd=workspace)
        if budget["status"] not in ("ok", "partial"):
            raise RuntimeError(f"The offline allowance probe failed for fixture profile {profile}.")
orchestration = root / "orchestration"


def cleanup():
    # A rejected or replaced assignment can lose its execution binding while
    # its standalone worker still owns a live connection in this fixture.
    home = orchestration / "conversations"
    if home.is_dir():
        launcher = StandaloneLauncher(home)
        pending = []
        for row in launcher.store.all("connection"):
            # A refused launch can persist its intent without a worker.
            runtime = (row.get("connection_ref") or {}).get("runtime_ref") or {}
            if runtime.get("owner") != "conversation-manager-standalone":
                continue
            result = asyncio.run(launcher.terminate(runtime, operation_id="cleanup:" + runtime["id"]))
            if not (result.get("result") or {}).get("stopped"):
                pending.append(runtime["id"])
        if pending:
            raise RuntimeError(f"Fixture workers did not stop: {pending}")
    if "--shared-process" in sys.argv[4:]:
        from conversation_manager import AgentEnvironments
        from conversation_manager.shared_codex import live, owner_state, pool_directory

        agents = AgentEnvironments("codex", config=config, root=root / "agent-manager")
        pool = pool_directory(
            orchestration / "conversations", agents.prepare_native(environment), workspace
        )
        state = owner_state(pool)
        if live(state):
            if os.name == "nt":
                from conversation_manager.windows_codex_socket import request_graceful_shutdown
                provider = state["native_provider"]
                asyncio.run(request_graceful_shutdown(pool / (state["epoch"] + ".up"),
                    expected_pid=provider["pid"], expected_start=provider["start_ticks"]))
            else:
                os.kill(state["pid"], signal.SIGTERM)
            deadline = time.monotonic() + 10
            while live(owner_state(pool)) and time.monotonic() < deadline:
                time.sleep(.05)
            if live(owner_state(pool)):
                raise RuntimeError("The disposable shared Codex owner did not stop.")


codex_home = manager.home("work")
with model_server(root, codex_home, hold=root / "hold-catalog-turn" if catalog else None,
                  background=background, agent_capacity="--agent-capacity" in sys.argv[4:], token_breakdown=True,
                  child_question="--child-question" in sys.argv[4:],
                  assignment_question="--assignment-question" in sys.argv[4:],
                  assignment_mcp="--assignment-mcp" in sys.argv[4:]) if real_codex else nullcontext(os.environ.copy()) as env:
    if "--funded-openrouter" in sys.argv[4:]:
        from delegated_openrouter import serve

        serve(root, env)
        environment = worker.resolve_profile("funded").environment_id
    if real_codex and "--offline-companion" in sys.argv[4:]:
        settings = codex_home / "config.toml"
        settings.write_text('model = "gpt-5.4"\n' + settings.read_text(encoding="utf-8"), encoding="utf-8")
    if real_codex and "--short-thread-unload" in sys.argv[4:]:
        settings = codex_home / "config.toml"
        settings.write_text("thread_unload_delay_secs = 1\n" + settings.read_text(encoding="utf-8"), encoding="utf-8")
    if os.environ.get("CONVERSATION_MANAGER_RUNTIME_CAPABILITIES") == "1":
        env["CONVERSATION_MANAGER_RUNTIME_CAPABILITIES"] = "1"
    if real_codex and "--shared-process" in sys.argv[4:] and (root / "payer-owner.json").is_file():
        env["SUITE_CONDUCTOR_SENTINEL_PAYER_CONFIG"] = str(root / "payer-owner.json")
    if (real_codex and delegation) or work_delegation:
        from urllib.parse import urlsplit
        carrier = urlsplit(os.environ["CARRIER_URL"])
        if (carrier.scheme != "http" or carrier.hostname != "127.0.0.1"
                or Path(os.environ["CARRIER_DATABASE"]).resolve() != root.resolve() / "carrier.sqlite3"):
            raise ValueError("Native delegation requires the private loopback Carrier fixture.")
        env.update(CARRIER_URL=os.environ["CARRIER_URL"], CARRIER_DATABASE=os.environ["CARRIER_DATABASE"])
        if "--funded-native" in sys.argv[4:]:
            env["SUITE_CONDUCTOR_SENTINEL_PAYER_CONFIG"] = str(root / "fixture-payer.json")
    if real_codex and os.name == "nt" and (delegation or catalog):
        # Both routes launch a child whose workspace-write receipt must match its grant.
        with (codex_home / "config.toml").open("a", encoding="utf-8") as stream:
            stream.write("\n[windows]\nsandbox = \"unelevated\"\n")
    env["PYTHONPATH"] = os.pathsep.join(
        filter(None, [str(suite / "mcps/orchestration/src"), env.get("PYTHONPATH")])
    )
    job = None
    # An uncertain launch can leave a native process without a confirmed binding.
    # Own the entire fixture process tree so these workers cannot outlive the test.
    owned_windows_tree = (real_codex or provider_start_rates or "--shared-process" in sys.argv[4:]) and os.name == "nt"
    host = subprocess.Popen(
        [
            sys.executable, "-c",
            # An editable install can put another Suite checkout ahead of PYTHONPATH.
            "import runpy\nimport sys\nsys.path.insert(0, sys.argv.pop(1))\n"
            "runpy.run_module('orchestration_mcp', run_name='__main__', alter_sys=True)",
            str(suite / "mcps/orchestration/src"), "host", "--suite", "off",
            "--home", str(orchestration), "--manager-home", str(root / "agent-manager"),
            "--config", str(config), "--groups",
            "shared,agents,conversations,queues" + (",tasks" if delegation else ""),
        ], stdout=sys.stderr, env=env,
        creationflags=subprocess.CREATE_NO_WINDOW | CREATE_SUSPENDED if owned_windows_tree else 0,
    )
    try:
        if owned_windows_tree:
            from conversation_manager.windows_job import ProcessJob, resume_process

            job = ProcessJob(host.pid)
            resume_process(host.pid)
        descriptor = orchestration / "connection.json"
        deadline = time.monotonic() + 10
        while not descriptor.is_file() and host.poll() is None and time.monotonic() < deadline:
            time.sleep(.05)
        if not descriptor.is_file():
            raise SystemExit("The private orchestration owner failed to start.")
        print(json.dumps({
            "descriptor": str(descriptor),
            "workspace": str(workspace),
            "environmentId": environment,
            **({"codexEnvironmentId": manager.resolve_profile("work").environment_id}
               if "--funded-openrouter" in sys.argv[4:] else {}),
            "native": str(codex_home),
            **({"offlineEnvironment": {name: value for name, value in env.items()
                                       if name.upper() not in {"SUITE_CONDUCTOR_SENTINEL_SHARED_PROCESS_CONFIG",
                                                               "SUITE_CONDUCTOR_SENTINEL_PAYER_CONFIG"}}}
               if real_codex and (delegation or "--offline-companion" in sys.argv[4:]) else {}),
            **({"profiles": profiles} if provider_start_rates else {}),
            **({"mcpStore": str(mcp_store), "catalogGeneration": str(marker), "mcpServer": catalog_name} if catalog else {}),
        }), flush=True)
        sys.stdin.read()
    finally:
        try:
            if host.poll() is None:
                host.terminate()
            host.wait(timeout=10)
            if job is None or (not real_codex and "--shared-process" in sys.argv[4:]):
                cleanup()
        finally:
            if job is not None:
                try:
                    job.terminate()
                finally:
                    job.close()
