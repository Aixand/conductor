"""Run the Suite Chat entry point against the isolated managed conversation fixture."""

import asyncio
from contextlib import AsyncExitStack, asynccontextmanager
import http.client
import json
import os
from pathlib import Path
import sqlite3
import time
import sys
from threading import Thread
from types import SimpleNamespace
from uuid import uuid4


root, suite = (Path(value).resolve() for value in sys.argv[1:3])
sys.path[:0] = [
    str(suite / "apps/server/agent-bridge"),
    str(suite / "apps/server/shared"),
    str(suite / "mcps/orchestration/src"),
    str(suite / "services/connect"),
]

from agent_manager import Client, Manager
from application.chats import SuiteChats
from application.services import conductor_conversation
from conversation_manager import ConversationClient, ConversationError, StandaloneLauncher
from orchestration_mcp.errors import OrchestrationError
from orchestration_mcp.executions import ExecutionServices


execution_home = root / "embedded-executions"
paired_state = root / "companion"
companion_config = os.environ.pop("AIXAND_CONNECT_SENTINEL_PAYER_CONFIG", None)
project_config = os.environ.pop("AIXAND_CONNECT_SENTINEL_PROJECT_PAYER_CONFIG", None)


async def cleanup():
    # This isolated owner may have started a process before native access was
    # confirmed. Such a process has a connection but no execution binding.
    home = execution_home / "conversations"
    if not home.is_dir():
        return
    launcher = StandaloneLauncher(home)
    for row in launcher.store.all("connection"):
        runtime = row["connection_ref"]["runtime_ref"]
        if runtime.get("owner") != "conversation-manager-standalone":
            continue
        receipt = await launcher.terminate(runtime, operation_id="cleanup:" + runtime["id"])
        if not (receipt.get("result") or {}).get("stopped"):
            raise RuntimeError("The private Suite fixture worker did not stop")


async def cleanup_companion():
    for path in (paired_state / "managed-chats").glob("*.json"):
        row = json.loads(path.read_text())
        home = paired_state / "managed-chats" / "conversations" / row["id"]
        reference = row.get("sessionRef")
        if reference is None and row["status"] == "creating":
            try:
                receipt = await ConversationClient(home).operation("connect-create:" + row["id"])
                reference = (receipt.get("result") or {}).get("conversation_ref")
            except ConversationError as error:
                if error.code != "not_found":
                    raise
        if reference:
            runtime = reference["recovery"]["connection_ref"]["runtime_ref"]
            await StandaloneLauncher(home).terminate(runtime, operation_id="cleanup:" + runtime["id"])


def terminal_worker():
    """Seed a real PTY only in the temporary OpenCode fixture worker."""
    import conversation_manager
    import shutil
    import subprocess
    import venv

    directory = root / "terminal-worker"
    binary = directory / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
    if binary.exists():
        return str(binary)
    venv.EnvBuilder(symlinks=os.name != "nt", with_pip=False).create(directory)
    # Interpreter probes must not inherit the live bridge input stream.
    def probe(executable, script):
        return subprocess.check_output(
            [str(executable), "-I", "-B", "-c", script], text=True,
            stdin=subprocess.DEVNULL, stderr=subprocess.PIPE, timeout=20,
        )

    site = Path(probe(binary, "import sysconfig; print(sysconfig.get_path('purelib'))").strip())
    site.mkdir(parents=True, exist_ok=True)
    dependencies = probe(sys.executable, "import sys; print('\\n'.join(sys.path))")
    (site / "fixture.pth").write_text(dependencies, encoding="utf-8")
    package = site / "conversation_manager"
    shutil.copytree(Path(conversation_manager.__file__).parent, package, ignore=shutil.ignore_patterns("__pycache__"))
    (package / "worker.py").rename(package / "original_worker.py")
    shutil.copyfile(Path(__file__).with_name("terminal_worker.py"), package / "worker.py")
    return str(binary)


@asynccontextmanager
async def companion(chats, config, manager_home):
    from agent_manager import Manager
    from aixand_connect.companion import Receiver, Server
    from aixand_connect.service import Connect

    os.environ.update(AGENT_MANAGER_HOME=str(manager_home), AGENT_MANAGER_CONFIG=str(config))
    workspace = root / "workspace"
    if companion_config is not None:
        os.environ["AIXAND_CONNECT_SENTINEL_PAYER_CONFIG"] = companion_config
    if project_config is not None:
        os.environ["AIXAND_CONNECT_SENTINEL_PROJECT_PAYER_CONFIG"] = project_config
    manager_python = terminal_worker() if (root / "seed-terminal").exists() else sys.executable
    receiver = Receiver(paired_state, root / "received", project_roots=[workspace], manager_python=manager_python,
                        codex_executable=os.environ.get("CONDUCTOR_FIXTURE_COMPANION_CODEX") or (os.environ["CONDUCTOR_NATIVE_CODEX_BINARY"] if (root / "catalog-generation").exists()
                                          else str(root / ("codex.exe" if os.name == "nt" else "codex"))))
    if companion_config is not None or project_config is not None:
        if any(k in os.environ for k in ("AIXAND_CONNECT_SENTINEL_PAYER_CONFIG", "AIXAND_CONNECT_SENTINEL_PROJECT_PAYER_CONFIG")):
            raise AssertionError("The companion did not capture its private payer configuration")
        # Load this checkout in the isolated Manager interpreter.
        environment = receiver.managers.environment

        def companion_environment():
            env = environment()
            env["PYTHONPATH"] = os.pathsep.join([str(suite / "mcps/orchestration/src"), env.get("PYTHONPATH", "")])
            return env

        receiver.managers.environment = companion_environment
    server = Server(("127.0.0.1", 0), receiver)
    worker = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02})
    worker.start()

    class FixtureConnect(Connect):
        generation = None
        applied = False
        drop_send = False
        usage_reads = 0
        change_usage = False
        change_catalog = False
        change_payer = False
        reduce_project_budget = False

        async def remote_request(self, key, path, body=None, **options):
            if (isinstance(body, dict) and body.get("method") == "dispatch_send"
                    and body["args"].get("text") == "Check project status."):
                with (workspace / "project-deliveries").open("a", encoding="utf-8", newline="\n") as log:
                    log.write(body["args"]["operationId"] + "\n")
            start = isinstance(body, dict) and body.get("method") == "dispatch_create"
            resume = isinstance(body, dict) and body.get("method") == "resume"
            if (start or resume) and "maxBackgroundAgents" in body["args"]:
                args = body["args"]
                for change in ({}, {"maxBackgroundAgents": int(args["maxBackgroundAgents"] == 0)}):
                    modified = {k: v for k, v in args.items() if k != "maxBackgroundAgents"}
                    if resume and not change and "requireCodexAccess" not in args:
                        modified.pop("environmentId", None)
                    refused = await super().remote_request(key, path, {**body, "args": {**modified, **change}}, **options)
                    if refused.get("code") != "unauthorized":
                        raise AssertionError("The companion accepted a changed or missing agent ceiling")
            if resume and "requireCodexAccess" in body["args"]:
                for change in ({"requireCodexAccess": "full-access"}, {"environmentId": "other"}, {}):
                    modified = {k: v for k, v in body["args"].items() if change or k not in ("environmentId", "requireCodexAccess", "maxBackgroundAgents")}
                    refused = await super().remote_request(key, path, {**body, "args": {**modified, **change}}, **options)
                    if refused.get("code") != "unauthorized":
                        raise AssertionError("The companion accepted an unverified access binding")
            if (resume and os.environ.get("CONDUCTOR_FIXTURE_PROBE_RESUME") == "1"
                    and os.environ.get("CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS")):
                if "expectedQuota" not in body["args"]:
                    raise AssertionError("The reviewed resume did not supply quota evidence")
                stripped = {k: v for k, v in body["args"].items() if k != "expectedQuota"}
                rejected = await super().remote_request(key, path, {**body, "args": stripped}, **options)
                if rejected.get("code") != "unauthorized":
                    raise AssertionError("The companion accepted a resume without its reviewed proof")
            if start and "requireCodexAccess" in body["args"]:
                for override in ({}, {"requireCodexAccess": "full-access"}):
                    changed = {k: v for k, v in body["args"].items() if k != "requireCodexAccess"}
                    rejected = await super().remote_request(key, path, {**body, "args": {**changed, **override}}, **options)
                    if rejected.get("code") != "unauthorized":
                        raise AssertionError("The companion accepted a changed or missing Codex access pin")
            if start and "expectedStartRoute" in body["args"]:
                stripped = {**body, "args": {field: value for field, value in body["args"].items()
                                             if field != "expectedStartRoute"}}
                rejected = await super().remote_request(key, path, stripped, **options)
                if rejected.get("code") != "unauthorized":
                    raise AssertionError("The companion admitted a dispatch without its prepared provider proof")
            if ((start or isinstance(body, dict) and body.get("method") == "dispatch_queue")
                    and os.environ.get("CONDUCTOR_FIXTURE_DROP_OPENROUTER_CAP") in ("1", "after-read")):
                drop = os.environ["CONDUCTOR_FIXTURE_DROP_OPENROUTER_CAP"]
                (workspace / ("spend-after-read" if drop == "after-read" else "remaining")).write_text("1")
            if start and os.environ.get("CONDUCTOR_FIXTURE_REFRESH_COMPANION_PAYER") == "1":
                manager = Manager("codex", config=config, root=manager_home)
                profile = "drift"
                (manager.home(profile) / "fixture-payer-id").write_text("changed-companion-payer", encoding="utf-8")
                await asyncio.to_thread(manager.budget, profile, refresh=True, cwd=workspace)
            if start and os.environ.get("CONDUCTOR_FIXTURE_LOSE_COMPANION_HANDOFF") == "1":
                raise http.client.RemoteDisconnected("The fixture lost the companion request before dispatch")
            args = body.get("args", {}) if isinstance(body, dict) else {}
            if os.environ.get("CONDUCTOR_FIXTURE_ROUTER_QUEUE") == "1" and isinstance(body, dict):
                if body["method"] == "queue_message":
                    if (os.environ.get("CONDUCTOR_SENTINEL_MCP_TOOL_INVENTORY") == "1"
                            and args.get("requiredTurnEvidence") != "mcp_inventory_and_quota"):
                        raise AssertionError("The paired OpenCode queue did not retain both checks")
                    # Send valid wire shapes so the companion's own restrictions are exercised.
                    for change in ({"mode": "next_tool_completion", "requiredTurnEvidence": None},
                                   {"admissionScope": None, "queuePolicy": None, "requiredTurnEvidence": None}):
                        stripped = {k: v for k, v in {**args, **change}.items() if v is not None}
                        rejected = await super().remote_request(key, path, {**body, "args": stripped}, **options)
                        if rejected.get("code") not in ("unsupported", "unauthorized"):
                            raise AssertionError("The companion accepted an unguarded OpenCode queue")
                if body["method"] == "dispatch_queue":
                    stripped = {k: v for k, v in args.items() if k != "expectedQuota"}
                    rejected = await super().remote_request(key, path, {**body, "args": stripped}, **options)
                    if rejected.get("code") != "quota_evidence_changed":
                        raise AssertionError("The companion lost its OpenRouter queue evidence requirement")
                    if os.environ.get("CONDUCTOR_SENTINEL_MCP_TOOL_INVENTORY") == "1":
                        stripped = {k: v for k, v in args.items() if k != "expectedMcpInventory"}
                        rejected = await super().remote_request(key, path, {**body, "args": stripped}, **options)
                        if rejected.get("code") != "mcp_inventory_unavailable":
                            raise AssertionError("The companion lost its OpenCode MCP inventory requirement")
            if isinstance(body, dict) and body.get("method") == "dispatch_queue" and "projectSteering" in args:
                proof = args["projectSteering"]
                parent = "turn-" + "b" * 64
                digest = "sha256:" + "f" * 64
                for change in (
                    {"projectSteering": dict(proof, parent_owner_operation_id=parent, owner_attempt_id="suite-send:" + parent)},
                    {"projectSteering": dict(proof, tools_digest=digest),
                     "toolCompletion": dict(args["toolCompletion"], tools_digest=digest)},
                    {"expectedRevision": args["expectedRevision"] + 1},
                ):
                    refused = await super().remote_request(key, path, {**body, "args": {**args, **change}}, **options)
                    if refused.get("code") != "queue_changed":
                        raise AssertionError("The companion accepted changed tool guidance evidence")
            if isinstance(body, dict) and body.get("method") == "dispatch_project_steer":
                if args.get("expectedModel") != "fixture-model":
                    raise AssertionError("The relay lost the reviewed project steering model")
                age = os.environ.get("CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS")
                if age:
                    if args.get("expectedQuota", {}).get("max_age_seconds") != int(age):
                        raise AssertionError("The relay omitted the live project steering allowance")
                    for evidence in (None, dict(args["expectedQuota"], max_age_seconds=int(age) + 1)):
                        changed = {k: v for k, v in args.items() if k != "expectedQuota"}
                        if evidence:
                            changed["expectedQuota"] = evidence
                        rejected = await super().remote_request(key, path, {**body, "args": changed}, **options)
                        if rejected.get("code") != "quota_evidence_changed":
                            raise AssertionError("The companion accepted a missing or weaker steering allowance")
                parent = "turn-" + "b" * 64
                changed = {**args, "projectSteering": dict(turn_id=args["turnId"], parent_owner_operation_id=parent,
                                                            owner_attempt_id="suite-send:" + parent)}
                rejected = await super().remote_request(key, path, {**body, "args": changed}, **options)
                if rejected.get("code") != "turn_changed":
                    raise AssertionError("The companion accepted another project steering parent")
            if "projectPayer" in args:
                if "projectEstimateSource" in args:
                    missing = {k: v for k, v in args.items() if k != "projectEstimateSource"}
                    rejected = await super().remote_request(key, path, {**body, "args": missing}, **options)
                    if rejected.get("code") != "configuration":
                        raise AssertionError("The companion lost its enrolled project estimate source")
                stripped = {k: v for k, v in args.items() if k not in ("projectPayer", "projectEstimateSource")}
                rejected = await super().remote_request(key, path, {**body, "args": stripped}, **options)
                if rejected.get("code") != "unauthorized":
                    raise AssertionError("The companion accepted a project dispatch without the reserved payer")
                if self.reduce_project_budget:
                    process = await asyncio.create_subprocess_exec(
                        os.environ["CONDUCTOR_SENTINEL_FIXTURE_PYTHON"], "-c",
                        "import sys; from sentinel import Sentinel; "
                        "Sentinel(sys.argv[1]).set_daily_token_budget('fixture-project',39)",
                        str(root / "sentinel.sqlite3"),
                    )
                    if await process.wait():
                        raise AssertionError("Failed to change the project budget before companion dispatch")
            if "chatThread" in args and os.environ.get("CONDUCTOR_FIXTURE_PROBE_CHAT_METER") == "1":
                age = os.environ.get("CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS")
                if (body["method"] == "steer_turn" and age
                        and args.get("expectedQuota", {}).get("max_age_seconds") != int(age)):
                    raise AssertionError("The relay omitted the live paired Chat steering allowance")
                stripped = {k: v for k, v in args.items() if k not in ("chatThread", "chatSteering", "chatPayer")}
                if body["method"] in ("steer_turn", "dispatch_queue"):
                    # Simulate the legacy unmetered protocol, including its UUID operation format.
                    stripped["operationId"] = str(uuid4())
                rejected = await super().remote_request(key, path, {**body, "args": stripped}, **options)
                if rejected.get("code") != "unauthorized":
                    raise AssertionError("The paired worker failed to require a metered delivery")
                if "chatPayer" in args:
                    stripped = {k: v for k, v in args.items() if k != "chatPayer"}
                    rejected = await super().remote_request(key, path, {**body, "args": stripped}, **options)
                    if rejected.get("code") != "unauthorized":
                        raise AssertionError("The companion accepted metering without an enrolled payer")
                    changed = {**args, "chatPayer": {**args["chatPayer"], "scope": "0" * 64}}
                    rejected = await super().remote_request(key, path, {**body, "args": changed}, **options)
                    if rejected.get("code") != "unauthorized":
                        raise AssertionError("The companion accepted a different Chat scope")
                changed = {**args, "chatThread": "different-thread"}
                if "chatPayer" in args:
                    changed["chatPayer"] = {**args["chatPayer"], "native_thread_id": changed["chatThread"]}
                rejected = await super().remote_request(key, path, {**body, "args": changed}, **options)
                if rejected.get("code") != "native_thread_changed":
                    raise AssertionError("The paired worker failed to require the exact native thread")
                if "chatSteering" in args:
                    changed = {**args, "chatSteering": {**args["chatSteering"], "owner_attempt_id": "another"}}
                    rejected = await super().remote_request(key, path, {**body, "args": changed}, **options)
                    if rejected.get("code") != "turn_changed":
                        raise AssertionError("The companion accepted another turn's steering proof")
            if (self.generation and not self.applied and "expectedMcpInventory" in args
                    and body["method"] == "dispatch_queue"):
                stripped = {**body, "args": {k: v for k, v in args.items() if k != "expectedMcpInventory"}}
                rejected = await super().remote_request(key, path, stripped, **options)
                if rejected.get("code") != "mcp_inventory_unavailable":
                    raise AssertionError("The companion lost its retained queue evidence requirement")
            if self.generation and not self.applied and "expectedMcpInventory" in args:
                (root / "catalog-generation").write_text(self.generation, encoding="utf-8")
                query = {"method": "inspect_mcp_turn_inventory",
                         "args": {field: args[field] for field in ("sessionId", "cwd")}}
                async with asyncio.timeout(20):
                    while True:
                        current = await super().remote_request(key, path, query, **{**options, "mutation": False})
                        if current["result"]["digest"] != args["expectedMcpInventory"]:
                            break
                        await asyncio.sleep(.05)
                self.applied = True
            if self.change_catalog and "expectedMcpInventory" in args and body["method"] in ("dispatch_send", "dispatch_queue"):
                home = Manager("codex", config=config, root=manager_home).home("work")
                catalog_path = home / "fixture-catalog.json"
                catalog = json.loads(catalog_path.read_text())
                catalog[0]["tools"]["read"]["inputSchema"]["required"] = ["uri"]
                catalog_path.write_text(json.dumps(catalog))
                self.applied = True
            if self.change_payer and "expectedQuota" in args and body["method"] in ("create", "dispatch_send", "dispatch_queue"):
                home = Manager("codex", config=config, root=manager_home).home("work")
                (home / "changed-payer").touch()
                self.applied = True
            stop = isinstance(body, dict) and body.get("method") in ("dispatch_background_stop", "dispatch_project_background_stop")
            if stop and os.environ.get("CONDUCTOR_FIXTURE_CHANGED_BACKGROUND") == "1":
                home = Manager("codex", config=config, root=manager_home).home("work")
                source = home / "background-fixture.json"
                source.write_text(json.dumps({**json.loads(source.read_text()), "item": "replacement"}))
            result = await super().remote_request(key, path, body, **options)
            if (isinstance(body, dict) and body.get("method") == "inspect_create"
                    and os.environ.get("CONDUCTOR_FIXTURE_STRIP_PROJECT_SNAPSHOT") == "1"):
                result["result"].pop("projectResourceSnapshot", None)
            if stop and self.drop_send and (result.get("result") or {}).get("terminated") is True:
                raise http.client.RemoteDisconnected("Lost the confirmed project stop response")
            if stop and self.drop_send and (result.get("result") or {}).get("receipt", {}).get("terminated") is True:
                raise http.client.RemoteDisconnected("Lost the confirmed stop response")
            if (isinstance(body, dict) and body.get("method") == "inspect_background_binding"
                    and os.environ.get("CONDUCTOR_FIXTURE_CHANGED_BACKGROUND") == "1"):
                result["result"]["binding"] = "sha256:" + "0" * 64
            if (isinstance(body, dict) and body.get("method") == os.environ.get("CONDUCTOR_FIXTURE_STRIP_ACCESS")
                    and result.get("result")):
                proof = result["result"]
                if body["method"] == "resume":
                    proof = proof["result"]
                if os.environ.get("CONDUCTOR_FIXTURE_STRIP_LIMIT") == "1":
                    if proof.pop("maxBackgroundAgents", None) is None:
                        raise AssertionError("Expected a companion agent limit")
                elif proof.pop("requireCodexAccess", None) is None:
                    raise AssertionError("Expected a pinned companion receipt")
            if isinstance(body, dict) and body.get("method") in ("inspect_chat_continuations", "inspect_chat_successor"):
                view = json.dumps(result)
                if any(text in view for text in ('"final_text"', '"text"', '"recovery"', '"session_ref"', 'metered:')):
                    raise AssertionError("Chat continuation usage returned private content")
                if self.change_usage and body["method"] == "inspect_chat_successor" and "input_tokens" in result["result"]:
                    result["result"]["input_tokens"] += 1
                    self.applied = True
            if isinstance(body, dict) and body.get("method") == "inspect_project_successor":
                if any(token in json.dumps(result) for token in ('"final_text"', '"text"', '"recovery"', 'metered:')):
                    raise AssertionError("A project continuation returned private content")
                if self.change_usage and (result.get("result") or {}).get("native_thread_id"):
                    proof = result["result"]
                    if "queue" in proof:
                        proof["queue"]["revision"] += 1
                    else:
                        proof["root_native_turn_id"] = "another-root"
                    self.applied = True
            if isinstance(body, dict) and body.get("method") == "inspect_project_turn_usage":
                self.usage_reads += 1
            if self.change_usage and body.get("method") == "inspect_project_turn_usage":
                proof = result["result"]
                if "delivery" in proof:
                    if "text" in proof["delivery"]["item"] or "final_text" in proof["delivery"]["turn_result"]:
                        raise AssertionError("The project meter received queued message content")
                    proof["delivery"]["item"]["revision"] += 1
                else:
                    proof["turnResult"]["metered_usage"]["native_thread_id"] = "different-project-thread"
                self.applied = True
            if (self.change_usage and body.get("method") == "operation"
                    and args.get("operationId", "").startswith("suite-steer:")):
                result["result"]["result"]["turn_id"] = "substituted"
                self.applied = True
            if self.drop_send and body.get("method") == "dispatch_project_steer" and result["result"]["status"] == "completed":
                self.drop_send = False
                raise http.client.RemoteDisconnected("The fixture dropped the project steering reply")
            if (self.change_usage and body.get("method") == "operation"
                    and args.get("operationId", "").startswith("suite-project-stop:")):
                result["result"]["revision"] = "sha256:" + "0" * 64
                self.applied = True
            if (self.change_usage and body.get("method") == "operation"
                    and args.get("operationId", "").startswith("suite-close:")):
                result["result"]["result"]["conversation_id"] = str(uuid4())
                self.applied = True
            if self.drop_send and body.get("method") == "dispatch_project_close" and result["result"]["status"] in ("accepted", "completed"):
                self.drop_send = False
                raise http.client.RemoteDisconnected("The fixture dropped the project close reply")
            if self.drop_send and body.get("method") == "dispatch_project_interrupt" and result["result"]["status"] in ("accepted", "completed"):
                self.drop_send = False
                raise http.client.RemoteDisconnected("The fixture dropped the project interrupt reply")
            if (self.drop_send and body.get("method") in ("queue_message", "dispatch_queue")
                    and result["result"]["status"] in ("completed", "accepted")):
                self.drop_send = False
                raise http.client.RemoteDisconnected("The fixture lost the accepted queue reply")
            if self.drop_send and body.get("method") == "dispatch_send" and result["result"]["status"] == "accepted":
                self.drop_send = False
                raise http.client.RemoteDisconnected("The fixture dropped the accepted project send reply")
            if resume and os.environ.get("CONDUCTOR_FIXTURE_DROP_COMPANION_START_REPLY") == "1":
                receipt = result.get("result") or {}
                if receipt.get("status") == "completed" or receipt.get("provider_start") == "unsubmitted":
                    raise http.client.RemoteDisconnected("The fixture dropped the companion resume reply")
            if start and os.environ.get("CONDUCTOR_FIXTURE_DROP_COMPANION_START_REPLY") == "1":
                startup = result.get("result") or {}
                if startup.get("status") == "ready" or (
                        startup.get("status") == "failed"
                        and (startup.get("startupFailure") or {}).get("provider_start") == "unsubmitted"):
                    raise http.client.RemoteDisconnected("The fixture dropped the companion startup reply")
            return result

    devices = FixtureConnect(chats.db, chats.output, chats.get, allow_loopback=True,
                            peers_fetch=lambda *_: [{"id": "fixture-companion", "ip": "127.0.0.1", "connected": True}])
    chats.device_connections = devices
    try:
        existing = devices.devices()
        if existing:
            # A restarted fixture listener uses a fresh loopback port under the same paired identity.
            device = {**existing[0], "port": server.server_port}
            devices.save_device(device)
        else:
            await devices.configure({"apiUrl": "https://api.netbird.io/api", "token": "fixture-local-only"})
            device = await devices.pair({"peerId": "fixture-companion", "key": str(uuid4()), "name": "Fixture companion",
                                         "port": server.server_port, "code": receiver.pairing_code()})
        yield device
    finally:
        await asyncio.to_thread(server.shutdown)
        worker.join()
        server.server_close()
        receiver.close()


def change_catalog_at_handoff(executions, conversation, generation):
    execute = executions.execute

    async def change(name, args, **options):
        original = args.get("expected_mcp_inventory")
        if original and args.get("conversation_id") == conversation and not change.applied:
            (root / "catalog-generation").write_text(generation, encoding="utf-8")
            async with asyncio.timeout(18):
                while True:
                    current = await execute(conductor_conversation.MCP_TURN_INVENTORY, {"conversation_id": conversation},
                                            enabled_modes={"conversations"})
                    if current["digest"] != original:
                        break
                    await asyncio.sleep(.05)
            change.applied = True
        return await execute(name, args, **options)

    change.applied = False
    if generation is not None:
        executions.execute = change
    return change


async def run(operation, arguments):
    if operation == "cleanup":
        await cleanup()
        return {}
    if operation == "paired-cleanup":
        await cleanup_companion()
        return {}
    background_calls = ("chat-background", "chat-background-agent", "chat-background-process", "chat-background-stop")
    catalog_calls = (*background_calls, "supervised-delivery", "chat-answer", "chat-backend-resume", "queue-restore", "paired-restart", "meter-restore", "chat-send", "chat-command", "chat-config-set", "chat-queue", "chat-queue-edit", "chat-open", "catalog-observe", "catalog-sweep",
                     "catalog-captured-sweep")
    if operation not in (*catalog_calls, "chat-delegation", "chat-create", "chat-create-status", "captured-tool", "command-create", "command-tick", "command-queue", "command-steer", "command-follow-up",
                          "paired-create", "paired-status", "project-relay", "suite-project-create", "suite-project-remove",
                          "suite-tools-revoke", "chat-payer"):
        raise ValueError("Unknown Suite Chat fixture operation")

    operator = os.environ.pop("CONDUCTOR_SENTINEL_TURN_PAYER_OPERATOR_TOKEN", None)
    conductor_conversation.capture_policy_credential()
    if any(key in os.environ for key in ("SUITE_CONDUCTOR_SENTINEL_PAYER_CONFIG",
                                         "SUITE_CONDUCTOR_SENTINEL_TURN_PROJECTS")):
        raise AssertionError("The private dispatcher configuration escaped credential capture")
    if os.environ.get("CONDUCTOR_FIXTURE_REDUCE_CHAT_BUDGET") == "1":
        original = conductor_conversation.run_cli

        async def reduce_at_handoff(action, payload, environment, mutation, dispatch, fd_name, **options):
            async def reduce(request):
                if request.get("name") == "dispatch" and request["args"].get("expectedTurnPayer"):
                    process = await asyncio.create_subprocess_exec(
                        os.environ["CONDUCTOR_SENTINEL_FIXTURE_PYTHON"], "-c",
                        "import sys; from sentinel import Sentinel; "
                        "Sentinel(sys.argv[1]).set_daily_token_budget('fixture-project',39)",
                        str(root / "sentinel.sqlite3"),
                    )
                    if await process.wait():
                        raise AssertionError("Failed to change the budget before payer dispatch")
                return await dispatch(request)
            return await original(action, payload, environment, mutation, reduce, fd_name, **options)

        conductor_conversation.run_cli = reduce_at_handoff
    if os.environ.get("CONDUCTOR_FIXTURE_DRIFT_CHAT_INSTRUCTIONS") == "1":
        original_cli = conductor_conversation.run_cli

        async def drift_at_read(action, payload, environment, mutation, dispatch, fd_name, **options):
            async def drift(request):
                receipt = await dispatch(request)
                if request.get("name") == conductor_conversation.MCP_TURN_INVENTORY:
                    receipt["runtime_capabilities"]["instruction_digest"] = "sha256:" + "1" * 64
                return receipt
            return await original_cli(action, payload, environment, mutation, drift, fd_name, **options)

        conductor_conversation.run_cli = drift_at_read
    drop_request = os.environ.get("CONDUCTOR_FIXTURE_DROP_SUITE_CHAT_REQUEST") == "1"
    substitute = os.environ.get("CONDUCTOR_FIXTURE_SUBSTITUTE_CONTINUATION_RECEIPT") == "1"
    if drop_request or substitute or os.environ.get("CONDUCTOR_FIXTURE_DROP_SUITE_START_REPLY") == "1":
        run_cli = conductor_conversation.run_cli

        async def lose_reply(action, payload, environment, mutation, dispatch, fd_name, **options):
            async def dispatch_once(request):
                if drop_request and request.get("name") == "dispatch" and request["args"].get("expectedNativeThread"):
                    raise ConversationError("host_unavailable", "The fixture dropped the metered request.", uncertain=True)
                receipt = await dispatch(request)
                if substitute and request.get("name", request.get("method")) == "lookup":
                    if receipt.get("resume_target_id"):
                        receipt["resume_target_id"] = "unrelated-conversation"
                    elif receipt.get("fork_parent_id"):
                        receipt.pop("conversation_id")
                        receipt["provider_start_execution"] = "unrelated-delegation"
                    return receipt
                if not substitute and request.get("name") == "dispatch" and receipt["status"] == "completed":
                    raise ConversationError("host_unavailable", "The fixture dropped the accepted startup reply.",
                                            uncertain=True)
                return receipt

            return await run_cli(action, payload, environment, mutation,
                                 dispatch_once if action == "suite-operation" else dispatch, fd_name, **options)

        conductor_conversation.run_cli = lose_reply
    config = root / "provider.toml"
    manager_home = root / "agent-manager"
    runtime_home = root / "embedded-runtime"
    adapter = SimpleNamespace(
        clients={name: Client(name, config=config, root=manager_home, runtime=object())
                 for name in ("codex", "opencode") if name == "codex" or arguments.get("provider") == name},
        cwd=str(root / "workspace"),
        runtime=SimpleNamespace(connection_options={"home": str(runtime_home)}),
    )
    executions = ExecutionServices(
        execution_home, config=config, manager_home=manager_home, runtime_home=runtime_home,
    )
    chats = SuiteChats(
        adapter, output=lambda _: None, state_path=root / "embedded-chats.sqlite3", executions=executions,
    )
    if operation != "queue-restore" and (operation in catalog_calls or os.environ.get("CONDUCTOR_FIXTURE_QUEUE_SWEEPS") == "manual"):
        chats.conversation_queues.start = lambda: None  # Drive retained releases explicitly.
    stack = AsyncExitStack()
    try:
        if os.environ.get("CONDUCTOR_FIXTURE_DROP_PAYER_APPLY") == "1":
            def lost(*args):
                raise ConversationError("unavailable", "Lost the confirmed transfer before local persistence")
            chats.turn_meter.routes.applied = lost

        if operation == "chat-payer":
            from application.services.chat_payer import manage

            if chats.get(arguments["chatId"]).get("pairedConductor"):
                await stack.enter_async_context(companion(chats, config, manager_home))

            try:
                return await manage(chats, arguments["action"], arguments["chatId"],
                                    child=arguments.get("child"), operator=operator, transfer=arguments.get("transfer"))
            except (ConversationError, OrchestrationError) as error:
                return {"error": {"code": error.code, "message": error.message}}
        if operation in catalog_calls:
            chat = arguments["chatId"]
            record = chats.get(chat)
            conversation = record["sdkExecutionId"]
            probe_native = arguments.pop("fixtureNativeThread", False)
            if operation == "supervised-delivery":
                name = arguments.get("tool", "send_conversation_message")
                request = dict(operation_id=arguments["key"], conversation_id=conversation,
                               **arguments.get("arguments", {}))
                if "text" in arguments:
                    request["text"] = arguments["text"]
                try:
                    result = await chats.supervision.owner({"name": name, "args": request})
                    return {"status": result["status"], "operation": result["operation_id"],
                            "attempt": result["child_operation_id"],
                            "turn": ((result.get("result") or {}).get("result") or {}).get("turn_id")}
                except (ConversationError, OrchestrationError) as error:
                    return {"error": {"code": error.code, "message": error.message}}
            if operation == "meter-restore":
                if record.get("pairedConductor"):
                    await stack.enter_async_context(companion(chats, config, manager_home))
                changed = False
                if arguments.get("changeUsage"):
                    if record.get("pairedConductor"):
                        chats.device_connections.change_usage = True
                    else:
                        execute = chats.executions.execute

                        async def change_usage(name, args, **options):
                            nonlocal changed
                            value = await execute(name, args, **options)
                            if name == "get_conversation_result" and "continuation_after" in args and "input_tokens" in value:
                                changed = True
                                return dict(value, input_tokens=value["input_tokens"] + 1)
                            return value

                        chats.executions.execute = change_usage
                if arguments.get("changeQueue"):
                    run_cli = conductor_conversation.run_cli

                    async def change_delivery(action, payload, env, mutation, dispatch, *args, **kwargs):
                        async def altered(frame):
                            nonlocal changed
                            result = await dispatch(frame)
                            if "queue" in result:
                                changed = True
                                result["queue"]["revision"] += 1
                            return result
                        return await run_cli(action, payload, env, mutation, altered, *args, **kwargs)

                    conductor_conversation.run_cli = change_delivery
                if arguments.get("retryNow"):
                    retry_key = chat
                    if child := arguments.get("child"):
                        retry_key, = chats.db.execute(
                            """SELECT id FROM suite_captured_chat_queue_routes
                               WHERE json_extract(record, '$.captureParent')=?
                               AND json_extract(record, '$.sdkExecutionId')=?""", (chat, child),
                        ).fetchone()
                    with chats.db:
                        chats.db.execute("UPDATE suite_chat_continuations SET retry_at=0 WHERE chat_id=? AND retry_at IS NOT NULL",
                                         (retry_key,))
                if arguments.get("onlyTarget"):
                    chats.turn_meter.wake(chat)
                else:
                    chats.turn_meter.restore()
                async with asyncio.timeout(30):
                    await asyncio.gather(*list(chats.turn_meter.tasks.values()))
                    if arguments.get("continuations"):
                        await chats.turn_meter.scan_continuations(paired=bool(record.get('pairedConductor')))
                return {"pending": chats.db.execute(
                    "SELECT COUNT(*) FROM suite_chat_turn_meters WHERE pending=1").fetchone()[0],
                    **({"changed": changed} if arguments.get("changeQueue") else {}),
                    **({"usageChanged": chats.device_connections.applied if record.get("pairedConductor") else changed}
                       if arguments.get("changeUsage") else {})}
            inventory = conductor_conversation.MCP_TURN_INVENTORY
            generation = arguments.pop("fixtureGeneration", None)
            if record.get("pairedConductor"):
                await stack.enter_async_context(companion(chats, config, manager_home))
                change = chats.device_connections
                change.generation = generation
                change.drop_send = os.environ.get("CONDUCTOR_FIXTURE_DROP_CHAT_COMPANION_REPLY") == "1"
                if operation == "paired-restart":
                    await cleanup_companion()
                    await chats.execute("chat-backend-resume", {"chatId": chat, "key": str(uuid4())})
                    return {"replaced": chats.get(chat)["remoteSessionId"] != record["remoteSessionId"]}
            else:
                change = change_catalog_at_handoff(executions, conversation, generation)

            async def read_inventory():
                if record.get("pairedConductor"):
                    return await chats.remote_store().queue_owner(record, inventory, {"conversation_id": conversation})
                return await executions.execute(inventory, {"conversation_id": conversation},
                                                enabled_modes={"conversations"})

            if operation == "queue-restore":
                # Use the persisted deadline and the same background worker as a Suite restart.
                await chats.restore()
                async with asyncio.timeout(45):
                    await chats.conversation_queues.task
                route = record.get("pairedConductor") or record["conductor"]
                with sqlite3.connect(Path(route["state"]) / "conversations.sqlite3") as journal:
                    return {"releases": journal.execute(
                        "SELECT state, detail FROM conversation_queue_releases WHERE scope=?",
                        ("suite-chat:" + route["scope"],),
                    ).fetchall()}
            if operation == "catalog-observe":
                return await read_inventory()
            if operation in ("catalog-sweep", "catalog-captured-sweep"):
                if operation == "catalog-captured-sweep":
                    route, = chats.db.execute(
                        "SELECT id FROM suite_captured_chat_queue_routes WHERE json_extract(record, '$.sdkExecutionId')=?",
                        (conversation,),
                    ).fetchone()
                    record = chats.conversation_queues.captured(route)
                # Check the persisted lease deadline explicitly without sleeping between subprocesses.
                route = record.get("pairedConductor") or record["conductor"]
                with sqlite3.connect(Path(route["state"]) / "conversations.sqlite3") as journal:
                    journal.execute(
                        "UPDATE conversation_queue_releases SET next_check_at=? WHERE scope=? AND next_check_at IS NOT NULL",
                        (int(time.time() * 1000), "suite-chat:" + route["scope"]),
                    )
                drop = os.environ.get("CONDUCTOR_FIXTURE_DROP_OPENROUTER_CAP")
                if drop in ("1", "after-read"):
                    from application.services import conductor_chat_queue
                    run_queue = conductor_chat_queue.run_cli

                    async def lower_cap(action, payload, environment, mutation, dispatch, fd_name, **options):
                        async def intercept(frame):
                            if frame["name"] == conductor_chat_queue.DISPATCH:
                                target = "spend-after-read" if drop == "after-read" else "remaining"
                                (root / "workspace" / target).write_text("1")
                                change.applied = True
                            return await dispatch(frame)
                        return await run_queue(action, payload, environment, mutation, intercept, fd_name, **options)

                    conductor_chat_queue.run_cli = lower_cap
                result = await chats.conversation_queues.request(record, {"action": "reconcile"})
                if record.get("provider") == "opencode":
                    if record.get("pairedConductor") and os.environ.get("CONDUCTOR_FIXTURE_DROP_CHAT_COMPANION_REPLY") == "1":
                        result["replyDropped"] = not change.drop_send
                    with sqlite3.connect(Path(route["state"]) / "conversations.sqlite3") as journal:
                        result["releases"] = journal.execute(
                            "SELECT state, detail FROM conversation_queue_releases WHERE scope=?",
                            ("suite-chat:" + route["scope"],),
                        ).fetchall()
                return {**result, "catalogChangedAtHandoff": change.applied}
            try:
                view = await chats.execute(operation, arguments)
                if operation in background_calls:
                    return {"view": view}
                if operation == "chat-open" and arguments.get("fixtureRequests"):
                    return {"requests": [row["requestId"] for row in view.get("requests", [])]}
                if (record.get("pairedConductor") and operation in ("chat-backend-resume", "chat-open")
                        and os.environ.get("CONDUCTOR_FIXTURE_PROBE_RESUME") == "1"):
                    owner = json.loads((paired_state / "managed-chats" / (chat + ".json")).read_text())
                    return {"remoteSessionId": chats.get(chat)["remoteSessionId"],
                            "nativeSessionId": owner["sessionRef"]["native_session_id"]}
                if operation == "chat-backend-resume":
                    key = "suite:chat-backend-resume:" + arguments["key"]
                    row = executions.db.execute("SELECT body FROM execution_operations WHERE id=?", (key,)).fetchone()
                    receipt = json.loads(row[0])
                    result = {"conversationId": receipt["result"]["conversation_id"], "attempt": receipt["child_operation_id"]}
                    if probe_native:
                        session = executions.binding(conversation, "conversation")["reference"]
                        result.update(native=session["native_session_id"], session=session["session_id"])
                    return result
                if (operation == "chat-send" and (probe_native or record["provider"] == "opencode")
                        and not (root / "workspace" / "hold").exists()):
                    if record.get("pairedConductor"):
                        store = paired_state / "managed-chats"
                        session = json.loads((store / (chat + ".json")).read_text())["sessionRef"]
                        client = ConversationClient(store / "conversations" / chat)
                    else:
                        session = executions.binding(conversation, "conversation")["reference"]
                        client = executions.conversation_client()
                    worker = await client.attach_conversation(session)
                    stack.push_async_callback(worker.disconnect)
                    async with asyncio.timeout(25):
                        while True:
                            try:
                                result = await worker.turn_result(view["turnId"])
                            except ConversationError as error:
                                if error.code != "not_found":
                                    raise
                                await asyncio.sleep(0.2)
                                continue
                            return {"turn": view["turnId"], "result": result["final_text"], "status": result["status"],
                                    **({"session": session["session_id"], "native": session["native_session_id"]} if probe_native else {})}
                return {"turn": view.get("turnId"), "status": view.get("status"), "queue": view.get("queue"),
                        "catalogChangedAtHandoff": change.applied}
            except ConversationError as error:
                return {"error": {"code": error.code, "message":error.message, "uncertain": error.uncertain}, "recovery": error.recovery,
                        "catalogChangedAtHandoff": change.applied}
        if operation == "suite-project-create":
            path = Path(arguments["path"])
            path.mkdir(exist_ok=True)
            project = chats.projects.create({"name": arguments["name"], "path": str(path)})
            if profile := arguments.get("refreshProfile"):
                manager = Manager("codex", config=config, root=manager_home)
                budget = await asyncio.to_thread(manager.budget, profile, refresh=True, cwd=path)
                if budget["status"] not in ("ok", "partial"):
                    raise RuntimeError("The offline allowance probe failed for the selected project")
            return {"project": project}
        if operation == "suite-project-remove":
            return await chats.projects.remove({"key": str(uuid4()), "projectId": arguments["projectId"]})
        if operation == "suite-tools-revoke":
            parent = arguments["parent"]
            await chats.tools.revoke(parent)
            return {"revoked": not chats.tools.context(parent)["active"]}
        if operation in ("paired-create", "paired-status", "project-relay"):
            if (operation == "paired-create" or operation == "project-relay" and arguments["command"]["name"] == "start") and (root / "catalog-generation").exists():
                home = Manager("codex", config=config, root=manager_home).home("work")
                with (home / "config.toml").open("a", encoding="utf-8") as profile:
                    args = [str(Path(__file__).with_name("mcp-tool-catalog.py")), str(root / "catalog-generation")]
                    profile.write(f"\n[mcp_servers.fixture]\ncommand = {json.dumps(sys.executable)}\nargs = {json.dumps(args)}\n")
            async with companion(chats, config, manager_home) as device:
                if operation == "project-relay":
                    local = root / "registered"
                    local.mkdir(exist_ok=True)
                    project = chats.projects.create({"name": "Local project", "path": str(local)})
                    provider = arguments.get("provider", "codex")
                    manager = Manager(provider, config=config, root=manager_home)
                    profile = arguments.get("profile", "work")
                    os.environ["SUITE_CONDUCTOR_REMOTE_TARGETS"] = json.dumps({project["id"]: {
                        "deviceId": device["id"], "deviceInstanceId": str(uuid4()) if arguments.get("newInstance") else device["instanceId"],
                        "profile": profile, "environmentId": manager.resolve_profile(profile).environment_id,
                        "cwd": str(root / "workspace"),
                        **({"provider": provider, "model": arguments["model"]} if provider == "opencode" else {}),
                    }})
                    command = arguments["command"]
                    review = {"approvalId": arguments["approval"]} if arguments.get("approval") else {}
                    change = chats.device_connections
                    change.generation = arguments.get("fixtureGeneration")
                    change.drop_send = arguments.get("loseReply")
                    change.change_usage = arguments.get("changeUsage")
                    change.change_catalog = arguments.get("changeCatalog")
                    change.reduce_project_budget = arguments.get("reduceProjectBudget")
                    change.change_payer = arguments.get("changePayer")
                    if arguments.get("refreshQuota"):
                        budget = await asyncio.to_thread(manager.budget, "work", refresh=True, cwd=root / "workspace")
                        if budget["status"] not in ("ok", "partial"):
                            raise RuntimeError("The offline project allowance probe failed")
                    try:
                        if command["name"] == "project-queue-scan":
                            meter = conductor_conversation.ProjectTurnMeter(lambda: chats)
                            try:
                                checked = await meter.scan_queue(project["id"])
                                return {"checked": checked, "usageChanged": change.applied}
                            finally:
                                await meter.close()
                        if command["name"] == "project-meter-step":
                            page = await conductor_conversation.execute(
                                chats.projects, {"projectId": project["id"], "remote": True}, chats.remote_store(), settle=True)
                            return {"page": page, "usageReads": change.usage_reads}
                        if command["name"] == "project-meter-restore":
                            meter = conductor_conversation.ProjectTurnMeter(lambda: chats)
                            try:
                                meter.restore()
                                await asyncio.wait_for(meter.tasks[project["id"]], 70)
                                if command.get("continuations"):
                                    await meter.scan_continuations(project["id"], {})
                                    if change.change_usage:
                                        return {"settled": True, "usageChanged": change.applied}
                                return {"settled": True}
                            finally:
                                await meter.close()
                        if command["name"] == "project-payer":
                            return await conductor_conversation.project_payer(chats, project["id"], command["conversationId"],
                                                                              command["action"], operator, transfer=command.get("transfer"))
                        response = await conductor_conversation.execute(
                            chats.projects, {"projectId": project["id"], "remote": True, "command": command, **review},
                            chats.remote_store())
                        return {"response": response, "catalogChangedAtHandoff": change.applied, "usageReads": change.usage_reads}
                    except ConversationError as error:
                        return {"error": {"code": error.code, "message": error.message}, "recovery": error.recovery,
                                **({"usageChanged": change.applied} if change.change_usage else {})}
                key = arguments["key"]
                if arguments.pop("fixtureRefreshQuota", False):
                    manager = Manager("codex", config=config, root=manager_home)
                    await asyncio.to_thread(manager.budget, "work", refresh=True, cwd=root / "workspace")
                try:
                    if operation == "paired-create":
                        response = (await chats.execute("chat-create", {**arguments, "deviceId": device["id"]}))["creation"]
                    else:
                        response = await chats.creation_status(chats.get(key))
                    result = {"response": {name: response[name] for name in ("state", "sessionConfirmed")}}
                except ConversationError as error:
                    result = {"error": {"code": error.code, "message": error.message, "uncertain": error.uncertain}}
                record = chats.get(key)
                path = paired_state / "managed-chats" / (key + ".json")
                owner = json.loads(path.read_text()) if path.exists() else {}
                return {**result, "status": record["startupStatus"], "remoteSessionId": record.get("remoteSessionId"),
                        **({"pin": record["codexAccessPin"], "ownerPin": owner.get("settings", {}).get("require_codex_access"),
                            "approval": record.get("startupPolicy", {}).get("approval", {}).get("id")}
                           if record.get("codexAccessPin") else {}),
                        **({"ownerLimit": owner.get("settings", {}).get("max_background_agents")}
                           if "maxBackgroundAgents" in record else {}),
                        **({"approval": record.get("startupPolicy", {}).get("approval", {}).get("id"),
                            "snapshot": record["pairedResourceEvidence"]["snapshot_digest"]}
                           if record.get("pairedResourceEvidence") else {}),
                        "ownerStatus": owner.get("status"), "ownerFailure": owner.get("startupFailure"),
                        "nativeSessionId": (owner.get("sessionRef") or {}).get("native_session_id")}
        if operation in ("command-queue", "command-steer", "command-follow-up"):
            # Supply only the authority issued to this running supervisor.
            chats.supervision.start = lambda: None
            with sqlite3.connect(Path(os.environ["CONDUCTOR_STATE_DIR"]) / "supervision.sqlite3") as db:
                conversation, prompt = db.execute(
                    "SELECT conversation_id,prompt FROM evaluations WHERE monitor_id=? AND phase='active'",
                    (arguments["monitorId"],)).fetchone()
            source = chats.supervision.chat_for(conversation, required=True)
            authority = json.loads(prompt.split("\n", 1)[1])["authority"]
            tool = {"command-steer": "steer_monitor", "command-queue": "queue_monitor_follow_up",
                    "command-follow-up": "follow_up_monitor"}[operation]
            try:
                return await chats.supervision.tool(tool, dict(arguments, authority=authority), "metered-" + operation, source)
            except ConversationError as error:
                return {"error": {"code": error.code, "message": error.message}}
        if operation in ("command-create", "command-tick"):
            # Drive each native tick explicitly so the test can restart the bridge between ticks.
            chats.supervision.start = lambda: None
            if os.environ.get("CONDUCTOR_FIXTURE_DROP_SUPERVISOR_START_REPLY") == "1":
                execute = executions.execute_start_route

                async def drop_start_reply(name, args, **options):
                    result = await execute(name, args, **options)
                    if name == "start_conversation" and result["status"] == "completed":
                        raise OrchestrationError("host_unavailable", "The fixture dropped the accepted supervisor startup.")
                    return result

                executions.execute_start_route = drop_start_reply
                plain_execute = executions.execute

                async def drop_plain_reply(name, args, **options):
                    result = await plain_execute(name, args, **options)
                    if (name == "start_conversation" and "expected_start_route" not in args
                            and result["status"] == "completed"):
                        raise OrchestrationError("host_unavailable", "The fixture dropped the accepted SDK startup.")
                    return result

                executions.execute = drop_plain_reply
            if os.environ.get("CONDUCTOR_FIXTURE_DROP_SUPERVISOR_RESUME_REPLY") == "1":
                execute = executions.execute

                async def drop_resume_reply(name, args, **options):
                    result = await execute(name, args, **options)
                    if name == "resume_conversation" and result["status"] == "completed":
                        raise OrchestrationError("host_unavailable", "The fixture dropped the supervisor resume reply.")
                    return result

                executions.execute = drop_resume_reply
            if os.environ.get("CONDUCTOR_FIXTURE_CANCEL_SUPERVISOR_BEFORE_HANDOFF") == "1":
                owner = chats.supervision.owner

                async def cancel_start(frame):
                    if frame["name"] == "start_conversation" and "expected_start_route" in frame["args"]:
                        frame = {**frame, "name": "cancel_pending_conversation_start"}
                    return await owner(frame)

                chats.supervision.owner = cancel_start
            if operation == "command-create":
                monitor = (await chats.execute(operation, arguments))["monitor"]
            else:
                await chats.supervision.runtime({"name": "tick", "after": 0}, mutation=True)
                detail = await chats.execute("command-get", arguments)
                monitor = detail["monitor"]
            owner_launches = []
            for (key,) in chats.db.execute(
                "SELECT key FROM suite_supervision_launches ORDER BY key"
            ):
                if not key.startswith("suite-create:"):
                    key = "suite-create:" + key
                startup = executions.db.execute("SELECT body FROM execution_operations WHERE id=?", (key,)).fetchone()
                try:
                    chat = chats.get(key.removeprefix("suite-create:"))
                except ConversationError as error:
                    if error.code != "not_found":
                        raise
                    chat = {}
                owner_launches.append({"key": key, "receipt": json.loads(startup[0]) if startup else None,
                                       "chatExecutionId": chat.get("sdkExecutionId")})
            supervisor = chats.get(monitor["supervisorChatId"]) if monitor.get("supervisorChatId") else {}
            return {"monitor": monitor, "launches": owner_launches, "supervisorPin": supervisor.get("codexAccessPin"),
                    "supervisorLimit": supervisor.get("maxBackgroundAgents"),
                    "activity": detail["activity"] if operation == "command-tick" else []}
        if operation == "chat-delegation":
            try:
                return {"response": await chats.execute(operation, arguments)}
            except ConversationError as error:
                return {"error": {"code": error.code, "message": error.message}}
        if operation == "captured-tool":
            await chats.tools.ensure(chats.get(arguments["parent"]), read_only=True)
            change = change_catalog_at_handoff(executions, arguments["arguments"].get("conversation_id"),
                                               arguments.get("fixtureGeneration"))
            if arguments.get("fixtureLoseQueueReply"):
                from application.services import conductor_chat_queue

                run_queue_cli = conductor_chat_queue.run_cli

                async def lose_queue_reply(action, payload, environment, mutation, dispatch, fd_name, **options):
                    async def lose(request):
                        result = await dispatch(request)
                        if request.get("name") == conductor_chat_queue.QUEUE and result["status"] == "completed":
                            raise ConversationError("host_unavailable", "The fixture dropped the accepted queue reply.",
                                                    uncertain=True)
                        return result
                    return await run_queue_cli(action, payload, environment, mutation, lose, fd_name, **options)

                conductor_chat_queue.run_cli = lose_queue_reply
            if os.environ.get("CONDUCTOR_FIXTURE_DROP_WORKER_SNAPSHOT") == "1":
                owner = chats.tools.backend.execution_services()
                run_cli = conductor_conversation.run_cli

                async def interrupt_selection(action, payload, environment, mutation, dispatch, fd_name, **options):
                    async def change(request):
                        if request.get("name") != "dispatch":
                            return await dispatch(request)
                        worker = owner.binding(arguments["arguments"]["conversation_id"], "conversation")
                        resource = worker["resource_snapshot"]
                        owner.save_binding({**worker, "resource_snapshot": {**resource, "settings": {}}})
                        try:
                            return await dispatch(request)
                        finally:
                            owner.save_binding(worker)
                    return await run_cli(action, payload, environment, mutation, change, fd_name, **options)

                conductor_conversation.run_cli = interrupt_selection
            if arguments.get("fixtureChangeResourceAtHandoff"):
                owner = chats.tools.backend.execution_services()
                resolve_target = owner.conversation_launch_target

                async def change_resource(client, args):
                    target = await resolve_target(client, args)
                    if args.get("resources"):
                        original = chats.get(arguments["parent"])
                        chats.save({**original, "baseResourceSnapshot": {}})
                    return target

                owner.conversation_launch_target = change_resource
            if arguments.get("fixtureDropParentOperation"):
                run_cli = conductor_conversation.run_cli

                async def drop_parent(action, payload, *args, **options):
                    payload["startup"].pop("parentLaunchOperation")
                    return await run_cli(action, payload, *args, **options)

                conductor_conversation.run_cli = drop_parent
            if (arguments.get("fixtureRevokeAtHandoff") or arguments.get("fixtureWorkerAtHandoff")
                    or arguments.get("fixtureWorkerModeAtHandoff")
                    or arguments.get("fixtureSwapParentAtHandoff")):
                run_cli = conductor_conversation.run_cli

                async def revoke_before_dispatch(action, payload, environment, mutation, dispatch, fd_name, **options):
                    async def revoke(request):
                        if request.get("name") == "dispatch":
                            if arguments.get("fixtureSwapParentAtHandoff"):
                                original = executions.binding(chats.get(arguments["parent"])["sdkExecutionId"], "conversation")
                                ref = {**original["reference"], "native_session_id": "substituted"}
                                executions.save_binding({**original, "reference": ref})
                                try:
                                    return await dispatch(request)
                                finally:
                                    executions.save_binding(original)
                            if arguments.get("fixtureWorkerAtHandoff") or arguments.get("fixtureWorkerModeAtHandoff"):
                                parent = chats.get(arguments["parent"])
                                field, value = (("toolWorkerEnvironmentId", arguments["fixtureWorkerAtHandoff"])
                                                if arguments.get("fixtureWorkerAtHandoff") else
                                                ("toolWorkerPermissionMode", arguments["fixtureWorkerModeAtHandoff"]))
                                chats.save({**parent, field: value})
                                try:
                                    return await dispatch(request)
                                finally:
                                    chats.save(parent)
                            await chats.tools.revoke(arguments["parent"])
                        return await dispatch(request)
                    return await run_cli(action, payload, environment, mutation, revoke, fd_name, **options)

                conductor_conversation.run_cli = revoke_before_dispatch
            if drop_method := os.environ.get("CONDUCTOR_FIXTURE_DROP_CAPTURED_HANDOFF"):
                run_cli = conductor_conversation.run_cli

                async def disconnect_before_handoff(action, payload, environment, mutation, dispatch, fd_name, **options):
                    async def disconnect(request):
                        if request.get("name") == drop_method:
                            if drop_method == "seal_revoked_project_start":
                                await dispatch(request)
                            raise ConversationError("host_unavailable", "The fixture interrupted the owner exchange.",
                                                    uncertain=True)
                        return await dispatch(request)

                    return await run_cli(action, payload, environment, mutation, disconnect, fd_name, **options)

                conductor_conversation.run_cli = disconnect_before_handoff
            if arguments.get("fixtureChangeSavedMcp"):
                client = chats.tools.backend.execution_services().conversation_client()
                saved_session = client._saved_session

                def substitute_selection(reference):
                    saved = saved_session(reference)
                    saved["settings"]["mcp"]["servers"][0]["command"] = "changed"
                    return saved

                client._saved_session = substitute_selection
            observed = {}
            if arguments.get("fixtureInspectWorkerMcp"):
                owner = chats.tools.backend.execution_services()
                resolve = owner.conversation_launch_target

                async def change_worker_mcp(client, args):
                    target = await resolve(client, args)
                    if args.get("settings", {}).get("mcp"):
                        from orchestration_mcp.resources import digest

                        expected = chats.tools.context(arguments["parent"])["settings"]["mcp"]["servers"]
                        selection = args["settings"]["mcp"]
                        servers = selection["servers"]
                        if args.get("task_id"):
                            expected = [*expected, owner.task_services().reports.descriptor(
                                owner.task_services().get(args["task_id"]))]
                        observed["workerSelectionMatches"] = (servers == expected
                                                              and selection["selection_digest"] == digest(servers))
                        if arguments.get("fixtureChangeWorkerMcp"):
                            servers[0]["command"] = "changed"
                    return target

                owner.conversation_launch_target = change_worker_mcp
            if os.environ.get("CONDUCTOR_FIXTURE_REMOVE_PROJECT_BEFORE_HANDOFF") == "1":
                async def remove_target():
                    await chats.projects.remove({"key": str(uuid4()), "projectId": arguments["arguments"]["project_id"]})

                if arguments["name"] == "delegate_conversation_task":
                    owner = chats.tools.backend.execution_services()
                    resolve = owner.conversation_launch_target

                    async def remove_at_child_handoff(client, args):
                        result = await resolve(client, args)
                        if args.get("task_id"):
                            await remove_target()
                        return result

                    owner.conversation_launch_target = remove_at_child_handoff
                else:
                    run_cli = conductor_conversation.run_cli

                    async def remove_before_handoff(action, payload, environment, mutation, dispatch, fd_name, **options):
                        async def remove_once(request):
                            if request.get("name") == "dispatch":
                                await remove_target()
                            return await dispatch(request)

                        return await run_cli(action, payload, environment, mutation, remove_once, fd_name, **options)

                    conductor_conversation.run_cli = remove_before_handoff
            if os.environ.get("CONDUCTOR_FIXTURE_DROP_CAPTURED_TASK_RECEIPT") == "1":
                tasks = chats.tools.backend.execution_services().task_services()
                finish_task = tasks.finish_conversation_launch

                def lose_task_receipt(row):
                    finish_task(row)
                    raise OrchestrationError("host_unavailable", "The fixture dropped the accepted task receipt.", uncertain=True)

                tasks.finish_conversation_launch = lose_task_receipt
            if os.environ.get("CONDUCTOR_FIXTURE_REVOKE_CAPTURED_TASK_HANDOFF") == "1":
                run_cli = conductor_conversation.run_cli

                async def revoke_before_handoff(action, payload, environment, mutation, dispatch, fd_name, **options):
                    async def revoke_once(request):
                        if request.get("name") == "dispatch":
                            await chats.tools.revoke(arguments["parent"])
                        return await dispatch(request)

                    return await run_cli(action, payload, environment, mutation, revoke_once, fd_name, **options)

                conductor_conversation.run_cli = revoke_before_handoff
            backend = chats.tools.hosts[arguments["parent"]].backend
            try:
                result = await backend.execute(arguments["name"], arguments["arguments"], "provider-fixture")
                return {"response": result, "catalogChangedAtHandoff": change.applied, **observed}
            except OrchestrationError as error:
                return {"error": error.to_dict(), "catalogChangedAtHandoff": change.applied}
        try:
            public = await chats.execute(operation, arguments)
            creation = public["creation"] if operation == "chat-create" else public
            result = {"response": {key: creation[key] for key in ("state", "sessionConfirmed")}}
        except ConversationError as error:
            result = {"error": {"code": error.code, "message": error.message}}
        record = chats.get(arguments["key"])
        if os.environ.get("CONDUCTOR_FIXTURE_RETURN_CHAT_ROUTE") == "1" and record.get("conductor"):
            route = chats.tools.context(record["id"])["conductor_route"]
            result["fixtureRoute"] = {field: route[field] for field in ("scope", "owner")}
        key = record["startupOperation"]
        receipt = executions.db.execute("SELECT body FROM execution_operations WHERE id=?", (key,)).fetchone()
        result["startup"] = {
            "id": key,
            "status": record["startupStatus"],
            "executionId": record["sdkExecutionId"],
            **({"policy": record["startupPolicy"]} if record.get("codexAccessPin") and record.get("startupPolicy") else {}),
        }
        if receipt:
            operation = json.loads(receipt[0])
            result["owner"] = {
                "operation_id": operation["operation_id"],
                "status": operation["status"],
                "conversation_id": (operation.get("result") or {}).get("conversation_id"),
            }
        else:
            result["owner"] = None
        return result
    finally:
        await stack.aclose()
        await chats.close()


if __name__ == "__main__":
    print(json.dumps(asyncio.run(run(sys.argv[3], json.loads(sys.argv[4])))))
