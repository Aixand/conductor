"""Drive the Suite relay with a real Manager SDK and a disposable terminal worker."""

import asyncio
from contextlib import nullcontext
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace
from unittest.mock import patch


root, suite = (Path(value).resolve() for value in sys.argv[1:3])
sys.path[:0] = [str(suite / path) for path in (
    "apps/server/agent-bridge", "apps/server/shared", "mcps/orchestration/src",
)]

from agent_manager import Client
from agent_manager.runtime.native.profile_environment import without_conductor_credentials
from agent_manager.runtime.runs import read_run, update_run
from application.services.conductor_conversation import capture_policy_credential, chat_operation, new_chat_route
from conversation_manager import ConversationError
from orchestration_mcp import delegated_start_route, terminal_start_route
from orchestration_mcp.broker import read_private, write_private
from orchestration_mcp.executions import ExecutionServices
from orchestration_mcp.task_reports import ReportBackend


class TerminalRuntime:
    def __init__(self, home):
        self.connection_options = {"home": str(home)}

    async def connect(self):
        pass

    async def inspect(self, session):
        return SimpleNamespace(id=session, lifecycle="exited", execution="exited", interaction="none",
                               constraint="clear", health="healthy", revision=1)


def launch_worker(manager, run_id):
    launch = read_run(manager, run_id)["launch"]
    subprocess.run(launch["command"], cwd=launch["cwd"],
                   env=without_conductor_credentials(os.environ | launch["env"]),
                   check=True, timeout=10)
    update_run(manager, run_id, session_id="fixture-" + run_id, status="running")


async def main(request):
    capture_policy_credential()
    config = root / "providers.toml"
    workspace = str((root / "workspace").resolve())
    native_runtime = bool(os.environ.get("CONDUCTOR_NATIVE_TASK_TEST_UC"))
    if native_runtime:
        from undercurrent import Client as RuntimeClient
        runtime = RuntimeClient(home=root / "runtime")
    else:
        runtime = TerminalRuntime(root / "runtime")
    client = Client("opencode", config=config, root=root / "manager", runtime=runtime)
    executions = ExecutionServices(root / "executions", terminal_factory=lambda _: client)
    try:
        if request.get("reportTask"):
            owner = executions.task_services()
            row = owner.get(request["reportTask"])
            backend = ReportBackend(owner.reports.path(row["task_id"], row["attempt_id"], "submit.json"))
            published = await backend.execute("submit_task_result", {
                "operation_id": "fixture-terminal-report", "outcome": "completed",
                "report": "The offline native terminal ran the reviewed task.",
            }, "fixture-terminal-report")
            return {"published": published, "task": await owner.inspect(row)}
        route_file = root / "captured-route.json"
        if not route_file.exists():
            write_private(route_file, new_chat_route(executions, root / "chat.sqlite3"))
        route = read_private(route_file)
        target = client.manager.resolve_profile("work")
        if request.get("classified"):
            directory = sha256(json.dumps(workspace, ensure_ascii=False).encode()).hexdigest()
            grant = dict(ownerRoute="suite-embedded:" + route["owner"], provider="opencode",
                         environmentId=target.environment_id)
            row = dict(projectId="fixture-project", workingDirectory=directory, classification="internal",
                       destinations=[] if request.get("revoked") else [grant])
            routes = root / "routes.json"
            routes.write_text(json.dumps(dict(workspaces=[row])), encoding="utf-8")
            os.environ["CONDUCTOR_SENTINEL_CONVERSATION_DATA_ROUTE_FILE"] = str(routes)
        operation_id = request["operationId"]
        launch = dict(provider="opencode", profile="work", environment_id=target.environment_id,
                      cwd=workspace, model="openrouter/openai/fixture", operation_id=operation_id,
                      args=["run", "--", "{task_prompt}"], instruction=request["instruction"])
        tool = "delegate_terminal_task"
        if request.get("direct"):
            tool = "start_terminal_execution"
            launch["args"][-1] = launch.pop("instruction")

        scenario = request.get("parent", "same")
        parent_operation = "fixture-parent-" + scenario
        parent_target = dict(provider="codex" if scenario == "provider" else "opencode",
                             environment_id="another" if scenario == "environment" else target.environment_id,
                             cwd=workspace)
        receipt, fresh = executions.claim("start_conversation", dict(parent_target, operation_id=parent_operation))
        parent = receipt["child_operation_id"]
        if fresh:
            ref = dict(adapter_id="native-codex" if scenario == "provider" else "opencode-native",
                       native_session_id="private-parent-session", cwd=workspace)
            executions.save_binding(dict(parent_target, id=parent, mode="conversation", operation_id=parent_operation,
                                         sdk_operation_id=parent, reference=ref))
            receipt.update(status="completed", result=dict(conversation_id=parent, reference=ref))
            executions.finish(receipt)

        async def execute(name, args, **options):
            if name == delegated_start_route.PARENT_TARGET:
                return delegated_start_route.parent_target(executions, args)
            if name == "inspect_terminal_start_route" or (name == tool and delegated_start_route.PROOF_FIELD in args):
                async def check_parent():
                    delegated_start_route.parent_target(executions, dict(conversation_id=parent, operation_id=parent_operation))
                if name == tool and request.get("switchAtHandoff"):
                    (root / "key-version").write_text("changed-after-preparation")
                return await terminal_start_route.execute(
                    executions, name, args, {"terminals", "tasks"}, None,
                    before_task_effect=check_parent if tool == "delegate_terminal_task" else None)
            if name == tool and request.get("drift"):
                # Change the effective environment only after Conductor has authorized dispatch.
                environment = client.manager.launch_environment
                with patch.object(client.manager, "launch_environment",
                                  side_effect=lambda *a, **kw: environment(*a, **kw) | {"FIXTURE_SETTING": "drift"}):
                    return await executions.execute(name, args, **options)
            return await executions.execute(name, args, **options)

        startup = dict(source="suite_chat_tool", parentConversationId=parent, permissionMode="full-access")
        if scenario != "missing":
            startup["parentLaunchOperation"] = parent_operation
        if request.get("approval"):
            startup["approval"] = request["approval"]
        try:
            worker = nullcontext() if native_runtime else patch("agent_manager.interfaces.sdk.launch_worker", launch_worker)
            accepted = []
            spawn = client.spawn

            async def drop_reply(**kwargs):
                handle = await spawn(**kwargs)
                accepted.append(handle.reference.run_id)
                raise ConnectionError("Lost the accepted OpenCode launch reply")

            fault = patch.object(client, "spawn", drop_reply) if request.get("loseSpawnReply") else nullcontext()
            with worker, fault:
                operation = await chat_operation(executions, route, tool, operation_id,
                                                 launch, startup=startup, execute=execute)
            if request.get("loseSpawnReply"):
                run_id, = accepted
                return {"operation": operation, "acceptedRunId": run_id}
            return {"operation": operation}
        except ConversationError as error:
            return {"error": error.to_dict()}
    finally:
        await executions.close()
        if native_runtime:
            await runtime.close()


print(json.dumps(asyncio.run(main(json.load(sys.stdin)))))
