"""Drive the existing Suite conversation fixture through its real local host."""

import asyncio
import json
import os
import sqlite3
from pathlib import Path
import sys
from types import SimpleNamespace
from unittest.mock import patch
from uuid import UUID

suite = Path(sys.argv[1]).resolve()
sys.path[:0] = [str(suite / "mcps/orchestration" / child) for child in ("src", "tests")]
sys.path[:0] = [str(suite / part) for part in ("apps/server/agent-bridge", "services/connect", "services/connect/tests")]

from application.services.chat_payer_routes import PayerRoutes
from application.services.conductor_conversation import execute as suite_execute
from application.services.remote_chats import RemoteChats
from conversation_manager import ConversationError
from mcp_manager import Manager as McpManager
from orchestration_mcp.broker import Host
from test_execution_groups import ConversationGroupsTests
from test_managed_conversations import ManagedConversationTests


PROJECT = str(UUID("00000000-0000-4000-8000-000000000001"))
DEVICE = str(UUID("00000000-0000-4000-8000-000000000002"))
INSTANCE = str(UUID("00000000-0000-4000-8000-000000000003"))


class PairedFixture(RemoteChats):
    def __init__(self, manager, db):
        def registration(device):
            return {"instanceId": INSTANCE, "paired": True} if device == DEVICE else None

        super().__init__(SimpleNamespace(db=db), SimpleNamespace(device=registration))
        self.manager = manager
        self.drop_next_reply = False
        self.available = True

    async def rpc(self, route, session, method, args, *, mutation=False):
        if route["deviceId"] != DEVICE or route["deviceInstanceId"] != INSTANCE:
            raise ConversationError("device", "The pairing uses another companion instance")
        if not self.available:
            raise ConversationError("connection_lost", "The paired companion is unavailable", uncertain=mutation)
        try:
            result = await self.manager.call(method, args, session)
        except ValueError as error:
            raise ConversationError("device", str(error)) from error
        if mutation and self.drop_next_reply:
            self.drop_next_reply = False
            raise ConversationError("connection_lost", "The paired reply was lost", uncertain=True)
        return result


class DroppedReply:
    def __init__(self, writer):
        self.writer = writer

    def write(self, _):
        pass

    def __getattr__(self, name):
        return getattr(self.writer, name)


class FixtureHost(Host):
    drop_reply = False
    interrupted_tool = None

    async def receive(self, reader, writer):
        if self.drop_reply:
            self.drop_reply = False
            writer = DroppedReply(writer)
        elif self.interrupted_tool:
            first_line = await reader.readline()
            tool, dispatch = self.interrupted_tool
            if first_line and json.loads(first_line).get("name") == tool:
                self.interrupted_tool = None
                if not dispatch:
                    writer.close()
                    await writer.wait_closed()
                    return
                writer = DroppedReply(writer)

            async def request_frame():
                return first_line

            reader = SimpleNamespace(readline=request_frame)
        await super().receive(reader, writer)


async def run():
    async_cleanups = []
    acknowledgments_paused = "--delegation" in sys.argv
    reject_channel = False
    drop_assignment_receipt = False
    interrupt_replacement_launch = False
    interrupt_assignment_send = False
    if acknowledgments_paused:
        from carrier import Client, TransportError
        from orchestration_mcp.errors import OrchestrationError
        from orchestration_mcp.delegations import Delegations
        from orchestration_mcp.executions import ExecutionServices
        from orchestration_mcp.task_reports import CarrierReports
        from test_delegations import ConversationDelegationTests

        fixture = ConversationDelegationTests()
        fixture.addAsyncCleanup = async_cleanups.append
        acknowledge = Client.ack
        create_channel = CarrierReports.prepare
        finish = ExecutionServices.finish
        execute = ExecutionServices.execute
        begin_replacement = Delegations.begin_replacement_task

        async def ack(client, identifier):
            if acknowledgments_paused:
                raise TransportError("Fixture paused acknowledgment before Carrier received it")
            return await acknowledge(client, identifier)

        async def prepare(reports, row):
            nonlocal reject_channel
            if reject_channel:
                reject_channel = False
                raise OrchestrationError("unavailable", "Fixture blocked channel preparation")
            return await create_channel(reports, row)

        def retain_incomplete_operation(executions, row):
            nonlocal drop_assignment_receipt
            if drop_assignment_receipt and row["tool"] == "delegate_conversation_task":
                drop_assignment_receipt = False
                return row
            return finish(executions, row)

        def begin_replacement_task(delegations, *args):
            nonlocal interrupt_replacement_launch
            if interrupt_replacement_launch:
                interrupt_replacement_launch = False
                raise OrchestrationError(
                    "host_unavailable", "Fixture interrupted replacement before the launch gate", uncertain=True,
                )
            return begin_replacement(delegations, *args)

        async def execute_with_interruption(executions, name, args, **options):
            nonlocal interrupt_assignment_send
            reply = await execute(executions, name, args, **options)
            if (interrupt_assignment_send and name == "send_conversation_message"
                    and args.get("operation_id", "").startswith("task-send:")
                    and reply["status"] == "completed"):
                interrupt_assignment_send = False
                raise OrchestrationError(
                    "host_unavailable", "Fixture interrupted assignment after the first turn", uncertain=True,
                )
            return reply

        for override in (patch.object(Client, "ack", ack),
                         patch.object(CarrierReports, "prepare", prepare),
                         patch.object(Delegations, "begin_replacement_task", begin_replacement_task),
                         patch.object(ExecutionServices, "execute", execute_with_interruption),
                         patch.object(ExecutionServices, "finish", retain_incomplete_operation)):
            override.start()
            fixture.addCleanup(override.stop)
    else:
        fixture = ConversationGroupsTests()
    await fixture.asyncSetUp()
    if os.name == "nt":
        from aixand_filesystem import private_directory

        private_directory(fixture.root)
    active_starts = peak_starts = 0
    start = fixture.factory.start_conversation

    async def track_start(client, **args):
        nonlocal active_starts, peak_starts
        active_starts += 1
        peak_starts = max(peak_starts, active_starts)
        try:
            await asyncio.sleep(0.05)
            # This Carrier fixture uses an SDK test double. Check the exact
            # request here. Native receipt checks run in turn-spend-owner.
            settings = dict(args.get("settings") or {})
            if "require_codex_access" in settings:
                if (settings.pop("require_codex_access") != "read-only"
                        or settings.get("access") != {"sandbox": "read-only", "approvalPolicy": "on-request"}):
                    raise ConversationError("access_changed", "Expected a restricted worker")
                args["settings"] = {**settings, "access": {"permission_mode": "deny"}}
            return await start(client, **args)
        finally:
            active_starts -= 1

    if "--delegation" in sys.argv:
        fixture.factory.start_conversation = track_start
    host = FixtureHost(fixture.backend)
    remote_fixture = None
    paired = None
    remote_instance = INSTANCE
    payer_db = sqlite3.connect(":memory:")
    try:
        await host.start()
        library = McpManager(home=fixture.root / "mcp-library")
        library.ensure_registered("example", {"command": sys.executable, "args": ["-V"]},
                                  server_id="tools", publisher_revision=1)
        print(json.dumps({"descriptor": str(host.descriptor), "workspace": str(fixture.root),
                          "projectId": PROJECT, "deviceId": DEVICE, "instanceId": INSTANCE}), flush=True)
        os.environ.update(CONDUCTOR_MANAGER_DESCRIPTOR=str(host.descriptor),
                          CONDUCTOR_STATE_DIR=str(fixture.root / "conductor-suite"),
                          MCP_MANAGER_HOME=str(library.home))
        projects = SimpleNamespace(
            find=lambda key: {"id": PROJECT, "path": str(fixture.root)} if key == PROJECT else None,
            chats=SimpleNamespace(turn_meter=SimpleNamespace(routes=PayerRoutes(payer_db))),
        )
        while command := (await asyncio.to_thread(sys.stdin.readline)).strip():
            if command == "restart":
                await host.close()
                await fixture.backend.close()
                fixture.backend = fixture.new_backend()
                host = FixtureHost(fixture.backend)
                await host.start()
            elif command == "drop-reply":
                host.drop_reply = True
            elif command == "drop-send-reply":
                host.interrupted_tool = ("send_conversation_message", True)
            elif command == "drop-start-reply":
                host.interrupted_tool = ("start_conversation", True)
            elif command == "disconnect-before-start":
                host.interrupted_tool = ("start_conversation", False)
            elif command == "drop-assignment-receipt":
                drop_assignment_receipt = True
                host.drop_reply = True
            elif command == "release-queued-turn":
                async with asyncio.timeout(10):
                    while not (markers := list(fixture.root.rglob("queue-receipt.waiting"))):
                        await asyncio.sleep(0.05)
                marker, = markers
                marker.unlink()
            elif command == "drop-followup-reply":
                host.interrupted_tool = ("queue_conversation_followup", True)
            elif command == "drop-delegation-reply":
                host.interrupted_tool = ("delegate_conversation_task", True)
            elif command == "disconnect-before-delegation":
                host.interrupted_tool = ("delegate_conversation_task", False)
            elif command == "interrupt-before-replacement-launch":
                interrupt_replacement_launch = True
            elif command == "interrupt-after-assignment-send":
                interrupt_assignment_send = True
            elif command == "launch-count":
                pass
            elif command == "resume-acknowledgments":
                acknowledgments_paused = False
            elif command == "pause-acknowledgments":
                acknowledgments_paused = True
            elif command == "reject-report-channel":
                reject_channel = True
            elif command == "startup-peak":
                print(json.dumps({"command": command, "launches": peak_starts}), flush=True)
                continue
            elif command == "drop-remote-reply" and paired is not None:
                paired.drop_next_reply = True
            elif command == "remote-offline" and paired is not None:
                paired.available = False
            elif command == "remote-online" and paired is not None:
                paired.available = True
                remote_instance = INSTANCE
            elif command == "remote-new-instance" and paired is not None:
                remote_instance = str(UUID("00000000-0000-4000-8000-000000000004"))
            elif command == "edit-mcp":
                library.save_managed("example", "tools", {"command": sys.executable, "args": ["-VV"]},
                                     expected_revision=library.managed_status("example", "tools")["revision"])
            elif command.startswith("{"):
                query = json.loads(command)
                if "taskTool" in query:
                    from orchestration_mcp.errors import OrchestrationError
                    from orchestration_mcp.task_reports import ReportBackend

                    delegated = fixture.backend.executions.task_services()
                    row = delegated.get(query["assignmentId"])
                    reporter = ReportBackend(delegated.reports.path(row["task_id"], row["attempt_id"], "submit.json"))
                    try:
                        value = await reporter.execute(query["taskTool"], query.get("args", {}), "fixture-agent")
                        response = {"result": value}
                    except OrchestrationError as error:
                        response = {"error": error.to_dict()}
                    print(json.dumps(response), flush=True)
                    continue
                remote = None
                if query.get("remote"):
                    if remote_fixture is None:
                        remote_fixture = ManagedConversationTests()
                        await remote_fixture.asyncSetUp()
                        paired = PairedFixture(remote_fixture, payer_db)
                    os.environ["SUITE_CONDUCTOR_REMOTE_TARGETS"] = json.dumps({PROJECT: {
                        "deviceId": DEVICE, "deviceInstanceId": remote_instance,
                        "profile": "work", "environmentId": "original-env", "cwd": str(remote_fixture.root),
                    }})
                    remote = paired
                try:
                    response = {"result": await suite_execute(projects, query, remote)}
                except ConversationError as error:
                    response = {"error": {"code": error.code, "message": error.message}}
                print(json.dumps(response), flush=True)
                continue
            else:
                raise ValueError("Unsupported fixture command")
            print(json.dumps({"command": command, "launches": len(fixture.launches)}), flush=True)
    finally:
        payer_db.close()
        await host.close()
        if remote_fixture is not None:
            await remote_fixture.asyncTearDown()
            remote_fixture.doCleanups()
        await fixture.asyncTearDown()
        for cleanup in reversed(async_cleanups):
            await cleanup()
        fixture.doCleanups()


asyncio.run(run())
