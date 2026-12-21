"""Run the Suite supervision relay with a real Work Manager and isolated state."""

import asyncio
import json
from pathlib import Path
import sqlite3
import sys
from types import SimpleNamespace
from uuid import UUID


root, suite = (Path(value).resolve() for value in sys.argv[1:3])
sys.path[:0] = [
    str(suite / "apps/server/agent-bridge"),
    str(suite / "apps/server/shared"),
    str(suite / "mcps/orchestration/src"),
    str(suite / "services/connect"),
]

from application.services.conductor_conversation import embedded_owner
from application.services.conductor_supervision import SuiteSupervision
from application.services.conductor_work_manager import (
    capture_assignments,
    configured_owner,
    work_verification_target,
)
from conversation_manager import ConversationError
from work_manager import open_work_manager


def edit_work(item_id):
    database, workspace, _, _ = configured_owner()
    with open_work_manager(database) as manager:
        item = manager.get_work_item(workspace, UUID(item_id))
        changed = manager.update_work_item(
            workspace,
            item.id,
            {"description": f"Edited at Work version {item.version}"},
            item.version,
        )
        return changed.version


async def invoke(request):
    with sqlite3.connect(root / "suite-work-fixture.sqlite3") as database:
        chats = SimpleNamespace(
            db=database,
            executions=SimpleNamespace(home=root / "suite-executions"),
            adapter=SimpleNamespace(cwd=root),
        )
        if "selections" in request:
            return {
                "owner": embedded_owner(chats.executions),
                "grants": capture_assignments(request["selections"]),
            }
        if "editWorkItem" in request:
            return {"version": edit_work(request["editWorkItem"])}

        bridge = SuiteSupervision(chats)
        if "verificationSelection" in request:
            return {
                "owner": embedded_owner(chats.executions),
                "target": work_verification_target(request["verificationSelection"]),
            }
        if "verificationProof" in request:
            return {
                "proof": await bridge.owner(
                    {
                        "name": "supervision-work-verification",
                        "args": request["verificationProof"],
                    }
                )
            }
        calls = []

        async def owner(frame):
            name, args = frame["name"], frame["args"]
            calls.append(name)
            if (
                "conversation" in request
                and args.get("conversation_id") == request["conversation"]
            ):
                if name == "inspect_conversation":
                    return {"conversation_id": request["conversation"]}
                if name == "get_conversation_result" and args.get(
                    "turn_id"
                ) == request.get("settledTurn"):
                    return {
                        "turn_id": request["settledTurn"],
                        "status": "completed",
                        "final_text": "Verified.",
                    }
            write = name == "supervision-work-reassignment"
            if write and request.get("fault") == "edit-before-write":
                edit_work(args["workItemId"])
            result = await bridge.owner(frame)
            if (
                write
                and request.get("fault") == "lose-reply"
                and result["status"] == "completed"
            ):
                raise ConversationError(
                    "connection_lost",
                    "The committed Work Manager reply was interrupted.",
                    uncertain=True,
                )
            return result

        try:
            value = await bridge.runtime(
                request["command"], mutation=True, dispatch=owner
            )
        except ConversationError as error:
            return {
                "error": {
                    "code": error.code,
                    "message": str(error),
                    "recovery": error.recovery,
                },
                "calls": calls,
            }
        return {"value": value, "calls": calls}


print(json.dumps(asyncio.run(invoke(json.load(sys.stdin)))))
