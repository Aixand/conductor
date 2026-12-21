"""Private, line-framed adapter. Never take an installation or caller from a payload."""

import json
from os.path import samestat
import sys
from dataclasses import replace
from pathlib import Path
from uuid import UUID

from work_manager import WorkManagerError, open_work_manager
from work_manager.application.errors import ErrorCode

try:
    from work_manager.managed import ManagedOwner, ManagedScope
except ModuleNotFoundError as exc:
    if exc.name != "work_manager.managed":
        raise
    ManagedOwner = None
from work_manager_owner import dispatch

LIMIT = 8 * 1024 * 1024
WRITES = {
    "reassign": "assignment.replace",
    "complete": "item.complete",
    "reopen": "item.reopen",
    "accept-with-exception": "outcome.exception",
    "record-result": "result.record",
    "report-progress": "progress.report",
}
READS = {
    "capture",
    "assignment",
    "lifecycle",
    "blocker",
    "review",
    "verify-work-acceptance",
    "inspect-reopen",
    "review-work-change",
    "inspect-work-change",
    "acceptance-exception-target",
    "inspect-acceptance-exception",
    "reassignment-target",
    "inspect-reassignment",
}
CHANGES = {
    "blocker": "blocker.waive",
    "assign": "assignment.create",
    "reassign": "assignment.replace",
    "assignment": "assignment.override",
    "disposition": "item.override_disposition",
}


def denied():
    raise WorkManagerError(ErrorCode.ACCESS_DENIED, "Managed command refused")


def legacy(owner, scope, command, value):
    # Global dispatch feeds and unfiltered workspace scans are never available here.
    if not scope.private_owner_id or not scope.root_work_item_id:
        denied()
    workspace, actor = UUID(scope.workspace_id), UUID(scope.actor_id)
    if command == "prioritized":
        if not isinstance(value, list) or not 1 <= len(value) <= 100:
            denied()
        with owner.authorized(scope, "items.query") as reader:
            root = UUID(scope.root_work_item_id)
            if not all(within(reader, workspace, root, UUID(item)) for item in value):
                denied()
            return dispatch(reader, workspace, actor, command, value)
    if command in {"assignment", "blocker"}:
        with owner.authorized(scope, "item.get") as reader:
            getter = (
                reader.get_assignment
                if command == "assignment"
                else reader.get_work_blocker
            )
            item = str(getter(workspace, UUID(value)).work_item_id)
    elif isinstance(value, str):
        item = value
    else:
        item = value.get("change", value)["workItemId"]
    scope = replace(scope, work_item_id=item)
    if command == "apply-work-change":
        op = CHANGES[value["change"]["kind"]]
    elif command in WRITES:
        op = WRITES[command]
    elif command in READS:
        op = "item.get"
    else:
        denied()
    with owner.authorized(scope, op, write=op != "item.get") as manager:
        payload = dispatch(manager, workspace, actor, command, value)
        if "value" not in payload or payload["value"] is None:
            return payload
        result = payload["value"]
        if command in {"assignment", "blocker"} and result["workItemId"] != item:
            denied()
        if command == "capture":
            root = UUID(scope.root_work_item_id)
            if "ancestors" in result:
                result["ancestors"] = [
                    row
                    for row in result["ancestors"]
                    if row["workItemId"] == str(root)
                    or within(manager, workspace, root, UUID(row["workItemId"]))
                ]
            if any(
                not within(manager, workspace, root, UUID(row["workItemId"]))
                for row in result["prerequisites"]
            ):
                denied()
        return payload


def within(manager, workspace, root, item):
    if item == root:
        return True
    ancestors = manager.list_ancestors(workspace, item, {"limit": 200})
    return any(row.id == root for row in ancestors.items)


def handle(owner, request):
    kind = request["kind"]
    if kind == "describe":
        return owner.describe()
    scope = ManagedScope(**request["scope"])
    operation = request["operation"]
    if kind == "preflight":
        return owner.preflight(scope, operation)
    if kind == "legacy":
        return legacy(owner, scope, operation, request["payload"])
    if kind != "call":
        denied()
    return owner.call(
        scope, operation, request["payload"], operation_key=request.get("key")
    )


def main():
    if ManagedOwner is None:
        # An older standalone package must never open or migrate a sealed owner.
        if sys.stdin.buffer.readline(LIMIT + 1):
            print('{"error":"UNSUPPORTED_INTERFACE"}', flush=True)
        return
    database = Path(sys.argv[1])
    identity = database.stat()
    with open_work_manager(database) as manager:
        try:
            owner = ManagedOwner(manager)
        except WorkManagerError as exc:
            if sys.stdin.buffer.readline(LIMIT + 1):
                print(json.dumps({"error": exc.code.value}), flush=True)
            return
        while line := sys.stdin.buffer.readline(LIMIT + 1):
            if (
                len(line) > LIMIT
                or not line.endswith(b"\n")
                or not samestat(identity, database.stat())
            ):
                return
            try:
                result = {"value": handle(owner, json.loads(line))}
            except WorkManagerError as exc:
                result = {"error": exc.code.value}
            except (ValueError, TypeError, KeyError, OverflowError):
                result = {"error": "VALIDATION_ERROR"}
            data = json.dumps(
                result, ensure_ascii=False, allow_nan=False, separators=(",", ":")
            ).encode()
            if len(data) >= LIMIT:
                data = b'{"error":"RESPONSE_LIMIT_EXCEEDED"}'
            sys.stdout.buffer.write(data + b"\n")
            sys.stdout.buffer.flush()


if __name__ == "__main__":
    main()
