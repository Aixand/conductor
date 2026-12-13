"""Project Work Manager's public local operations for Conductor."""

import json
from pathlib import Path
import sys
from uuid import UUID

from work_manager import WorkManagerError, open_work_manager
from work_manager.application import export_outcome_context


def items(read):
    offset = 0
    while True:
        page = read({"limit": 200, "offset": offset})
        yield from page.items
        if not page.items or not page.has_more:
            return
        offset += len(page.items)


def capture(manager, workspace, actor, identifier):
    current = manager.get_coordination_context(workspace, identifier, {"limit": 200})
    item = current.work_item
    criteria = list(items(lambda page: manager.list_acceptance_criteria(workspace, identifier, page)))
    prerequisites = list(items(lambda page: manager.get_coordination_context(workspace, identifier, page).prerequisites))
    eligible = any(
        candidate.id == identifier and candidate.version == item.version
        for candidate in items(lambda page: manager.list_actionable_work(
            workspace, {**page, "title": item.title.value}, profile="external_consumer"
        ))
    )
    hierarchy = {}
    if item.parent_id is not None:
        types = {item_type.id: item_type.key for item_type in manager.list_work_types(workspace)}
        hierarchy["ancestors"] = [{
            "workItemId": str(ancestor.id), "version": ancestor.version,
            "definitionRevision": ancestor.definition_revision,
            "typeKey": types[ancestor.type_id], "title": ancestor.title.value,
            "expectedOutcome": ancestor.expected_outcome,
        } for ancestor in items(lambda page: manager.list_ancestors(workspace, identifier, page))]
    # Recheck the item version and dependencies after assembling the context.
    latest = manager.get_coordination_context(workspace, identifier, {"limit": 1})
    if latest.work_item.version != item.version:
        return {"error": {"code": "version_conflict", "message": "The work item changed during capture."}}
    return {"value": {
        "schema": "conductor.work-context/v1",
        "workspaceId": str(workspace), "actorId": str(actor), "workItemId": str(item.id),
        "version": item.version, "definitionRevision": item.definition_revision,
        "title": item.title.value, "description": item.description, "intent": item.intent,
        "expectedOutcome": item.expected_outcome,
        **hierarchy,
        "criteria": [{"id": str(row.id), "revision": row.criterion_revision,
                      "title": row.title, "description": row.description, "required": row.required}
                     for row in criteria],
        "references": [{"uri": row.uri, "revision": row.revision, "anchor": row.anchor}
                       for row in item.references],
        "prerequisites": [{"relationshipId": str(row.relationship.id), "workItemId": str(row.prerequisite_id),
                           "reason": row.reason_code} for row in prerequisites],
        "actionable": eligible and latest.readiness.ready,
        "readiness": {"ready": latest.readiness.ready, "unsatisfied": latest.readiness.unsatisfied_count,
                      "prerequisites": latest.readiness.prerequisite_count,
                      "explicitBlockers": latest.readiness.explicit_blocker_count},
    }}


def assignment(manager, workspace, identifier):
    value = manager.get_assignment(workspace, identifier)
    assignee = manager.get_actor(workspace, value.actor_id)
    return {"value": {
        "id": str(value.id),
        "workspaceId": str(value.workspace_id),
        "workItemId": str(value.work_item_id),
        "actorId": str(value.actor_id),
        "version": value.version,
        "role": value.role.value,
        "active": value.active and assignee.active,
    }}


def prioritized(manager, workspace, item_ids):
    remaining = set(map(UUID, item_ids))
    selected = []
    if not remaining:
        return {"value": selected}
    for item in items(lambda page: manager.get_prioritized_actionable_work(
            workspace, page, profile="external_consumer", require_planned_start=True)):
        if item.id in remaining:
            selected.append({"workItemId": str(item.id), "version": item.version})
            remaining.remove(item.id)
            if not remaining:
                break
    return {"value": selected}


def dispatch_events(manager, workspace, actor, checkpoint):
    context = {"workspace_id": workspace, "actor_id": actor}
    reset = "initial"
    if checkpoint is not None:
        try:
            page = manager.list_domain_events(
                workspace, context, cursor=checkpoint, limit=8, visibility="historical",
                filters={"subject_kinds": [
                    "workspace", "work_item", "relationship", "work_blocker",
                    "assignment", "actor",
                ]},
            )
            return {"value": {
                "checkpoint": page.position_cursor, "reset": None,
                "eventIds": [str(event.event_id) for event in page.events],
            }}
        except WorkManagerError as error:
            if str(error.code) not in {
                "EVENT_CURSOR_EXPIRED", "EVENT_STREAM_GENERATION_MISMATCH",
                "INVALID_EVENT_CURSOR",
            }:
                raise
            reset = str(error.code)
    boundary = manager.get_event_stream_boundaries(workspace, context)
    return {"value": {
        "checkpoint": boundary.latest_cursor, "reset": reset, "eventIds": [],
    }}


def lifecycle(manager, workspace, identifier):
    context = manager.get_lifecycle_context(workspace, identifier, history={"limit": 1})
    defaults = manager.get_workspace_lifecycle(workspace).defaults
    state = "paused" if context.status.id == defaults.pause_status_id else context.category.value
    transition = context.history.items[0] if context.history.items else None
    return {"value": {
        "workspaceId": str(workspace), "workItemId": str(identifier),
        "version": context.item.version, "state": state,
        "transitionVersion": transition.version if transition else None,
    }}


def blocker(manager, workspace, identifier):
    value = manager.get_work_blocker(workspace, identifier)
    return {"value": {
        "id": str(value.id), "workspaceId": str(workspace), "workItemId": str(value.work_item_id),
        "version": value.version, "title": value.title.value,
        "description": value.description, "active": value.resolved_at is None,
    }}


def review(manager, workspace, command):
    result = manager.get_work_outcome_context(
        workspace, UUID(command["workItemId"]),
        {"limit": command["limit"], "offset": command["offset"]},
    )
    return {"value": export_outcome_context(result)}


def complete(manager, workspace, actor, command):
    operation = command["operationId"]
    item = manager.complete_verified_work(
        workspace, UUID(command["workItemId"]), command["expectedVersion"],
        definition_revision=command["definitionRevision"],
        acceptance_id=UUID(command["acceptanceId"]),
        work_result_id=UUID(command["resultId"]),
        idempotency_key=operation,
        context={
            "workspace_id": workspace, "actor_id": actor,
            "correlation_id": operation, "reason": command["reason"],
        },
    )
    return {"value": {
        "workspaceId": str(workspace), "workItemId": str(item.id),
        "operationId": operation, "acceptanceId": command["acceptanceId"],
        "version": item.version, "completed": item.completed_at is not None,
    }}


def record_result(manager, workspace, actor, command):
    item = UUID(command["workItemId"])
    attempt = UUID(command["attemptId"])
    summaries = {
        "workflow": "Runner workflow result",
        "agent": "Accepted delegated work report",
        "supervisor": "Supervisor completion checkpoint",
    }
    result = manager.record_work_result(
        {
            "workspace_id": workspace,
            "work_item_id": item,
            "definition_revision": command["definitionRevision"],
            "summary": summaries[command["executionKind"]],
            "limitations": ["Review this result against the work item's acceptance criteria."],
            "references": [{
                "uri": f"urn:aixand:conductor:work-attempt:{attempt}",
                "kind": "artifact",
                "title": "Conductor execution result",
                "anchor": command["executionId"],
            }],
        },
        {"workspace_id": workspace, "actor_id": actor},
        idempotency_key=f"work-result:{attempt}",
        expected_work_item_version=command["expectedVersion"],
    )
    return {"value": {
        "workspaceId": str(result.workspace_id),
        "actorId": str(result.reported_by),
        "workItemId": str(result.work_item_id),
        "definitionRevision": result.definition_revision,
        "resultId": str(result.id),
    }}


def report_progress(manager, workspace, actor, command):
    item_id = UUID(command["workItemId"])
    result_id = UUID(command["resultId"])
    result = manager.get_work_result(workspace, result_id)
    if (result.work_item_id != item_id or
            result.definition_revision != command["definitionRevision"] or
            result.reported_by != actor):
        return {"error": {
            "code": "ACCESS_DENIED",
            "message": "The progress report requires a linked result in this work scope.",
        }}
    operation = command["operationId"]
    manager.report_work_progress(
        workspace, item_id, command["percent"], command["expectedVersion"],
        {"workspace_id": workspace, "actor_id": actor, "correlation_id": operation},
        note=f"Reviewed work result {result_id}",
        expected_definition_revision=command["definitionRevision"],
        idempotency_key=operation,
    )
    return {"value": {
        "workspaceId": str(workspace),
        "actorId": str(actor),
        "workItemId": str(item_id),
        "operationId": operation,
        "percent": command["percent"],
    }}


def main():
    database, scope, caller, command, input_json = sys.argv[1:]
    workspace, actor = UUID(scope), UUID(caller)
    value = json.loads(input_json)
    try:
        with open_work_manager(Path(database)) as manager:
            if command in {"capture", "assignment", "prioritized", "lifecycle", "review", "blocker", "dispatch-events"} and not manager.get_actor(workspace, actor).active:
                payload = {"error": {"code": "ACTOR_INACTIVE", "message": "The configured Work Manager actor is inactive."}}
            elif command == "capture":
                payload = capture(manager, workspace, actor, UUID(value))
            elif command == "assignment":
                payload = assignment(manager, workspace, UUID(value))
            elif command == "prioritized":
                payload = prioritized(manager, workspace, value)
            elif command == "dispatch-events":
                payload = dispatch_events(manager, workspace, actor, value)
            elif command == "lifecycle":
                payload = lifecycle(manager, workspace, UUID(value))
            elif command == "blocker":
                payload = blocker(manager, workspace, UUID(value))
            elif command == "review":
                payload = review(manager, workspace, value)
            elif command == "complete":
                payload = complete(manager, workspace, actor, value)
            elif command == "record-result":
                payload = record_result(manager, workspace, actor, value)
            elif command == "report-progress":
                payload = report_progress(manager, workspace, actor, value)
            else:
                raise ValueError("Unknown Work Manager operation")
    except WorkManagerError as error:
        payload = {"error": {"code": str(error.code), "message": str(error)}}
    print(json.dumps(payload))


if __name__ == "__main__":
    main()
