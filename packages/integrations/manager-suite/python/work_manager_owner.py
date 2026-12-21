"""Project Work Manager's public local operations for Conductor."""

from inspect import signature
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
    return {"value": assignment_snapshot(value, value.active and assignee.active)}


def assignment_snapshot(value, active):
    return {
        "id": str(value.id),
        "workspaceId": str(value.workspace_id),
        "workItemId": str(value.work_item_id),
        "actorId": str(value.actor_id),
        "version": value.version,
        "role": value.role.value,
        "active": active,
    }


def reassignment_assignment(manager, workspace, command):
    if UUID(command["workspaceId"]) != workspace:
        return None
    current = manager.get_assignment(workspace, UUID(command["assignmentId"]))
    return current if current.work_item_id == UUID(command["workItemId"]) else None


def reassignment_target(manager, workspace, command):
    if "expected_work_version" not in signature(manager.reassign_work_responsibility).parameters:
        return {"error": {"code": "work_manager_upgrade_required", "message": "Install a Work Manager with versioned reassignment."}}
    current = reassignment_assignment(manager, workspace, command)
    if current is None or not current.active:
        return {"error": {"code": "assignment_scope", "message": "Choose an active assignment on this work item."}}
    for actor_id in command["replacementActorIds"]:
        if not manager.get_actor(workspace, UUID(actor_id)).active:
            return {"error": {"code": "assignment_scope", "message": "Choose an active replacement actor in this workspace."}}
    item = manager.get_work_item(workspace, current.work_item_id)
    return {"value": {**assignment_snapshot(current, current.active), "workVersion": item.version}}


def reassign(manager, workspace, actor, command, *, lookup):
    current = reassignment_assignment(manager, workspace, command)
    if current is None:
        return {"error": {"code": "assignment_scope", "message": "The assignment belongs to a different work item or workspace."}}
    new_actor = UUID(command["newActorId"])
    receipt = {key: command[key] for key in ("operationId", "workspaceId", "workItemId", "assignmentId", "newActorId")}
    receipt["kind"] = "work_reassignment"
    work_precondition = {}
    if "expectedWorkVersion" in command:
        receipt["expectedWorkVersion"] = command["expectedWorkVersion"]
        work_precondition = {"work_item_id": current.work_item_id,
                             "expected_work_version": command["expectedWorkVersion"]}
    method = manager.get_reassignment_receipt if lookup else manager.reassign_work_responsibility
    try:
        result = method(
            workspace, current.id, new_actor, command["expectedVersion"],
            {"workspace_id": workspace, "actor_id": actor},
            idempotency_key=command["operationId"], reason=command["reason"],
            **work_precondition,
        )
    except WorkManagerError as error:
        if lookup:
            raise
        return {"value": {**receipt, "status": "failed", "replacementAssignmentId": None,
                          "error": {"code": str(error.code), "message": str(error)}}}
    if result is None:
        return {"value": None}
    replacement = result.new_assignment
    if (result.previous_assignment.id != current.id or replacement.actor_id != new_actor
            or replacement.work_item_id != current.work_item_id or replacement.workspace_id != workspace):
        return {"error": {"code": "owner_receipt", "message": "Work Manager returned a different assignment."}}
    return {"value": {**receipt, "status": "completed", "replacementAssignmentId": str(replacement.id)}}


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


def verify_work_acceptance(manager, workspace, actor, command):
    if UUID(command["workspaceId"]) != workspace or not manager.get_actor(workspace, actor).active:
        return {"error": {"code": "assignment_scope", "message": "The requested Work verification is outside the configured owner scope."}}
    if not hasattr(manager, "get_independent_work_acceptance"):
        return {"error": {"code": "work_manager_upgrade_required", "message": "Install a Work Manager with independent outcome verification."}}
    record = manager.get_independent_work_acceptance(
        workspace, UUID(command["workItemId"]), command["definitionRevision"], UUID(command["reviewerId"])
    )
    return {"value": None if record is None else {
        "workspaceId": str(record.workspace_id), "workItemId": str(record.work_item_id),
        "definitionRevision": record.definition_revision, "reviewerId": str(record.decided_by),
        "acceptanceId": str(record.id), "workResultId": str(record.work_result_id),
        "sequence": record.sequence,
    }}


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


def reopen_receipt(manager, workspace, actor, command):
    item = UUID(command["workItemId"])
    operation = command["operationId"]
    rows = manager.get_correlated_activity(workspace, operation, {
        "resource_kind": "work_item", "resource_id": item, "actor_id": actor,
        "event_type": "work_item.reopened", "limit": 2,
    })
    if not rows.items:
        return None
    event = rows.items[0]
    change = event.changes.get("lifecycle", {})
    state = change.get("to_status", {}).get("category")
    version = command["expectedVersion"] + 1
    if (len(rows.items) != 1 or event.reason != command["reason"] or
            event.workspace_id != workspace or event.actor_id != actor or
            event.target.id != item or event.event_type.value != "work_item.reopened" or
            event.correlation_id != operation or change.get("version") != version or
            change.get("from_status", {}).get("category") != "completed" or
            state not in {"pending", "active"}):
        return {"error": {"code": "owner_receipt", "message": "Work Manager retained a different reopen decision."}}
    return {"value": {
        "workspaceId": str(workspace), "actorId": str(actor), "workItemId": str(item),
        "operationId": operation, "acceptanceId": command["acceptanceId"],
        "expectedVersion": command["expectedVersion"], "version": version,
        "activityId": str(event.id), "state": state,
    }}


def review_work_change(manager, workspace, actor, change):
    item = manager.get_work_item(workspace, UUID(change["workItemId"]))
    if item.version != change["expectedVersion"]:
        return {
            "error": {
                "code": "version_conflict",
                "message": "The reviewed work version changed.",
            }
        }
    if change["kind"] == "blocker":
        value = manager.get_work_blocker(workspace, UUID(change["blockerId"]))
        if (
            value.work_item_id != item.id
            or value.version != change["expectedBlockerVersion"]
            or value.resolved_at is not None
        ):
            return {
                "error": {
                    "code": "blocker_conflict",
                    "message": "The reviewed blocker is no longer active on this work item.",
                }
            }
    elif change["kind"] in {"assign", "reassign", "assignment"}:
        if change["kind"] in {"assign", "reassign"}:
            method = (
                manager.assign_work_item
                if change["kind"] == "assign"
                else manager.reassign_work_responsibility
            )
            if "expected_work_version" not in signature(method).parameters:
                return {
                    "error": {
                        "code": "work_manager_upgrade_required",
                        "message": "Install a Work Manager with versioned assignments.",
                    }
                }
        if change["kind"] != "assign":
            assignment = manager.get_assignment(workspace, UUID(change["assignmentId"]))
            if (
                assignment.work_item_id != item.id
                or assignment.version != change["expectedAssignmentVersion"]
                or not assignment.active
                or assignment.role.value != "assignee"
                or str(assignment.actor_id) != change["fromActorId"]
                or str(assignment.actor_id) == change["toActorId"]
            ):
                return {
                    "error": {
                        "code": "assignment_conflict",
                        "message": "The reviewed assignee assignment changed.",
                    }
                }
        replacement = manager.get_actor(workspace, UUID(change["toActorId"]))
        if not replacement.active:
            return {
                "error": {
                    "code": "assignment_conflict",
                    "message": "Choose an active replacement assignee.",
                }
            }
    elif (
        change["fromDisposition"] != item.disposition.value
        or change["toDisposition"] == item.disposition.value
    ):
        return {
            "error": {
                "code": "disposition_conflict",
                "message": "Choose a different disposition from the current state.",
            }
        }
    return {
        "value": {
            "workspaceId": str(workspace),
            "actorId": str(actor),
            "change": change,
        }
    }


def work_change_receipt(manager, workspace, actor, command):
    change = command["change"]
    kind = change["kind"]
    is_blocker = kind == "blocker"
    if kind in {"assign", "reassign", "assignment"}:
        return assignment_change_receipt(manager, workspace, actor, command)
    resource_kind = "work_blocker" if is_blocker else "work_item"
    resource = UUID(change["blockerId"] if is_blocker else change["workItemId"])
    event_type = (
        "work_blocker.resolved" if is_blocker else "work_item.disposition_changed"
    )
    operation = command["operationId"]
    rows = manager.get_correlated_activity(
        workspace,
        operation,
        {
            "resource_kind": resource_kind,
            "resource_id": resource,
            "actor_id": actor,
            "event_type": event_type,
            "limit": 2,
        },
    )
    if not rows.items:
        return None
    event = rows.items[0]
    changes = event.changes
    version = (
        change["expectedBlockerVersion"] if is_blocker else change["expectedVersion"]
    )
    facts = {"kind": kind, "expected_version": change["expectedVersion"]}
    valid_change = (
        changes.get("work_item_id", {}).get("after") == change["workItemId"]
        and changes.get("resolution_reason", {}).get("after") == command["reason"]
        and changes.get("resolved_by", {}).get("after") == str(actor)
        and bool(changes.get("resolved_at", {}).get("after"))
        if is_blocker
        else changes.get("disposition")
        == {
            "before": change["fromDisposition"],
            "after": change["toDisposition"],
        }
    )
    if (
        len(rows.items) != 1
        or event.reason != command["reason"]
        or not valid_change
        or event.workspace_id != workspace
        or event.actor_id != actor
        or event.target.id != resource
        or event.target.kind.value != resource_kind
        or event.event_type.value != event_type
        or event.correlation_id != operation
        or changes.get("reviewed_override", {}).get("after") != facts
        or changes.get("version") != {"before": version, "after": version + 1}
    ):
        return {
            "error": {
                "code": "owner_receipt",
                "message": "Work Manager retained a different reviewed override.",
            }
        }
    return {
        "value": {
            "workspaceId": str(workspace),
            "actorId": str(actor),
            "change": change,
            "operationId": operation,
            "activityId": str(event.id),
            "resultingVersion": version + 1,
        }
    }


def assignment_change_receipt(manager, workspace, actor, command):
    change = command["change"]
    operation = command["operationId"]
    creating = change["kind"] == "assign"
    event_type = "assignment.created" if creating else "assignment.reassigned"
    rows = manager.get_correlated_activity(
        workspace,
        operation,
        {
            "resource_kind": "assignment",
            "actor_id": actor,
            "event_type": event_type,
            "limit": 2,
        },
    )
    if not rows.items:
        return None
    event = rows.items[0]
    changes = event.changes
    responsibility = changes.get("responsibility", {})
    before = responsibility.get("before") or {}
    replacement = responsibility.get("after") or {}
    ended = changes.get("ended_assignment", {}).get("after") or {}
    work_version = change["expectedVersion"]
    subject = {
        "workspace_id": str(workspace),
        "work_item_id": change["workItemId"],
        "role": "assignee",
    }
    valid_version = (
        changes.get("reviewed_override", {}).get("after")
        == {"kind": "assignment", "expected_version": work_version}
        if change["kind"] == "assignment"
        else changes.get("expected_work_version", {}).get("after") == work_version
    )
    expected = change.get("expectedAssignmentVersion", 0)
    valid_previous = (
        not before and not ended
        if creating
        else (
            all(
                row.get(key) == value
                for row in (before, ended)
                for key, value in subject.items()
            )
            and before.get("id") == change["assignmentId"]
            and before.get("version") == expected
            and before.get("actor_id") == change["fromActorId"]
            and before.get("ended_at") is None
            and ended.get("id") == before["id"]
            and ended.get("actor_id") == before["actor_id"]
            and ended.get("version") == expected + 1
            and bool(ended.get("ended_at"))
            and ended.get("ended_by") == str(actor)
            and ended.get("end_reason") == command["reason"]
        )
    )
    if (
        len(rows.items) != 1
        or event.reason != command["reason"]
        or event.workspace_id != workspace
        or event.actor_id != actor
        or event.target.kind.value != "assignment"
        or event.event_type.value != event_type
        or event.correlation_id != operation
        or not valid_version
        or not valid_previous
        or any(replacement.get(key) != value for key, value in subject.items())
        or replacement.get("id") != str(event.target.id)
        or replacement["id"] == before.get("id")
        or replacement.get("actor_id") != change["toActorId"]
        or replacement.get("created_by") != str(actor)
        or replacement.get("ended_at") is not None
        or replacement.get("version") != 1
    ):
        return {
            "error": {
                "code": "owner_receipt",
                "message": "Work Manager retained a different assignment change.",
            }
        }
    return {
        "value": {
            "workspaceId": str(workspace),
            "actorId": str(actor),
            "change": change,
            "operationId": operation,
            "activityId": str(event.id),
            "resultingVersion": expected + 1,
            ("createdAssignment" if creating else "replacementAssignment"): {
                "id": replacement["id"],
                "version": replacement["version"],
            },
        }
    }


def apply_work_change(manager, workspace, actor, command):
    retained = work_change_receipt(manager, workspace, actor, command)
    if retained is not None:
        return retained
    change = command["change"]
    context = {
        "workspace_id": workspace,
        "actor_id": actor,
        "correlation_id": command["operationId"],
    }
    subject = (workspace, UUID(change["workItemId"]))
    try:
        if change["kind"] == "assign":
            manager.assign_work_item(
                *subject,
                UUID(change["toActorId"]),
                context,
                expected_work_version=change["expectedVersion"],
                idempotency_key=command["operationId"],
                reason=command["reason"],
            )
        elif change["kind"] == "reassign":
            manager.reassign_work_responsibility(
                workspace,
                UUID(change["assignmentId"]),
                UUID(change["toActorId"]),
                change["expectedAssignmentVersion"],
                context,
                work_item_id=subject[1],
                expected_work_version=change["expectedVersion"],
                idempotency_key=command["operationId"],
                reason=command["reason"],
            )
        elif change["kind"] == "blocker" and hasattr(manager, "waive_work_blocker"):
            manager.waive_work_blocker(
                *subject,
                UUID(change["blockerId"]),
                change["expectedVersion"],
                change["expectedBlockerVersion"],
                context,
                reason=command["reason"],
            )
        elif change["kind"] == "disposition" and hasattr(
            manager, "override_work_disposition"
        ):
            manager.override_work_disposition(
                *subject,
                change["expectedVersion"],
                change["fromDisposition"],
                change["toDisposition"],
                context,
                reason=command["reason"],
            )
        elif change["kind"] == "assignment" and hasattr(
            manager, "override_work_assignment"
        ):
            manager.override_work_assignment(
                *subject,
                change["expectedVersion"],
                UUID(change["assignmentId"]),
                change["expectedAssignmentVersion"],
                UUID(change["fromActorId"]),
                UUID(change["toActorId"]),
                context,
                reason=command["reason"],
            )
        else:
            return {
                "error": {
                    "code": "work_manager_upgrade_required",
                    "message": "Install a Work Manager that supports exact reviewed overrides.",
                }
            }
    except WorkManagerError as error:
        if str(error.code) != "VERSION_CONFLICT":
            raise
        recovered = work_change_receipt(manager, workspace, actor, command)
        if recovered is not None:
            return recovered
        raise
    return work_change_receipt(manager, workspace, actor, command) or {
        "error": {
            "code": "owner_receipt",
            "message": "Work Manager did not retain the override activity.",
        }
    }


def reopen(manager, workspace, actor, command):
    retained = reopen_receipt(manager, workspace, actor, command)
    if retained is not None:
        return retained
    if "expected_acceptance_id" not in signature(manager.reopen_work_item).parameters:
        return {"error": {"code": "work_manager_upgrade_required",
                          "message": "Install a Work Manager that can verify acceptance atomically during reopen."}}
    try:
        manager.reopen_work_item(
            workspace, UUID(command["workItemId"]), command["expectedVersion"],
            {"workspace_id": workspace, "actor_id": actor, "correlation_id": command["operationId"]},
            reason=command["reason"], expected_acceptance_id=UUID(command["acceptanceId"]),
        )
    except WorkManagerError as error:
        if str(error.code) != "VERSION_CONFLICT":
            raise
        recovered = reopen_receipt(manager, workspace, actor, command)
        if recovered is not None:
            return recovered
        raise
    return reopen_receipt(manager, workspace, actor, command) or {"error": {
        "code": "owner_receipt", "message": "Work Manager did not retain the reopen activity.",
    }}


_EXCEPTION_BINDING = {
    "work_item_id": "workItemId", "work_item_version": "expectedVersion",
    "definition_revision": "definitionRevision", "expected_acceptance_id": "expectedAcceptanceId",
    "outcome_assessment_id": "outcomeAssessmentId", "work_result_id": "resultId",
    "verification_digest": "verificationDigest",
}
_EXCEPTION_UPGRADE = {"error": {"code": "work_manager_upgrade_required",
                               "message": "Install a Work Manager with atomic acceptance-exception review fences."}}


def exception_target(manager, workspace, actor, work):
    read = getattr(manager, "get_acceptance_exception_target", None)
    if read is None:
        return _EXCEPTION_UPGRADE
    scoped = read(workspace, UUID(work), {"workspace_id": workspace, "actor_id": actor})
    return {"value": {
        **{field: scoped[name] for name, field in _EXCEPTION_BINDING.items()},
        "workspaceId": scoped["workspace_id"], "actorId": scoped["actor_id"],
        "outcomeResult": scoped["outcome_result"], "verificationStatus": scoped["verification_status"],
    }}


def exception_receipt(manager, workspace, actor, command):
    operation = command["operationId"]
    rows = manager.get_correlated_activity(workspace, operation, {
        "resource_kind": "outcome_acceptance", "actor_id": actor,
        "event_type": "outcome.accepted_with_exception", "limit": 2,
    })
    if not rows.items:
        return None
    event = rows.items[0]
    retained = event.changes.get("exception_review", {}).get("after")
    expected = {name: command[field] for name, field in _EXCEPTION_BINDING.items()}
    if (len(rows.items) != 1 or event.workspace_id != workspace or event.actor_id != actor or
            event.event_type.value != "outcome.accepted_with_exception" or
            event.reason != command["reason"] or event.correlation_id != operation or retained != expected):
        return {"error": {"code": "owner_receipt", "message": "Work Manager retained a different acceptance exception."}}
    return {"value": {
        **{field: command[field] for field in _EXCEPTION_BINDING.values()},
        "workspaceId": str(workspace), "actorId": str(actor), "operationId": operation,
        "acceptanceId": str(event.target.id), "activityId": str(event.id), "state": "accepted_with_exception",
    }}


def accept_with_exception(manager, workspace, actor, command):
    retained = exception_receipt(manager, workspace, actor, command)
    if retained is not None:
        return retained
    accept = manager.accept_work_outcome_with_exception
    if not {"expected_work_item_version", "expected_verification_digest"} <= signature(accept).parameters.keys():
        return _EXCEPTION_UPGRADE
    try:
        accept(
            workspace, UUID(command["workItemId"]),
            {"definition_revision": command["definitionRevision"],
             "expected_acceptance_id": UUID(command["expectedAcceptanceId"]) if command["expectedAcceptanceId"] else None,
             "outcome_assessment_id": UUID(command["outcomeAssessmentId"]),
             "work_result_id": UUID(command["resultId"]), "reason": command["reason"]},
            {"workspace_id": workspace, "actor_id": actor, "correlation_id": command["operationId"]},
            expected_work_item_version=command["expectedVersion"],
            expected_verification_digest=command["verificationDigest"],
        )
    except WorkManagerError as error:
        if str(error.code) not in {"VERSION_CONFLICT", "ACCEPTANCE_CONFLICT"}:
            raise
        retained = exception_receipt(manager, workspace, actor, command)
        if retained is not None:
            return retained
        raise
    return exception_receipt(manager, workspace, actor, command) or {"error": {
        "code": "owner_receipt", "message": "Work Manager did not retain the acceptance exception.",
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


def dispatch(manager, workspace, actor, command, value):
    if command in {"capture", "assignment", "prioritized", "lifecycle", "review", "blocker", "dispatch-events", "inspect-reopen", "review-work-change", "inspect-work-change", "apply-work-change", "acceptance-exception-target", "inspect-acceptance-exception", "reassignment-target"} and not manager.get_actor(workspace, actor).active:
        payload = {"error": {"code": "ACTOR_INACTIVE", "message": "The configured Work Manager actor is inactive."}}
    elif command == "capture":
        payload = capture(manager, workspace, actor, UUID(value))
    elif command == "assignment":
        payload = assignment(manager, workspace, UUID(value))
    elif command == "reassignment-target":
        payload = reassignment_target(manager, workspace, value)
    elif command in {"reassign", "inspect-reassignment"}:
        payload = reassign(manager, workspace, actor, value, lookup=command == "inspect-reassignment")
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
    elif command == "verify-work-acceptance":
        payload = verify_work_acceptance(manager, workspace, actor, value)
    elif command == "complete":
        payload = complete(manager, workspace, actor, value)
    elif command == "reopen":
        payload = reopen(manager, workspace, actor, value)
    elif command == "inspect-reopen":
        payload = reopen_receipt(manager, workspace, actor, value) or {"value": None}
    elif command == "review-work-change":
        payload = review_work_change(manager, workspace, actor, value)
    elif command == "apply-work-change":
        payload = apply_work_change(manager, workspace, actor, value)
    elif command == "inspect-work-change":
        payload = work_change_receipt(manager, workspace, actor, value) or {"value": None}
    elif command == "acceptance-exception-target":
        payload = exception_target(manager, workspace, actor, value)
    elif command == "accept-with-exception":
        payload = accept_with_exception(manager, workspace, actor, value)
    elif command == "inspect-acceptance-exception":
        payload = exception_receipt(manager, workspace, actor, value) or {"value": None}
    elif command == "record-result":
        payload = record_result(manager, workspace, actor, value)
    elif command == "report-progress":
        payload = report_progress(manager, workspace, actor, value)
    else:
        raise ValueError("Unknown Work Manager operation")
    return payload


def main():
    database, scope, caller, command, input_json = sys.argv[1:]
    workspace, actor = UUID(scope), UUID(caller)
    value = json.loads(input_json)
    try:
        with open_work_manager(Path(database)) as manager:
            # Sealed installations are accessible only via the managed adapter.
            if hasattr(getattr(manager, "storage", None), "owner_transaction"):
                from work_manager.managed import ManagedOwner
                if ManagedOwner(manager).describe()["private_owner_id"]:
                    print(json.dumps({"error": {"code": "ACCESS_DENIED", "message": "Use the managed Work host."}}))
                    return
            payload = dispatch(manager, workspace, actor, command, value)
    except WorkManagerError as error:
        payload = {"error": {"code": str(error.code), "message": str(error)}}
    print(json.dumps(payload))


if __name__ == "__main__":
    main()
