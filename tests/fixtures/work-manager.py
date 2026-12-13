"""Create or change disposable work items using the Work Manager public API."""

import json
from pathlib import Path
import sqlite3
import sys
from uuid import UUID

from work_manager import open_work_manager


with open_work_manager(Path(sys.argv[1])) as manager:
    if sys.argv[2] in {"seed", "seed-project"}:
        defaults = manager.initialize_storage().defaults
        workspace = defaults.workspace_id

        def item(title):
            return manager.create_work_item({"title": title})

        def prepare(work):
            return manager.triage_work_item(workspace, work.id, {"maturity": "prepared", "disposition": "selected"}, work.version)

        ready = item("Review a report")
        manager.create_acceptance_criterion(workspace, ready.id, {"title": "Report exists", "required": True}, ready.definition_revision)
        ready = prepare(manager.get_work_item(workspace, ready.id))
        project = None
        if sys.argv[2] == "seed-project":
            project_type = manager.resolve_work_type_by_key(workspace, "project")
            project = manager.create_work_item({"title": "Report project", "type_id": project_type.id})
            project = manager.set_expected_outcome(workspace, project.id, "Publish the reviewed report", project.version)
            ready = manager.move_work_item(workspace, ready.id, project.id, ready.version)
        blocked = prepare(item("Review blocked work"))
        race = prepare(item("Check readiness again"))
        prerequisite = item("Prepare the input")
        manager.add_dependency(workspace, blocked.id, prerequisite.id)
        blocked = manager.get_work_item(workspace, blocked.id)
        assignment = manager.assign_work_item(workspace, blocked.id, defaults.system_actor_id)
        agent = manager.create_actor({"kind": "agent", "key": "fixture-agent", "name": "Fixture agent"})

        def route(title):
            work = item(title)
            manager.create_acceptance_criterion(
                workspace, work.id, {"title": "Report satisfies the work", "required": True}, work.definition_revision,
            )
            work = prepare(manager.get_work_item(workspace, work.id))
            assigned = manager.assign_work_item(workspace, work.id, agent.id)
            return {"id": str(work.id), "version": work.version,
                    "assignment": {"id": str(assigned.id), "expectedVersion": assigned.version}}

        print(json.dumps({"workspace": str(workspace), "actor": str(defaults.system_actor_id),
                          "project": str(project.id) if project else None,
                          "ready": {"id": str(ready.id), "version": ready.version},
                          "blocked": {"id": str(blocked.id), "version": blocked.version},
                          "race": {"id": str(race.id), "version": race.version},
                          "assignment": {"id": str(assignment.id), "version": assignment.version},
                          "assignedActor": str(agent.id),
                          "agent": route("Prepare assigned work"),
                          "supervisor": route("Review assigned work"),
                          "prerequisite": str(prerequisite.id)}))
    else:
        workspace, identifier = map(UUID, sys.argv[3:5])
        work = manager.get_work_item(workspace, identifier)
        if sys.argv[2] == "edit":
            manager.update_work_item(workspace, identifier, {"description": "Operator edited the work"}, work.version)
        elif sys.argv[2] == "complete":
            manager.complete_work_item(workspace, identifier, work.version)
        elif sys.argv[2] == "start":
            manager.start_work_item(workspace, identifier, work.version)
        elif sys.argv[2] == "pause":
            manager.pause_work_item(workspace, identifier, work.version)
        elif sys.argv[2] == "cancel":
            manager.cancel_work_item(workspace, identifier, work.version)
        elif sys.argv[2] == "prune-events":
            with sqlite3.connect(sys.argv[1]) as connection:
                connection.execute(
                    "UPDATE event_stream SET earliest_sequence = "
                    "(SELECT MAX(sequence) FROM event_outbox)"
                )
        elif sys.argv[2] == "block":
            blocker = manager.create_work_blocker(workspace, identifier, {"title": "New prerequisite issue"})
            print(json.dumps({"id": str(blocker.id), "version": blocker.version}))
        elif sys.argv[2] == "resolve-block":
            blocker = manager.get_work_blocker(workspace, UUID(sys.argv[5]))
            resolved = manager.resolve_work_blocker(workspace, blocker.id, blocker.version)
            print(json.dumps({"id": str(resolved.id), "version": resolved.version}))
        elif sys.argv[2] == "reopen":
            reopened = manager.reopen_work_item(workspace, identifier, work.version, disposition="selected", reason="Deliberate retry")
            print(json.dumps({"version": reopened.version}))
        elif sys.argv[2] == "verify":
            criterion = manager.list_acceptance_criteria(workspace, identifier).items[0]
            result = manager.get_latest_work_result(workspace, identifier)
            scope = {"work_item_id": identifier, "definition_revision": work.definition_revision}
            evidence = manager.register_evidence({
                **scope, "kind": "attestation", "title": "Reviewed report", "summary": "The recorded report satisfies the criterion.",
                "claim": "supporting", "work_result_id": result.id, "criterion_ids": [criterion.id],
            })
            manager.assess_acceptance_criterion({
                **scope, "criterion_id": criterion.id, "criterion_revision": criterion.criterion_revision,
                "result": "satisfied", "rationale": "Reviewed the supporting report",
                "evidence_ids": [evidence.id], "expected_assessment_id": None,
            })
            assessment = manager.assess_work_outcome({
                **scope, "result": "achieved", "work_result_id": result.id,
                "rationale": "Required report criterion is satisfied", "expected_assessment_id": None,
            })
            approved = manager.accept_work_outcome(workspace, identifier, {
                "definition_revision": work.definition_revision, "expected_acceptance_id": None,
                "outcome_assessment_id": assessment.id, "work_result_id": result.id,
            })
            print(json.dumps({"acceptanceId": str(approved.id), "evidenceId": str(evidence.id)}))
        elif sys.argv[2] == "priority":
            changed = manager.set_work_priority(workspace, identifier, sys.argv[5], work.version)
            print(json.dumps({"version": changed.version, "definitionRevision": changed.definition_revision}))
        elif sys.argv[2] == "edit-assignment":
            assignment = manager.get_assignment(workspace, UUID(sys.argv[5]))
            manager.update_assignment(workspace, assignment.id, {"metadata": {"change": "operator edit"}}, assignment.version)
        elif sys.argv[2] == "operator-progress":
            changed = manager.report_work_progress(workspace, identifier, int(sys.argv[5]), work.version)
            print(json.dumps({"version": changed.version, "percent": changed.progress.percent}))
        elif sys.argv[2] == "results":
            results = manager.list_work_results(workspace, identifier)
            print(json.dumps({
                "version": work.version, "statusId": str(work.status_id),
                "completed": work.completed_at is not None,
                "priority": work.planning.priority.value if work.planning else "none",
                "percent": work.progress.percent if work.progress else None,
                "results": [
                    {"id": str(row.id), "references": [{"uri": ref.uri, "anchor": ref.anchor} for ref in row.references]}
                    for row in results.items
                ],
            }))
        else:
            raise ValueError("Unknown fixture command")
