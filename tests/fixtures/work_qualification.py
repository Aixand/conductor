"""Protocol qualification for managed development using the disposable Sentinel fixture.

Invoked by Sentinel's qualification/work runner inside a fresh stack. All calls
go to a real Work host or the delegated task reporter, including the assertions
on owner records. Never load user settings from an installed Suite.
"""

from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json
import sqlite3
from contextlib import closing
from pathlib import Path
import subprocess
import time
from uuid import uuid4

from host import Host, HostFailure


def uid():
    return str(uuid4())


def future(seconds):
    return (datetime.now(timezone.utc) + timedelta(seconds=seconds)).isoformat(
        timespec="milliseconds"
    )


def require_refusal(call, *statuses):
    try:
        call()
    except HostFailure as failure:
        assert failure.status in statuses, (failure.code, failure.status)
        return
    raise AssertionError("Expected refusal by the managed owner")


def command(**payload):
    return {"operationKey": uid(), "bindingRevision": 1, **payload}


def plan_ref(plan):
    return {k: plan[k] for k in ("runPlanId", "planRevision", "planDigest")}


def members(run):
    indexed = {m["workItemId"]: m for m in run["members"]}
    assert len(indexed) == len(run["members"])
    return indexed


def source(*items):
    if not items:
        return {"kind": "project"}
    return {
        "kind": "task" if len(items) == 1 else "selection",
        "workItemIds": list(items),
    }


class Project:
    def __init__(self, host, binding):
        self.host = host
        self.binding = binding
        self.ancestors = self.read("project.get")["ancestorIds"]

    def read(self, action, **payload):
        return self.host.call(action, payload, self.binding)

    def write(self, action, **payload):
        return self.read(action, **command(**payload))

    def item(self, item):
        return self.read("item.get", workItemId=item)

    def change(self, item, action, **payload):
        row = self.item(item)
        return self.write(
            action,
            workItemId=item,
            expectedVersion=row["version"],
            definitionRevision=row["definitionRevision"],
            **payload,
        )

    def create(self, name, *, agent=False, review=True):
        result = self.write(
            "item.create",
            title="work-case-" + name,
            typeKey="task",
            disposition="backlog",
            expectedOutcome="Demonstrate " + name,
            criteria=[{"title": "Prove " + name, "required": True}],
        )
        item = result["id"]
        if agent:
            self.change(
                item,
                "assignment.create",
                actorId=self.host.profile["actorId"],
                role="assignee",
            )
        if review:
            self.change(
                item,
                "assignment.create",
                actorId=self.host.env["WORK_REVIEWER_ACTOR_ID"],
                role="reviewer",
            )
        self.change(
            item,
            "item.prepare",
            maturity="prepared",
            disposition="selected",
            reason="Approved fixture scope",
        )
        return item

    def depends(self, item, prerequisite):
        self.change(
            item,
            "item.relate",
            kind="depends_on",
            targetId=prerequisite,
            targetVersion=self.item(prerequisite)["version"],
            reason="Required before execution",
        )
        assert prerequisite in self.item(item)["prerequisiteIds"]

    def preview(self, *items, mode="automatic", target="report", **extra):
        return self.write(
            "plans.preview", source=source(*items), targetId=target, mode=mode, **extra
        )

    def approve(self, plan):
        assert not plan["diagnostics"], plan["diagnostics"]
        approved = self.write("plans.approve", **plan_ref(plan))
        assert approved["state"] == "ready"
        return approved

    def start(self, plan):
        request = command(**plan_ref(self.approve(plan)))
        run = self.read("plans.start", **request)
        assert self.read("plans.start", **request)["runId"] == run["runId"]
        assert (
            self.read("operation.get", operationKey=request["operationKey"])["state"]
            == "completed"
        )
        return run

    def tick(self):
        self.read("bindings.renew", ancestors=self.ancestors)

    def run(self, run):
        return self.read("runs.get", runId=run["runId"])

    def wait(self, run, condition, *, timeout=180):
        stop = time.monotonic() + timeout
        while True:
            self.tick()
            current = self.run(run)
            if condition(current):
                return current
            if time.monotonic() > stop:
                raise AssertionError(
                    (
                        current["state"],
                        current.get("waitReason"),
                        [
                            (m["state"], m.get("waitReason"))
                            for m in current["members"][:10]
                        ],
                    )
                )
            time.sleep(0.6)

    def control(self, run, action, **payload):
        current = self.run(run)
        for attempt in range(3):
            try:
                return self.write(
                    "runs." + action,
                    runId=run["runId"],
                    expectedVersion=current["version"],
                    **payload,
                )
            except HostFailure as failure:
                if action != "cancel" or failure.code != "conflict" or attempt == 2:
                    raise
                # A live observation can advance the version between read and
                # cancel. Reconfirm scope and retry only that precise conflict.
                newer = self.run(run)
                if newer["version"] <= current["version"] or plan_ref(newer) != plan_ref(current):
                    raise
                current = newer


def review(operator, reviewer, item, *, stale=False, exception=False):
    """Prove author exclusion and require independent, current evidence."""
    row = operator.item(item)
    criterion = row["criteria"][0]
    result = max(row["results"], key=lambda x: x["sequence"])
    assert result["definitionRevision"] == row["definitionRevision"]
    assert result["reportedBy"] != reviewer.host.profile["actorId"]

    def evidence():
        return operator.change(
            item,
            "evidence.register",
            workResultId=result["id"],
            criterionIds=[criterion["id"]],
            claim="inconclusive" if exception else "supporting",
            title="Check independently recorded output",
            kind="inspection",
            summary="Reviewed the execution receipt and outcome.",
        )

    proof = evidence()
    arguments = dict(
        workResultId=result["id"],
        criterionId=criterion["id"],
        criterionRevision=criterion["criterionRevision"],
        expectedAssessmentId=None,
        result="inconclusive" if exception else "satisfied",
        evidenceIds=[proof["id"]],
        rationale="Compare the recorded result against the approved criterion.",
    )
    require_refusal(
        lambda: operator.change(item, "outcome.assess", **arguments), 403, 409
    )
    if stale:
        operator.change(
            item,
            "evidence.withdraw",
            evidenceId=proof["id"],
            evidenceVersion=proof["version"],
            reason="Superseded proof",
        )
        require_refusal(
            lambda: reviewer.change(item, "outcome.assess", **arguments),
            403,
            404,
            409,
            422,
        )
        proof = evidence()
        arguments["evidenceIds"] = [proof["id"]]
    assessed = reviewer.change(item, "outcome.assess", **arguments)
    outcome = reviewer.change(
        item,
        "outcome.assess",
        workResultId=result["id"],
        result="inconclusive" if exception else "achieved",
        rationale="Reviewed the delivered outcome and criterion.",
        evidenceIds=[proof["id"]],
        expectedAssessmentId=None,
        criterionAssessmentIds=[assessed["id"]],
    )
    decision = dict(
        workResultId=result["id"],
        outcomeAssessmentId=outcome["id"],
        expectedAcceptanceId=None,
        reason="Independent review of final receipt",
    )
    require_refusal(
        lambda: operator.change(item, "outcome.accept", **decision), 403, 409
    )
    if exception:
        digest = reviewer.item(item)["verificationDigest"]
        require_refusal(
            lambda: reviewer.change(
                item, "outcome.exception", verificationDigest="0" * 64, **decision
            ),
            409,
        )
        accepted = reviewer.change(
            item, "outcome.exception", verificationDigest=digest, **decision
        )
    else:
        accepted = reviewer.change(item, "outcome.accept", **decision)
    fresh = operator.item(item)
    record = fresh["acceptance"]
    assert record["id"] == accepted["id"] and record["workResultId"] == result["id"]
    assert (
        record["definitionRevision"] == row["definitionRevision"]
        and record["decidedBy"] == reviewer.host.profile["actorId"]
    )
    assert bool(record.get("exception")) == exception
    assert any(
        e["id"] == proof["id"] and e["workResultId"] == result["id"]
        for e in fresh["evidence"]
    )
    return accepted["id"]


def decisions(operator, reviewer):
    item = operator.create("independent-review", agent=True)
    result = operator.change(
        item, "result.record", summary="Delivered the offline example."
    )
    acceptance = review(operator, reviewer, item, stale=True)
    operator.change(
        item,
        "item.complete",
        workResultId=result["id"],
        acceptanceId=acceptance,
        reason="Verified result",
    )
    assert operator.item(item)["statusCategory"] == "completed"
    operator.change(
        item,
        "item.reopen",
        acceptanceId=acceptance,
        reason="Another verification required",
    )
    assert operator.item(item)["statusCategory"] != "completed"
    other = operator.create("reviewed-exception", agent=True)
    operator.change(
        other, "result.record", summary="Partial delivery, exception requested."
    )
    review(operator, reviewer, other, exception=True)
    assert operator.item(other)["verificationStatus"] != "verified"
    print(
        "E10 independent assessment, stale proof, reopened decision and explicit exception",
        flush=True,
    )


def ledger(env, binding):
    path = Path(env["CONDUCTOR_STATE_DIR"]).parent / "sentinel.sqlite3"
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        db.row_factory = sqlite3.Row
        return db.execute(
            "SELECT state,run_id,source,spent_cost,spent_tokens FROM work_holds WHERE binding=?",
            (binding["bindingId"],),
        ).fetchall()


def drift(p):
    item = p.create("drift", agent=True, review=False)
    plan = p.approve(p.preview(item, target="code"))
    ref = plan_ref(plan)
    env = p.host.env
    for path in ("payer", "grant", "checkout"):
        profile = deepcopy(p.host.profile)
        target = profile["targets"]["code"]
        if path == "payer":
            target["payer"] = "different-payer"
        elif path == "grant":
            target["worker"]["revision"] += 1
        else:
            profile["repositories"][env["WORK_E2E_PROJECT_ID"]]["targetRef"] = (
                "refs/heads/fixture"
            )
        with Host(env, profile) as changed:
            other = Project(changed, p.binding)
            require_refusal(lambda: other.write("plans.start", **ref), 409)
    assignment = next(
        row for row in p.item(item)["assignments"] if row["role"] == "assignee"
    )
    p.change(
        item,
        "assignment.end",
        assignmentId=assignment["id"],
        assignmentVersion=assignment["version"],
        reason="Author revoked before start",
    )
    require_refusal(lambda: p.write("plans.start", **ref), 409)
    stale = {**p.binding, "bindingRevision": p.binding["bindingRevision"] + 1}
    require_refusal(lambda: p.host.call("plans.start", command(**ref), stale), 409)
    assert not p.read("runs.query", workItemId=item)["items"] and not ledger(
        env, p.binding
    )
    print(
        "E06 payer, worker grant, repository, project revision and assignment drift all refused before charging",
        flush=True,
    )


def controls(p):
    task = p.create("stop-boundary")
    plan = p.approve(p.preview(task, mode="assisted"))
    criterion = p.item(task)["criteria"][0]
    p.change(
        task,
        "criterion.edit",
        criterionId=criterion["id"],
        criterionVersion=criterion["version"],
        title="Stricter acceptance criterion",
        reason="Changed after authorization",
    )
    require_refusal(lambda: p.write("plans.start", **plan_ref(plan)), 409)
    assert p.read("runs.query", workItemId=task)["items"] == []
    assert not p.item(task)["results"]
    print("E06 stale definition at handoff refused before execution", flush=True)
    run = p.start(p.preview(task, mode="manual"))
    paused = p.control(run, "pause")
    assert paused["state"] == "paused" and not members(paused)[task].get("attemptId")
    p.tick()
    assert p.run(run)["state"] == "paused"
    p.control(run, "resume")
    p.control(run, "cancel")
    stopped = p.wait(run, lambda r: r["state"] == "cancelled")
    assert not members(stopped)[task].get("attemptId")
    require_refusal(lambda: p.control(run, "resume"), 409)
    expired = p.start(p.preview(task, mode="manual", expiresAt=future(12)))
    p.wait(expired, lambda r: r["state"] == "expired")
    assert not p.item(task)["results"]
    print("E09 manual pause, resume, cancellation and bounded expiry", flush=True)


def long_plan(p, reviewer):
    # Choose the dependency from the second *owner* page rather than assuming
    # sort order, then prove the scheduler looks beyond the first 100 routes.
    rows = [p.create("multi-page-%03d" % n, review=False) for n in range(102)]
    page = p.read("items.query", limit=100)
    assert page["nextCursor"]
    rest = p.read("items.query", limit=100, cursor=page["nextCursor"])
    beyond = next(row["id"] for row in rest["items"] if row["id"] in rows)
    waiting = next(row["id"] for row in page["items"] if row["id"] in rows)
    p.change(
        beyond,
        "assignment.create",
        actorId=p.host.env["WORK_REVIEWER_ACTOR_ID"],
        role="reviewer",
    )
    p.depends(waiting, beyond)
    run = p.start(p.preview(*rows, mode="manual"))
    assert set(members(run)) == set(rows)
    p.control(run, "resume", release=[waiting, beyond])
    live = p.wait(run, lambda r: members(r)[beyond].get("resultId"))
    assert not members(live)[waiting].get("attemptId")
    assert sum(bool(m.get("attemptId")) for m in live["members"]) == 1
    review(p, reviewer, beyond)
    released = p.wait(run, lambda r: members(r)[waiting].get("resultId"))
    assert members(released)[beyond]["state"] == "completed"
    assert sum(bool(m.get("attemptId")) for m in released["members"]) == 2
    p.control(run, "cancel")
    p.wait(run, lambda r: r["state"] == "cancelled")
    assert len(p.item(beyond)["results"]) == 1
    print(
        "E04 second-page prerequisite dispatched once without starving behind manual rows",
        flush=True,
    )


REPORTER = """
import asyncio,json,sys
sys.path.insert(0, sys.argv[1])
from orchestration_mcp.task_reports import ReportBackend
from orchestration_mcp.errors import OrchestrationError
try:
    backend=ReportBackend(sys.argv[2])
    result=asyncio.run(backend.execute(sys.argv[3],json.load(sys.stdin),"private-qualification"))
    print(json.dumps({"value":result}))
except OrchestrationError as exc:
    print(json.dumps({"failure":exc.to_dict()["code"]}))
"""


def tool(p, member, name, *, denied=False, **data):
    p.tick()
    ref = member["reference"]
    env = p.host.env
    home = Path(env["CONDUCTOR_MANAGER_DESCRIPTOR"]).parent
    context = (
        home / "task-reports" / ref["assignmentId"] / ref["attemptId"] / "submit.json"
    )
    assert context.is_file()
    response = json.loads(
        subprocess.check_output(
            [
                env["AGENTS_PYTHON"],
                "-B",
                "-c",
                REPORTER,
                str(Path(env["WORK_E2E_SUITE_DIR"]) / "mcps/orchestration/src"),
                str(context),
                name,
            ],
            input=json.dumps(data),
            text=True,
            timeout=65,
            env={
                key: val
                for key, val in env.items()
                if not key.startswith(("CONDUCTOR_", "SUITE_WORK_"))
            },
        )
    )
    if denied:
        assert response.get("failure") in (
            "access_denied",
            "unauthorized",
            "validation",
            "invalid_request",
            "revoked",
        ), name
        return
    assert "value" in response, (name, response.get("failure"))
    return response["value"]


def presentation(p, conversation):
    """Check the exact native conversation against a disposable Suite presentation store."""
    env = p.host.env
    bridge = Path(env["WORK_E2E_SUITE_DIR"]) / "apps/server"
    source = """
import json,sys
from pathlib import Path
from contextlib import closing
store,home,project,native,chat=sys.argv[1:]
sys.path[:0]=[str(Path(home)/"shared"), str(Path(home)/"agent-bridge")]
from chat_state import ChatState
from application.work_links import resolve_links
path=Path(store)
state=ChatState(path)
assert not resolve_links(path,project,[native])
with closing(state.connect(True)) as db:
    entry={"id":chat,"sdkExecutionId":native,"projectId":project,"startupStatus":"completed"}
    with db:
        db.execute("INSERT INTO chats VALUES(?,?)",(chat,json.dumps(entry)))
    assert state.get(chat)==entry
    assert resolve_links(path,project,[native])==[{"chatId":chat,"conversationId":native}]
    assert state.terminal(chat) is None
    assert not resolve_links(path,"other",[native])
    assert not resolve_links(path,project,[chat])
    with db:
        db.execute("INSERT INTO deleted_chats VALUES(?)",(chat,))
    assert not resolve_links(path,project,[native])
"""
    subprocess.run(
        [
            env["AGENTS_PYTHON"],
            "-B",
            "-c",
            source,
            str(Path(env["CONDUCTOR_STATE_DIR"]) / "presentation.sqlite3"),
            str(bridge),
            p.binding["suiteProjectId"],
            conversation,
            uid(),
        ],
        env={
            k: v
            for k, v in env.items()
            if not k.startswith(("CONDUCTOR_", "SUITE_WORK_"))
        },
        check=True,
        timeout=20,
    )


def delegated(p, run, item):
    member = members(run)[item]
    ref = member["reference"]
    addr = {"runId": run["runId"], "attemptId": member["attemptId"]}
    view = p.read("attempts.get", **addr)
    assert view["links"]["chat"] == "#/chat/" + ref["conversationId"]
    presentation(p, ref["conversationId"])
    assert view["workItemId"] == item
    frozen = view["definition"]
    assert frozen["definitionRevision"] == view["definitionRevision"]
    assert frozen["criteria"] == view["currentDefinition"]["criteria"]
    assert view["budgetState"] == "held" and "changes" in view["allowedActions"]
    require_refusal(
        lambda: p.read("attempts.get", runId=run["runId"], attemptId=uid()), 404
    )
    context = tool(p, member, "suite_work_context")
    assert (
        context["workItemId"] == item
        and context["assignment"]["id"] == member["assignmentId"]
    )
    tool(p, member, "suite_work_context", denied=True, work_item_id=uid())
    tool(p, member, "suite_work_review", denied=True)
    note = dict(
        operation_id=uid(),
        kind="note",
        title="Fixture observation",
        body="Restricted to assigned work.",
    )
    first = tool(p, member, "suite_work_note", **note)
    assert first == tool(p, member, "suite_work_note", **note)
    question = tool(
        p,
        member,
        "suite_work_ask",
        operation_id=uid(),
        question="Use the disposable project?",
        requirement="Stay isolated",
        can_continue=True,
    )
    p.write(
        "agent.answer",
        **addr,
        questionId=question["questionId"],
        answer="Yes, the assigned checkout only.",
    )
    assert (
        tool(p, member, "suite_work_context", sections=["answers"])["answers"][0]["id"]
        == question["questionId"]
    )
    checkpoint = tool(
        p,
        member,
        "suite_work_progress",
        operation_id=uid(),
        summary="Reviewing only assigned work.",
        percent=20,
    )
    assert checkpoint["reported"] and not p.item(item)["results"]
    issue = tool(
        p,
        member,
        "suite_work_discover",
        operation_id=uid(),
        problem="Customer search is slow for a common surname.",
        location="customers/search.py",
        impact="Customer support cannot find matching users promptly.",
        suggested_type="bug",
        failure_signature="fixture.search.slow",
    )
    assert issue["state"] == "recorded"
    messages = p.read("agent.messages", **addr, limit=1)
    assert messages["nextCursor"] and len(messages["items"]) == 1
    assert (
        p.read("agent.messages", **addr, limit=1, cursor=messages["nextCursor"])[
            "items"
        ][0]["id"]
        != messages["items"][0]["id"]
    )
    return issue


def discovered_item(p, source_id, issue):
    # Worker grants cannot read a newly discovered sibling. Only the project
    # operator may resolve the occurrence to the unselected backlog item.
    assert issue["state"] == "recorded" and issue["backlogId"] is None
    assert issue["workItemId"] is None
    rows = p.read("discoveries.query", workItemId=source_id)["items"]
    [row] = [row for row in rows if row["id"] == issue["occurrenceId"]]
    assert row["sourceId"] == source_id and row["itemId"] != source_id
    return row["itemId"]


def submit(p, member, outcome="completed"):
    receipt = tool(
        p,
        member,
        "submit_task_result",
        operation_id=member["attemptId"],
        outcome=outcome,
        report="Recorded the disposable delivery and relevant limitations.",
    )
    assert (
        receipt["status"] == "published"
        and receipt["task_id"] == member["reference"]["assignmentId"]
    )
    return receipt


class Checkout:
    def __init__(self, p, run, item):
        self.p = p
        self.addr = {
            "runId": run["runId"],
            "attemptId": members(run)[item]["attemptId"],
        }
        self.item = item

    def read(self, action, **payload):
        return self.p.read("attempts." + action, **self.addr, **payload)

    def write(self, action, **payload):
        status = self.read("changes")
        return self.p.write(
            "attempts." + action,
            **self.addr,
            leaseId=status["leaseId"],
            generation=status["generation"],
            expectedHead=status["head"],
            **payload,
        )

    def save(self, filename, body):
        file = next(f for f in self.read("files")["items"] if f["path"] == filename)
        before = self.read("files", fileId=file["fileId"])
        assert before["editable"] and file["digest"] == before["digest"]
        payload = dict(
            fileId=file["fileId"], expectedDigest=file["digest"], content=body
        )
        saved = self.write("save", **payload)
        assert saved["content"] == body
        require_refusal(
            lambda: self.write("save", **{**payload, "content": "lost update"}), 409
        )

    def commit(self):
        changes = self.read("changes")
        assert changes["items"] and all(
            row["path"]
            in {"README.md", "AUDIT.md", "delivery.py", "consume.py", "reset_form.html"}
            for row in changes["items"]
        )
        saved = self.write(
            "commit",
            changeDigest=changes["changeDigest"],
            message="Reviewed disposable change",
        )
        assert saved["head"] != changes["head"]
        assert self.read("test-profiles")["items"][0]["id"] == "reviewed"
        check = self.write("test", profileId="reviewed")
        assert (
            check["state"] == "passed"
            and check["decisionId"]
            and check["head"] == saved["head"]
        )
        assert self.read("test-receipts")["items"][0]["id"] == check["id"]
        return self.read("integration-preview")

    def integrate(self, preview):
        return self.write(
            "integrate",
            targetHead=preview["targetHead"],
            changeDigest=preview["changeDigest"],
        )


def git(env, *args):
    return subprocess.check_output(
        [
            "git",
            "-c",
            "core.hooksPath=" + ("NUL" if "SYSTEMROOT" in env else "/dev/null"),
            *args,
        ],
        cwd=env["WORK_E2E_DIRECTORY"],
        env=env,
        text=True,
        timeout=30,
    ).strip()


def parallel(p, reviewer):
    """Two parallel workers, one dependent worker and one pinned Runner verification."""
    a, b = [p.create(name, agent=True) for name in ("delivery-adapter", "reset-form")]
    c, d = p.create("consume-link-once", agent=True), p.create("sign-in-verification")
    p.depends(c, a)
    p.depends(d, b)
    p.depends(d, c)
    selected = p.preview(a, b, target="code", mode="manual")
    assert set(members(selected)) == {a, b}
    staged = p.start(selected)
    p.control(staged, "cancel")
    p.wait(staged, lambda r: r["state"] == "cancelled")
    proposal = p.preview(
        targetIds={a: "code", b: "code", c: "code"},
        mode="supervised",
        supervisorId="guard",
        limits={"concurrency": 2},
    )
    assert set(members(proposal)) == {a, b, c, d}
    assert p.binding["rootWorkItemId"] not in members(proposal)
    run = p.start(proposal)
    live = p.wait(run, lambda r: all(members(r)[k].get("reference") for k in (a, b)))
    left, right = [members(live)[k] for k in (a, b)]
    assert left["checkout"]["leaseId"] != right["checkout"]["leaseId"]
    assert left["checkout"]["branch"] != right["checkout"]["branch"]
    assert all(not members(live)[i].get("attemptId") for i in (c, d))
    issue, duplicate = [delegated(p, live, k) for k in (a, b)]
    assert not issue["reused"] and duplicate["reused"]
    assert issue["occurrenceId"] != duplicate["occurrenceId"]
    backlog = discovered_item(p, a, issue)
    assert discovered_item(p, b, duplicate) == backlog
    assert p.item(backlog)["disposition"] == "backlog"
    assert len(p.read("discoveries.query", workItemId=backlog)["items"]) == 2
    assert backlog not in members(p.preview())
    submit(p, left)
    submit(p, right)
    live = p.wait(run, lambda r: all(members(r)[k].get("resultId") for k in (a, b)))
    assert len(p.item(a)["results"]) == len(p.item(b)["results"]) == 1
    first, second = [Checkout(p, live, k) for k in (a, b)]
    require_refusal(lambda: first.read("files", fileId="a" * 64), 409)
    require_refusal(lambda: first.write("test", profileId="untrusted"), 403, 409, 422)
    first.save("README.md", "Candidate failure\n")
    second.save("README.md", "Other change\n")
    before = git(p.host.env, "rev-parse", "delivery")
    preview = first.commit()
    stale = second.commit()
    require_refusal(lambda: first.integrate(preview), 409)
    assert git(p.host.env, "rev-parse", "delivery") == before
    assert any(
        t["candidate"] and t["state"] == "failed"
        for t in first.read("test-receipts")["items"]
    )
    first.save("README.md", "Reviewed local delivery\n")
    integrated = first.integrate(first.commit())["integratedCommit"]
    assert git(p.host.env, "rev-parse", "delivery") == integrated
    require_refusal(lambda: second.integrate(stale), 409)
    assert "merge_conflict" in second.read("integration-preview")["conflicts"]
    p.wait(
        run,
        lambda r: (
            members(r)[a].get("integratedCommit") and members(r)[a].get("evidenceIds")
        ),
    )
    assert any(e["claim"] == "contradictory" for e in p.item(a)["evidence"])
    review(p, reviewer, a)
    live = p.wait(run, lambda r: members(r)[c].get("reference"))
    third_member = members(live)[c]
    assert third_member["checkout"]["baseCommit"] == integrated
    assert members(live)[a]["state"] == "completed"
    third = Checkout(p, live, c)
    blocked = tool(
        p,
        third_member,
        "suite_work_blocker",
        operation_id=uid(),
        required_step="Use the local service",
        reason="Missing authorization",
        evidence="The fixture mailbox rejects unauthorized clients.",
        scope_request="Review disposable verification access.",
    )
    assert blocked["wait"]
    live = p.wait(run, lambda r: members(r)[c].get("waitReason") == "blocked")
    assert not members(live)[d].get("attemptId")
    assert not members(live)[b].get("waitReason") == "blocked"
    assert live["state"] in {"running", "waiting"}, live.get("waitReason")
    incidents = p.read("incidents.query", runId=run["runId"])["items"]
    [blocker] = [
        row
        for row in incidents
        if row["reason"] == "blocked" and row["workItemId"] == c
    ]
    if live.get("monitorState") == "needs_input":
        assert blocker["wake"] == "pending"
    assert git(p.host.env, "show", "delivery:README.md") == "Reviewed local delivery"
    second.save("README.md", "# Work fixture\n")
    second.save("AUDIT.md", "Reset form audit\n")
    integrated_second = second.integrate(second.commit())["integratedCommit"]
    assert git(p.host.env, "rev-parse", "delivery") == integrated_second
    assert git(p.host.env, "show", "delivery:README.md") == "Reviewed local delivery"
    assert git(p.host.env, "show", "delivery:AUDIT.md") == "Reset form audit"
    assert git(p.host.env, "show", "HEAD:README.md") == "# Work fixture"
    assert git(p.host.env, "status", "--porcelain") == ""
    p.wait(
        run,
        lambda r: (
            members(r)[b].get("integratedCommit") and members(r)[b].get("evidenceIds")
        ),
    )
    review(p, reviewer, b)
    p.wait(run, lambda r: members(r)[b]["state"] == "completed")
    assert not members(p.run(run))[d].get("attemptId")
    p.change(
        c,
        "blocker.resolve",
        blockerId=blocked["id"],
        blockerVersion=blocked["version"],
        reason="Verified the approved local test service.",
    )
    submit(p, third_member)
    p.wait(run, lambda r: members(r)[c].get("resultId"))
    third.integrate(third.commit())
    p.wait(
        run,
        lambda r: (
            members(r)[c].get("integratedCommit") and members(r)[c].get("evidenceIds")
        ),
    )
    review(p, reviewer, c)
    last = p.wait(run, lambda r: members(r)[d].get("resultId"))
    workflow = members(last)[d]
    assert workflow["reference"]["schema"] == "aixand.workflow-job-ref/v1"
    assert workflow["links"]["workflow"] == "#/workflows/runs/" + workflow["reference"]["jobId"]
    assert members(last)[c]["state"] == "completed"
    assert "def consume" in git(p.host.env, "show", "delivery:consume.py")
    assert "Expired link" in git(p.host.env, "show", "delivery:reset_form.html")
    assert "def send" in git(p.host.env, "show", "delivery:delivery.py")
    review(p, reviewer, d)
    finished = p.wait(run, lambda r: r["state"] == "completed")
    assert len({m["attemptId"] for m in finished["members"]}) == 4
    assert all(p.item(i)["statusCategory"] == "completed" for i in (a, b, c, d))
    for checkout in (first, second, third):
        assert (
            checkout.write("cleanup", reason="Preserved reviewed integration")["state"]
            == "released"
        )
    retained = members(p.run(run))
    for key in (a, b, c):
        assert retained[key]["checkout"]["state"] == "released"
        for field in ("reference", "resultId", "integratedCommit", "evidenceIds"):
            assert retained[key][field] == members(finished)[key][field]
    print(
        "E03 E04 E05 E11 E12 isolated assignment, scoped tools, parallel work, review, workflow dependencies and safe cleanup",
        flush=True,
    )


def recover(env, profile):
    """Discard replies and stop the host without giving its shutdown handlers a chance."""
    with Host(env, profile) as host:
        binding = host.create("Journal restart")
        p = Project(host, binding)
        task = p.create("restart")
        approval = command(**plan_ref(p.preview(task)))
        p.read("plans.approve", **approval)
        host.process.kill()
    with Host(env, profile) as host:
        p = Project(host, binding)
        assert (
            p.read("operation.get", operationKey=approval["operationKey"])["state"]
            == "completed"
        )
        start = command(**plan_ref(p.read("plans.approve", **approval)))
        run = p.read("plans.start", **start)
        live = p.wait(run, lambda r: members(r)[task].get("reference"))
        native = members(live)[task]["reference"]
        host.process.kill()
    with Host(env, profile) as host:
        p = Project(host, binding)
        assert p.read("plans.start", **start)["runId"] == run["runId"]
        report = p.wait(run, lambda r: members(r)[task].get("resultId"))
        assert members(report)[task]["reference"] == native
        host.process.kill()
    with Host(env, profile) as host, review_host(env, profile) as audit:
        p = Project(host, binding)
        auditor = linked(audit, binding)
        assert len(p.item(task)["results"]) == 1
        review(p, auditor, task)
        final = p.wait(run, lambda r: r["state"] == "completed")
        assert members(final)[task]["reference"] == native
        host.process.kill()
    with Host(env, profile) as host:
        p = Project(host, binding)
        assert len(p.item(task)["results"]) == 1
        assert p.run(run)["state"] == "completed"
        assert len(p.read("runs.query", workItemId=task)["items"]) == 1
        reset = p.read("events.poll", cursor="expired.2.invalid", limit=3)
        assert reset["reset"] and reset["items"]
        first = p.read("events.poll", cursor=reset["nextCursor"], limit=1)
        assert (
            first["items"]
            and first["items"]
            == p.read("events.poll", cursor=reset["nextCursor"], limit=1)["items"]
        )
        assert p.item(task)["acceptance"]["id"] == members(final)[task]["acceptanceId"]
        balance = p.read("budget.query")["items"][0]
        assert (
            balance["heldTokens"] == 0
            and balance["activeHolds"] == 0
            and balance["heldCostMicros"] == 0
        )
        holds = ledger(env, binding)
        assert (
            len(holds) == 1
            and holds[0]["state"] == "settled"
            and holds[0]["run_id"] == run["runId"]
        )
        print(
            "E08 restart at approval, submission, report and completion; expired and replayed cursors",
            flush=True,
        )


def monitor(p):
    task = p.create("monitored", agent=True, review=False)
    run = p.start(p.preview(task, target="guard"))
    linked = p.wait(run, lambda r: members(r)[task].get("links", {}).get("supervisor"))
    view = members(linked)[task]
    assert view["links"]["supervisor"].endswith(view["reference"]["monitorId"])
    p.control(run, "cancel")
    p.wait(run, lambda r: r["state"] == "cancelled")
    task = p.create("supervised-failure", agent=True, review=False)
    supervised = p.start(
        p.preview(
            task,
            target="worker",
            mode="supervised",
            supervisorId="guard",
            limits={"maxRetries": 1},
        )
    )
    active = p.wait(
        supervised, lambda r: r.get("monitorId") and members(r)[task].get("reference")
    )
    assigned = members(active)[task]
    submit(p, assigned, "failed")
    failed = p.wait(supervised, lambda r: r["state"] == "failed")
    incidents = p.read("incidents.query", runId=failed["runId"])["items"]
    assert len(incidents) == 1
    for _ in range(2):
        p.tick()
    assert [
        i["id"] for i in p.read("incidents.query", runId=failed["runId"])["items"]
    ] == [incidents[0]["id"]]
    p.write(
        "incidents.resolve",
        id=incidents[0]["id"],
        expectedVersion=incidents[0]["version"],
        reason="Reviewed the failed execution",
    )
    assert (
        p.read("incidents.query", runId=failed["runId"])["items"][0]["state"]
        == "resolved"
    )
    separate = p.create("supervisor-expiry", agent=True, review=False)
    waiting = p.start(p.preview(separate, mode="manual"))
    grant = p.write(
        "mandates.create",
        runId=waiting["runId"],
        supervisorId="guard",
        grants=["observe"],
        name="Time-limited observer",
        reason="Observe only",
        expiresAt=future(15),
    )
    p.wait(
        waiting,
        lambda r: (
            r["state"] == "paused" and r.get("waitReason") == "supervision_expired"
        ),
    )
    [observed] = p.read("mandates.query", runId=waiting["runId"])["items"]
    assert observed["id"] == grant["id"] and observed["state"] == "expired"
    require_refusal(lambda: p.control(waiting, "resume", release=[separate]), 409)
    p.control(waiting, "cancel")
    assert not members(p.wait(waiting, lambda r: r["state"] == "cancelled"))[
        separate
    ].get("attemptId")
    print(
        "E04 E14 native supervisor, one failed-attempt incident and expired monitor scope",
        flush=True,
    )


def retry_and_blocker(p):
    failed = p.create("retry", agent=True, review=False)
    run = p.start(p.preview(failed, target="worker", limits={"maxRetries": 1}))
    initial = members(p.wait(run, lambda r: members(r)[failed].get("reference")))[
        failed
    ]
    submit(p, initial, "failed")
    p.wait(run, lambda r: r["state"] == "failed")
    require_refusal(
        lambda: p.control(run, "retry", workItemId=failed, **initial["planPin"]), 409
    )
    p.change(
        failed,
        "item.edit",
        description="Reviewed rework following failed attempt.",
        reason="Prepare a new generation",
    )
    next_plan = p.approve(p.preview(failed, target="worker"))
    p.control(run, "retry", workItemId=failed, **plan_ref(next_plan))
    current = p.wait(run, lambda r: members(r)[failed].get("reference"))
    retry = members(current)[failed]
    assert retry["generation"] == 2 and retry["attemptId"] != initial["attemptId"]
    assert current["history"][0]["requestKey"] == initial["requestKey"]
    blocker = tool(
        p,
        retry,
        "suite_work_blocker",
        operation_id=uid(),
        required_step="Verify test mailbox",
        reason="Missing enrolled mailbox",
        evidence="Mailbox is unavailable in this fixture",
        scope_request="Request a disposable mailbox",
    )
    assert blocker and p.item(failed)["blockers"]
    assert all(m["workItemId"] == failed for m in p.run(run)["members"])
    p.control(run, "cancel")
    p.wait(run, lambda r: r["state"] == "cancelled")
    print(
        "E05 E09 one approved retry of a revised task, then a blocked step and cancellation",
        flush=True,
    )


def continuous(p):
    task = p.create("bounded-schedule", agent=True, review=False)
    caps = {"maxCostMicros": 50000, "maxTokens": 5000, "maxItems": 1}
    schedule = {
        **caps,
        "cadenceMinutes": 1,
        "maxBatches": 1,
        "maxFailures": 1,
        "expiresAt": future(135),
    }
    run = p.start(
        p.preview(
            task, mode="continuous", target="metered", limits=caps, schedule=schedule
        )
    )
    member = members(p.wait(run, lambda r: members(r)[task].get("reference")))[task]
    issue = tool(
        p,
        member,
        "suite_work_discover",
        operation_id=uid(),
        problem="Recurring case unrelated issue",
        impact="The unrelated example is stale",
        location="docs/other.md",
        suggested_type="bug",
    )
    submit(p, member, "failed")
    done = p.wait(run, lambda r: r["state"] == "failed")
    usage = members(done)[task]
    assert usage["tokens"] > 0 and usage["costMicros"] > 0
    [hold] = ledger(p.host.env, p.binding)
    assert hold["source"] and hold["state"] == "settled"
    assert (hold["spent_tokens"], hold["spent_cost"]) == (
        usage["tokens"],
        usage["costMicros"],
    )
    # Two actual timer evaluations at the due boundary must not re-admit.
    due = datetime.fromisoformat(run["startedAt"].replace("Z", "+00:00")) + timedelta(
        seconds=62
    )
    while datetime.now(timezone.utc) < due:
        p.tick()
        time.sleep(1)
    for _ in range(2):
        p.tick()
        time.sleep(1)
    assert len(p.read("runs.query", workItemId=task)["items"]) == 1
    backlog = discovered_item(p, task, issue)
    assert p.item(backlog)["disposition"] == "backlog"
    assert not p.read("runs.query", workItemId=backlog)["items"]
    assert len(p.read("incidents.query", runId=done["runId"])["items"]) == 1
    assert p.read("budget.query")["items"][0]["heldTokens"] == 0
    print(
        "E14 recurring scope, metered failure cap, duplicate timer and unselected backlog discovery",
        flush=True,
    )


def revoke_schedule(root, env, profile):
    """Revoke only this fixture author. The independent reader stays authorized."""
    from sentinel import Sentinel

    sentinel = Sentinel(root / "sentinel.sqlite3")
    credential = sentinel.issue_credential(
        profile["sentinelProjectId"], profile["sentinelActorId"], "client"
    )
    env = {**env, profile["credentialEnv"]: credential["token"]}
    with Host(env, profile) as host, review_host(env, profile) as audit:
        p = Project(host, host.create("Revoked schedule"))
        follow = linked(audit, p.binding)
        task = p.create("first-interval", agent=True, review=False)
        caps = {"maxCostMicros": 50000, "maxTokens": 5000, "maxItems": 1}
        schedule = {
            **caps,
            "maxItems": 2,
            "cadenceMinutes": 1,
            "maxBatches": 2,
            "maxFailures": 2,
            "expiresAt": future(180),
        }
        run = p.start(
            p.preview(
                mode="continuous", target="metered", limits=caps, schedule=schedule
            )
        )
        member = members(p.wait(run, lambda r: members(r)[task].get("reference")))[task]
        submit(p, member, "failed")
        p.wait(run, lambda r: r["state"] == "failed")
        next_item = p.create("second-interval", agent=True, review=False)
        assert follow.item(next_item)["actionable"]
        sentinel.revoke_credential(credential["id"])
        deadline = datetime.fromisoformat(
            run["startedAt"].replace("Z", "+00:00")
        ) + timedelta(seconds=63)
        while datetime.now(timezone.utc) < deadline:
            time.sleep(1)
        for _ in range(2):
            require_refusal(p.tick, 403, 503)
        assert not follow.item(next_item)["results"]
        [old] = ledger(env, p.binding)
        assert old["state"] == "settled" and old["run_id"] == run["runId"]
        print(
            "E09 revoked recurring author cannot authorize a new batch or reserve a slot",
            flush=True,
        )


def review_host(env, profile):
    reviewer = {
        **profile,
        "ownerProfileId": "reviewer",
        "actorId": env["WORK_REVIEWER_ACTOR_ID"],
        "principalId": env["WORK_REVIEWER_PRINCIPAL_ID"],
        "sentinelActorId": "work-reviewer",
        "credentialEnv": "SUITE_WORK_TOKEN_REVIEWER",
    }
    return Host(env, reviewer)


def linked(audit, binding):
    root = audit.call("bindings.link", command(), binding)
    assert root["id"] == binding["rootWorkItemId"]
    return Project(audit, binding)


def profiles(root, env, base):
    repo = Path(env["WORK_E2E_DIRECTORY"])
    assert root.resolve() == repo.resolve().parent and repo.name == "repo"
    (repo / "AUDIT.md").write_text("Initial review\n", encoding="utf-8")
    git(env, "add", "--", "AUDIT.md")
    git(
        env,
        "-c",
        "user.name=Work Fixture",
        "-c",
        "user.email=fixture@example.invalid",
        "-c",
        "commit.gpgsign=false",
        "commit",
        "-m",
        "Add isolated audit example",
        "--",
        "AUDIT.md",
    )
    git(env, "branch", "delivery", "HEAD")
    plan = json.loads(env["CONDUCTOR_WORK_PLANNER"])
    launch = {
        "provider": "codex",
        "model": plan["model"],
        "environmentId": plan["environmentId"],
        "cwd": ".",
        "permissionMode": "workspace-write",
    }
    tools = [
        "suite_work_" + n
        for n in ("context", "search", "ask", "progress", "note", "blocker", "discover")
    ]
    worker = {
        "provider": "codex",
        "payer": plan["payer"],
        "target": {"kind": "agent", "actorId": base["actorId"], "launch": launch},
        "worker": {
            "principalId": base["principalId"],
            "role": "worker",
            "revision": 1,
            "isolated": True,
            "tools": tools,
        },
        "availableTools": tools,
        "requiredTools": tools,
    }
    guard = {
        "target": {
            "kind": "supervisor",
            "actorId": base["actorId"],
            "mandate": {
                "title": "Bounded fixture monitor",
                "instruction": "Observe only the approved scope and escalate failures once.",
                "completionCriteria": "Inspect the retained receipts.",
                "supervisor": {"launch": launch},
                "watches": [{"kind": "timer", "intervalSeconds": 60}],
                "evaluateOnCreate": True,
                "limits": {"maxEvaluations": 4, "maxActionsPerEvaluation": 1},
            },
        }
    }
    result = deepcopy(base)
    result["targets"].update(
        worker=worker,
        guard=guard,
        metered={**worker, "forecastTokens": 1000, "forecastMicros": 10000},
        code={
            **worker,
            "code": True,
            "allowedPaths": [
                "README.md",
                "AUDIT.md",
                "delivery.py",
                "reset_form.html",
                "consume.py",
            ],
            "basePolicy": "integrated",
            "testProfiles": ["reviewed"],
            "integration": True,
            "independentReview": True,
        },
    )
    probe = """
from pathlib import Path
from runpy import run_path
assert not (Path.cwd().name.startswith("candidate-") and "Candidate failure" in Path("README.md").read_text())
if Path('delivery.py').is_file():
    inbox=[]
    run_path('delivery.py')['send'](inbox, 'one')
    assert inbox==['one']
if Path('consume.py').is_file():
    consume=run_path('consume.py')['consume']
    assert consume(inbox,'one') and not consume(inbox,'one')
if Path('reset_form.html').is_file():
    content=Path('reset_form.html').read_text()
    assert 'type="password"' in content and 'Expired link' in content
"""
    result["repositories"][env["WORK_E2E_PROJECT_ID"]].update(
        runtimeIsolation=True,
        targetRef="refs/heads/delivery",
        profiles={
            "reviewed": {
                "executable": env["AGENTS_PYTHON"],
                "args": ["-I", "-B", "-c", probe],
                "timeoutMs": 10000,
                "costMicros": 1,
            }
        },
    )
    return result


def run(root, env, profile):
    env = {
        **env,
        "CONDUCTOR_WORK_PROPAGATE_CANCELLATION": "1",
        "CONDUCTOR_WORK_PROPAGATE_PAUSE": "1",
        "CONDUCTOR_SENTINEL_DELEGATION_METER_TOKEN": env[
            "CONDUCTOR_SENTINEL_TURN_METER_TOKEN"
        ],
        "CONDUCTOR_SENTINEL_DELEGATION_METER_ACTOR": env[
            "CONDUCTOR_SENTINEL_TURN_METER_ACTOR"
        ],
    }
    active = profiles(root, env, profile)
    recover(env, active)
    with Host(env, active) as host, review_host(env, active) as audit:
        binding = host.create("Password reset")
        parallel(Project(host, binding), linked(audit, binding))
        verify = host.create("Independent assessment")
        decisions(Project(host, verify), linked(audit, verify))
        drift(Project(host, host.create("Authority drift")))
        controls(Project(host, host.create("Lifecycle")))
        retry_and_blocker(Project(host, host.create("Blocked rework")))
        monitor(Project(host, host.create("Bounded monitor")))
        continuous(Project(host, host.create("Recurring")))
        paged = host.create("Paged")
        long_plan(Project(host, paged), linked(audit, paged))

    revoke_schedule(root, env, active)
