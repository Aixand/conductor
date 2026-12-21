"""Use a real Prompt Manager store and a complete Codex skill manifest."""

from importlib.resources import files
import json
from pathlib import Path
import sys

from skill_manager import FileContent, Manager as Skills
from prompt_manager import Manager
from sentinel import Sentinel
from conversation_manager.models import digest

root, native = map(Path, sys.argv[1:3])
store = root / "workspace" / "private-store"
manager = Manager(home=store)
service = Sentinel(root / "sentinel.sqlite3")
if sys.argv[3] == "pending":
    print(json.dumps(service.list_approvals()))
elif sys.argv[3] == "fund-delegation":
    from orchestration_mcp.executions import ExecutionServices
    from orchestration_mcp.conversation_payer import ConversationPayer

    owner = ConversationPayer.stable_owner(ExecutionServices(root / "orchestration").db)
    service.grant_managed_turn_payer_owner(owner, "fixture-project", operator="fixture-reviewer",
                                          reason="Fund the native child using the reviewed selection")
    service.set_delegation_capacity("fixture-project", project_active=4, group_active=4, members=4,
                                    attempts=8, reason="Require group admission")
    service.set_delegation_spend("fixture-project", group_tokens=60, turn_tokens=40, meter_actor="fixture-meter",
                                 reason="Admit one native child and settle its measured usage")
    print(json.dumps(True))
elif sys.argv[3] == "update-skill":
    skills = Skills(home=root / "private-skills")
    reference = skills.skill("example", "security-review")
    reference.save({"notes.md": FileContent(b"private-new-guidance")},
                   expected_revision=reference.resolve().revision)
    project = skills.project(root / "workspace")
    if project.apply_update(project.preview_update())["status"] != "completed":
        raise RuntimeError("Project update failed")
    resolved = skills.resolve_managed("example", "security-review")
    print(json.dumps(dict(revision=resolved["resolution"]["revision"], digest=resolved["digest"])))
elif sys.argv[3] == "other-store":
    other = root / "workspace" / "other-store"
    Manager(home=other).create_managed("review", content="private-instructions")
    print(json.dumps(str(other)))
elif sys.argv[3] == "change":
    current = manager.managed_status("local", "review")
    changed = manager.save_managed("local", "review", {"body.md": "private-replacement"},
                                   expected_revision=current["revision"])
    print(json.dumps(changed["revision"]))
else:
    prompt = manager.create_managed("review", content="private-instructions")
    base = service.get_policy("conversation-quota")
    allow = base["draft"]
    allow["rules"] = [dict(id="fixture", effect="ALLOW", reason="Allow the trusted fixture actor.",
                           when=dict(field="actor_id", op="eq", value="fixture-actor"))]
    draft = service.save_draft(allow, expected_generation=base["draft_generation"])
    service.publish(allow["id"], expected_generation=draft["draft_generation"])
    send = service.get_policy("conversation-send-model")
    if sys.argv[3] == "setup-opencode":
        send["draft"]["rules"] = [dict(id="verified-key", effect="ALLOW", reason="Use the funded test key.",
            when=dict(all=[dict(field="context.provider", op="eq", value="opencode"),
                           dict(field="context.quota_spending_cap_source", op="eq", value="openrouter_current_key"),
                           dict(field="context.quota_spending_cap.remaining.usd", op="gte", value=10)]))]
    else:
        send["draft"]["rules"][0]["when"].update(op="in", value=["fixture-model", "gpt-5.4"])
    draft = service.save_draft(send["draft"], expected_generation=send["draft_generation"])
    service.publish("conversation-send-model", expected_generation=draft["draft_generation"])
    (root / "check-launch-inputs").touch()
    policy = json.loads(files("sentinel").joinpath("examples/conversation-managed-resources.json").read_text())
    policy["scope"]["id"] = "fixture-project"
    trusted = dict(publisher="local", package="review", prompt="review", store_digest=digest(str(store.resolve())))
    policy["rules"][-2]["when"]["all"][1]["not"]["value"] = [digest([trusted])]
    draft = service.save_draft(policy)
    service.publish(policy["id"], expected_generation=draft["draft_generation"])
    if sys.argv[3] == "setup-opencode":
        print(json.dumps(dict(revision=prompt["revision"], store=str(store))))
        sys.exit(0)
    source = root / "source" / "audit"
    source.mkdir(parents=True)
    (source / "SKILL.md").write_bytes(b"---\nname: audit\ndescription: private-description\n---\nprivate-skill\n")
    skills = Skills(home=root / "private-skills")
    reference = skills.skill("example", "security-review")
    reference.register(source, publisher_revision=1)
    project = skills.project(root / "workspace")
    result = project.connect(project.preview_connect([reference.reference], skills_dir=".agents/skills"))
    if result["status"] != "completed":
        raise RuntimeError("Project installation failed")
    skill = root / "workspace" / ".agents" / "skills" / "audit"
    resolved = skills.resolve_managed("example", "security-review")
    (native / "fixture-skills.json").write_text(json.dumps([dict(path=str(skill / "SKILL.md"), enabled=True)]))
    print(json.dumps(dict(revision=prompt["revision"], store=str(store),
        skillTarget=dict(kind="managed", store=str(skills.home), publisher_id="example", skill_id="security-review",
                         revision=resolved["resolution"]["revision"]),
        skill=dict(name="audit", export=str(skill), digest=resolved["digest"], manifest=resolved["manifest"]))))
