import { execFile } from "node:child_process";
import { join } from "node:path";
import { promisify } from "node:util";

export async function configureSuiteTransfer(
  admin: (...args: string[]) => Promise<{ token: string }>,
  privateFile: (file: string, data: object) => Promise<void>,
  root: string,
  projectsFile: string,
  url: string,
  sentinelPython: string,
  queue = false,
) {
  const execute = promisify(execFile);
  const issue = (role: string) =>
    admin(
      "credential",
      "issue",
      "--project",
      "destination",
      "--actor",
      `recipient-${role}`,
      "--role",
      role,
    );
  const [operator, client, meter, reviewer] = await Promise.all([
    issue("operator"),
    issue("client"),
    issue("meter"),
    admin(
      "credential",
      "issue",
      "--project",
      "destination",
      "--actor",
      "recipient-reviewer",
      "--role",
      "operator",
    ),
  ]);

  await privateFile(projectsFile, {
    url,
    projects: {
      destination: {
        actor: "recipient-client",
        meter: "recipient-meter",
        token: client.token,
        meter_token: meter.token,
      },
    },
  });
  await execute(sentinelPython, [
    "-c",
    `
from sentinel import Sentinel
import sys
s=Sentinel(sys.argv[1])
queue = sys.argv[2]=="queue"
s.set_daily_token_budget("destination",80 if queue else 60)
if queue:
    s.set_conversation_queue("destination", 3, 600, reason="Bound transferred child deliveries.")
    for action,field in [("queue","context.queue_mode"),("queue_dispatch","context.queue_expires_at")]:
        policy=s.save_draft(dict(schema_version=1,id="incoming-"+action,operation="conversation."+action,
            scope=dict(type="project",id="destination"),rules=[dict(id="bounded",effect="ALLOW",
            reason="Retain and release the exact transferred queue.",when=dict(field=field,op="exists"))]))
        s.publish("incoming-"+action,expected_generation=policy["draft_generation"])
s.set_usage_admission("destination","tokens","enforce")
for project,operation,rule in [
    ("fixture-project","conversation.payer_transfer",dict(id="review",effect="REQUIRE_APPROVAL",independent_reviewer=True,
         reason="Review the exact move.",when=dict(field="context.destination_project_id",op="eq",value="destination"))),
    ("destination","conversation.payer_transfer",dict(id="return",effect="REQUIRE_APPROVAL",independent_reviewer=True,
         reason="Review the return independently.",when=dict(field="context.destination_project_id",op="eq",value="fixture-project"))),
    ("destination","conversation.payer_accept",dict(id="receive",effect="REQUIRE_APPROVAL",independent_reviewer=True,
         reason="Confirm acceptance of future charges.",when=dict(field="context.source_project_id",op="eq",value="fixture-project"))),
    ("destination","conversation.send",dict(id="paid",effect="ALLOW",reason="Use the new payer.",
         when=dict(field="context.conversation_turn_basis.payer_revision",op="eq",value=2)))]:
    key="transfer-"+project+"-"+operation
    draft=s.save_draft(dict(schema_version=1,id=key,operation=operation,scope=dict(type="project",id=project),rules=[rule]),expected_generation=0)
    s.publish(key,expected_generation=draft["draft_generation"])
`,
    join(root, "sentinel.sqlite3"),
    queue ? "queue" : "send",
  ]);
  return { operator: operator.token, reviewer: reviewer.token };
}
