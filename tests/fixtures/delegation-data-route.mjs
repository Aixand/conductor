import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdir, realpath, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { DelegationService } from "../../packages/orchestration/delegation/dist/index.js";

const require = createRequire(
  new URL(
    "../../packages/orchestration/delegation/dist/index.js",
    import.meta.url,
  ),
);
const dependency = (name) => import(pathToFileURL(require.resolve(name)).href);
const { SentinelPolicy } = await dependency("@conductor/operations/sentinel");
const { ManagerHostError, ManagerHost } = await dependency(
  "@conductor/manager-suite",
);
const root = await realpath(process.argv[2]);
const project = "fixture-project";
execFileSync(process.env.CONDUCTOR_SENTINEL_FIXTURE_PYTHON, [
  "-B",
  "-c",
  `
from sentinel import Sentinel
from pathlib import Path
import sys
s=Sentinel(Path(sys.argv[1])/"sentinel.sqlite3")
project = "fixture-project"
s.set_delegation_capacity(project,project_active=3,group_active=1,members=3,attempts=6,reason="One member at a time.")
s.set_delegation_tree_limits(project,max_depth=3,max_children=10,max_descendants=20,reason="Limit fixture children.")
for action in ("assign_group", "assign", "reassign", "peer_message", "notify_parent", "queue_dispatch"):
    when = {"field":"resource_id","op":"exists"} if action=="assign_group" else {
        "field":"context.conversation_data.classification","op":"eq","value":"internal"}
    doc=dict(schema_version=1,id="classified-"+action,scope=dict(type="project",id=project),
             operation=("conversation." if action=="queue_dispatch" else "delegation.")+action,rules=[dict(id="scoped",effect="ALLOW",
             reason="Require classified delivery.",when=when)])
    generation=0
    if action=="queue_dispatch":
        doc["id"]="conversation-queue-dispatch-quota"
        generation=s.get_policy(doc["id"])["draft_generation"]
    draft=s.save_draft(doc,expected_generation=generation)
    s.publish(doc["id"], expected_generation=draft["draft_generation"])
`,
  root,
]);

const operations = new Map();
const tasks = new Map();
const queue = new Map();
const descriptor = process.env.CONDUCTOR_MANAGER_DESCRIPTOR;
const owner = descriptor
  ? await ManagerHost.connect(descriptor, 5000)
  : {
      routeId: "fixture-owner",
      async delegateConversation({ operationId }) {
        assert(!operations.has(operationId));
        const n = operations.size + 1;
        const task = {
          schema: "orchestration-mcp/delegated-task-2",
          mode: "conversation",
          report_transport: "carrier",
          task_id: `task-${n}`,
          attempt_id: `attempt-${n}`,
          execution_id: `conversation-${n}`,
          turn_id: `turn-${n}`,
          assigned_operation_id: `send-turn-${n}`,
          status: "running",
          control_revision: `sha256:${"a".repeat(64)}`,
          result: null,
        };
        tasks.set(task.task_id, task);
        const receipt = {
          operation_id: operationId,
          tool: "delegate_conversation_task",
          child_operation_id: task.task_id,
          status: "completed",
          result: task,
        };
        operations.set(operationId, receipt);
        return receipt;
      },
      async enqueueGuardedFollowup(
        target_id,
        text,
        operation_id,
        admission_scope,
        binding,
        _signal,
        grant,
        required_turn_evidence,
      ) {
        assert.equal(required_turn_evidence, "data_route");
        assert.equal(grant, undefined);
        assert(binding && admission_scope);
        const queue_id = `item-${operation_id}`;
        assert(!queue.has(queue_id));
        const item = {
          queue_id,
          mode: "after_turn",
          text,
          status: "queued",
          admission_scope,
          required_turn_evidence,
        };
        queue.set(queue_id, item);
        const receipt = {
          target_id,
          operation_id,
          child_operation_id: queue_id,
          tool: "queue_conversation_followup",
          status: "completed",
          result: {
            operation_id: queue_id,
            status: "completed",
            result: { items: [item] },
          },
        };
        operations.set(operation_id, receipt);
        return receipt;
      },
      async inspectQueueAdmission(_, id) {
        const item = queue.get(id);
        return {
          ...item,
          revision: 1,
          ready: item.status === "queued",
          text_digest: `sha256:${hash(item.text)}`,
        };
      },
      async dispatchQueue({ operationId, queueId, followupSource }) {
        assert(followupSource);
        const item = queue.get(queueId);
        assert.equal(item.status, "queued");
        item.status = "delivered";
        return {
          operation_id: operationId,
          child_operation_id: operationId,
          status: "completed",
          result: {
            operation_id: operationId,
            status: "accepted",
            result: { turn_id: `released-${queueId}` },
          },
        };
      },
      async lookup(key) {
        return this.lookupDelegation(key);
      },
      async lookupDelegation(key) {
        const operation = operations.get(key);
        if (!operation)
          throw new ManagerHostError("not_found", "No such operation.");
        return { operation };
      },
      async inspectDelegation(id) {
        return tasks.get(id);
      },
      async result(_, turn_id) {
        return {
          schema: "conversation-manager/turn-result-1",
          turn_id,
          operation_id: `send-${turn_id}`,
          status: "cancelled",
        };
      },
    };
const workspace = await realpath(process.env.CONDUCTOR_WORKSPACE ?? root);
const hash = (x) =>
  createHash("sha256").update(JSON.stringify(x)).digest("hex");
const file = join(root, "data-route.json");
const setting = "CONDUCTOR_SENTINEL_CONVERSATION_DATA_ROUTE_FILE";
process.env[setting] = file;
const destination = {
  ownerRoute: owner.routeId,
  provider: "codex",
  environmentId: "fixture-env",
};
const grant = (
  cwd,
  destinations = [destination],
  classification = "internal",
) => ({
  projectId: project,
  workingDirectory: hash(cwd),
  classification,
  destinations,
});
const write = (...workspaces) =>
  writeFile(file, JSON.stringify({ workspaces }));
const policySettings = {
  url: process.env.CONDUCTOR_SENTINEL_URL,
  token: process.env.CONDUCTOR_SENTINEL_TOKEN,
  project,
  actor: "fixture-actor",
};
const policy = new SentinelPolicy(policySettings);
const options = { owner, workspace, stateDirectory: root, policy };
const job = {
  provider: "codex",
  environmentId: "fixture-env",
  cwd: ".",
  objective: "hold",
};
const denied = { code: "data_classification_denied" };
const capacity = async () => {
  const response = await fetch(
    `${process.env.CONDUCTOR_SENTINEL_URL}/v1/delegation-capacity`,
    {
      headers: {
        authorization: `Bearer ${process.env.CONDUCTOR_SENTINEL_OPERATOR}`,
      },
    },
  );
  assert.equal(response.status, 200);
  return (await response.json()).active;
};
const run = async () => {
  let service = await DelegationService.open(options);
  try {
    const missing = await DelegationService.open({
      ...options,
      policy: undefined,
    });
    try {
      await assert.rejects(
        missing.assign({ ...job, operationId: "unprotected" }),
        { code: "policy_unavailable" },
      );
    } finally {
      missing.close();
    }
    const request = { ...job, operationId: "direct" };
    await write(
      grant(workspace, [{ ...destination, environmentId: "outside" }]),
    );
    await assert.rejects(service.assign(request), denied);
    await write(grant(workspace));
    const direct = await service.assign(request);
    assert.equal(direct.status, "completed");
    await write();
    assert.deepEqual(await service.assign(request), direct);
    if (descriptor) return;
    const child = join(workspace, "child");
    await mkdir(child);
    const nested = {
      ...job,
      cwd: "child",
      parentConversationId: direct.childConversationId,
      operationId: "nested",
    };
    delete process.env[setting];
    await assert.rejects(
      service.assign({ ...nested, operationId: "missing-parent-authority" }),
      denied,
    );
    process.env[setting] = file;
    await write(grant(child));
    await assert.rejects(service.assign(nested), denied);
    await write(grant(child), grant(workspace, undefined, "restricted"));
    await assert.rejects(service.assign(nested), denied);
    await write(grant(child), grant(workspace));
    const next = await service.assign(nested);
    assert.equal(next.status, "completed");
    const settle = (entry) =>
      Object.assign(tasks.get(entry.assignmentId), {
        status: "cancelled",
        execution_outcome: "cancelled",
        control_revision: `sha256:${"b".repeat(64)}`,
      });
    settle(next);
    const replacement = {
      ...job,
      operationId: "replacement",
      assignmentId: next.assignmentId,
      attemptId: next.attemptId,
    };
    await write(grant(workspace));
    await assert.rejects(service.reassign(replacement), denied);
    await write(grant(workspace), grant(child));
    assert.equal((await service.reassign(replacement)).status, "completed");
    const group = {
      operationId: "queued",
      assignments: [job, job],
      concurrency: 1,
    };
    const first = await service.assignGroup(group);
    assert.deepEqual(
      first.members.map((x) => x.status),
      ["completed", "queued"],
    );
    assert.equal(await capacity(), 1);
    settle(first.members[0]);
    service.close();
    service = await DelegationService.open(options);
    delete process.env[setting];
    await assert.rejects(service.assignGroup(group), denied);
    process.env[setting] = file;
    await write();
    await assert.rejects(service.assignGroup(group), denied);
    assert.equal(await capacity(), 0);
    await write(grant(workspace));
    const second = await service.assignGroup(group);
    assert.deepEqual(
      second.members.map((x) => x.status),
      ["completed", "completed"],
    );
    settle(second.members[1]);
    await service.assignGroup(group);
    assert.equal(await capacity(), 0);
    const reserve = policy.reserveDelegationCapacity.bind(policy);
    policy.reserveDelegationCapacity = async (...args) => {
      const reply = await reserve(...args);
      if (reply.state === "reserved") await write();
      return reply;
    };
    const revoked = await service.assignGroup({
      operationId: "during-reservation",
      assignments: [job],
    });
    assert.equal(revoked.members[0].status, "failed");
    assert.equal(await capacity(), 0);
    assert.equal(operations.size, 5);
    policy.reserveDelegationCapacity = reserve;
    await write(grant(workspace));
    const recovered = await service.assignGroup({
      operationId: "after-revocation",
      assignments: [job],
    });
    assert.equal(recovered.members[0].status, "completed");
    settle(recovered.members[0]);
    await service.assignGroup({
      operationId: "after-revocation",
      assignments: [job],
    });
    assert.equal(await capacity(), 0);
    const { ConversationJournal } = await dependency(
      "@conductor/conversation/journal",
    );
    const { openWorkspaceScope } = await dependency(
      "@conductor/conversation/scope",
    );
    const { ConversationService } = await dependency("@conductor/conversation");
    const journal = new ConversationJournal(root);
    try {
      const { scope } = await openWorkspaceScope(workspace);
      journal.claim({
        scope,
        routeId: owner.routeId,
        kind: "start",
        operationId: "origin",
        ownerOperationId: "origin",
        digest: "origin",
        status: "completed",
        conversationId: "parent",
        launch: {
          cwd: workspace,
          provider: "codex",
          environmentId: "fixture-env",
        },
      });
    } finally {
      journal.close();
    }
    await write(grant(workspace), grant(child));
    execFileSync(process.env.CONDUCTOR_SENTINEL_FIXTURE_PYTHON, [
      "-B",
      "-c",
      `
from sentinel import Sentinel
from pathlib import Path
import sys
s=Sentinel(Path(sys.argv[1])/"sentinel.sqlite3")
s.set_delegation_capacity("fixture-project",project_active=3,group_active=2,members=3,attempts=6,reason="Allow both peers to run.")
from importlib.resources import files
import json
rule=json.loads(files("sentinel").joinpath("examples", "delegated-queue-review.json").read_text())
rule["scope"]["id"]="fixture-project"
draft=s.save_draft(rule)
s.publish(rule["id"],expected_generation=draft["draft_generation"])
`,
      root,
    ]);
    const pair = await service.assignGroup({
      operationId: "partners",
      assignments: [{ ...job, cwd: "child" }, job],
      concurrency: 2,
    });
    const [sender, recipient] = pair.members;
    const message = {
      operationId: "classified-peer",
      groupId: "partners",
      senderAssignmentId: sender.assignmentId,
      senderAttemptId: sender.attemptId,
      recipientAssignmentId: recipient.assignmentId,
      recipientAttemptId: recipient.attemptId,
      text: "Review this change",
    };
    delete process.env[setting];
    await assert.rejects(service.sendPeerMessage(message), {
      code: "authority_changed",
    });
    process.env[setting] = file;
    await write(grant(workspace));
    await assert.rejects(service.sendPeerMessage(message), denied);
    assert.equal(queue.size, 0);
    await write(grant(workspace), grant(child));
    const accepted = await service.sendPeerMessage(message);
    assert.equal(accepted.status, "accepted");
    const report = await service.assign({
      ...job,
      cwd: "child",
      parentConversationId: "parent",
      operationId: "reporter",
    });
    Object.assign(tasks.get(report.assignmentId), {
      status: "completed",
      result: {
        schema: "orchestration-mcp/task-result-1",
        task_id: report.assignmentId,
        attempt_id: report.attemptId,
        outcome: "completed",
        report: "Accepted report",
      },
      carrier_receipt: { message_id: 7, acknowledged: true },
    });
    await write(grant(workspace), grant(child, undefined, "restricted"));
    delete process.env[setting];
    await assert.rejects(service.notifyParent(report.assignmentId), {
      code: "authority_changed",
    });
    process.env[setting] = file;
    await assert.rejects(service.notifyParent(report.assignmentId), denied);
    await write(grant(workspace), grant(child));
    const notice = await service.notifyParent(report.assignmentId);
    assert.equal(notice.status, "accepted");
    service.close();
    service = await DelegationService.open(options);
    const openQueue = (approval) =>
      ConversationService.open({
        ...options,
        policy: new SentinelPolicy({ ...policySettings, approval }),
        followupAuthority: (id) => service.authorizeFollowupDispatch(id),
      });
    const conversations = await openQueue();
    try {
      for (const [receipt, conversationId] of [
        [accepted, recipient.childConversationId],
        [notice, "parent"],
      ]) {
        const release = {
          operationId: `dispatch-${conversationId}`,
          conversationId,
          queueOperationId: receipt.operationId ?? receipt.notificationId,
        };
        await write(grant(workspace));
        await assert.rejects(conversations.dispatchQueue(release), denied);
        assert.equal(queue.get(receipt.queueId).status, "queued");
        await write(grant(workspace), grant(child));
        const pending = await conversations
          .dispatchDelegationQueue(release)
          .catch((error) => error);
        assert.equal(pending.code, "policy_approval_required");
        assert.equal(queue.get(receipt.queueId).status, "queued");
        const approvalId = pending.decision.approval_id;
        const endpoint = `${policySettings.url}/v1/approvals/${approvalId}`;
        const headers = {
          authorization: `Bearer ${process.env.CONDUCTOR_SENTINEL_OPERATOR}`,
          "content-type": "application/json",
        };
        const review = await fetch(endpoint, { headers });
        assert.equal(review.status, 200);
        const { request } = await review.json();
        const facts = request.context;
        assert.equal(facts.queue_id, receipt.queueId);
        assert.equal(facts.queue_revision, 1);
        assert.equal(
          facts.queue_text_digest,
          `sha256:${hash(queue.get(receipt.queueId).text)}`,
        );
        assert.doesNotMatch(
          JSON.stringify(request),
          /Review this change|Accepted report/,
        );
        if (receipt === accepted) {
          assert.equal(facts.followup_kind, "peer_message");
          assert.equal(facts.group_id, message.groupId);
          assert.equal(facts.sender_attempt_id, sender.attemptId);
          assert.equal(facts.recipient_attempt_id, recipient.attemptId);
          assert.equal(facts.recipient_conversation_id, conversationId);
        } else {
          assert.equal(facts.followup_kind, "parent_notification");
          assert.equal(facts.attempt_id, report.attemptId);
          assert.equal(facts.parent_conversation_id, conversationId);
          assert.equal(facts.carrier_message_id, 7);
          assert.equal(facts.report_outcome, "completed");
        }
        const approved = await fetch(`${endpoint}/review`, {
          method: "POST",
          headers,
          body: JSON.stringify({ resolution: "approved" }),
        });
        assert.equal(approved.status, 200);
        const resumed = await openQueue({
          operationKey: release.operationId,
          approvalId,
        });
        try {
          const released = await resumed.dispatchDelegationQueue(release);
          assert.equal(released.status, "accepted");
          assert.deepEqual(
            await conversations.dispatchDelegationQueue(release),
            released,
          );
        } finally {
          resumed.close();
        }
        assert.equal(queue.get(receipt.queueId).status, "delivered");
      }
    } finally {
      conversations.close();
    }
  } finally {
    service.close();
  }
};
await run();
console.log(
  "Classified delegation passed",
  descriptor ? "Suite" : "fixture",
  process.platform,
);
