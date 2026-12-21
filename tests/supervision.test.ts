import { execFileSync, spawn } from "node:child_process";
import { createHmac, randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { Client } from "@modelcontextprotocol/client";
import { StdioClientTransport } from "@modelcontextprotocol/client/stdio";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { openPrivateDatabase } from "../packages/core/operations/dist/index.js";
import {
  type GovernedOperation,
  SentinelPolicy,
  SentinelPolicyError,
} from "../packages/core/operations/dist/sentinel.js";
import type { ConversationOwner } from "../packages/integrations/manager-suite/dist/index.js";
import { localWorkManager } from "../packages/integrations/manager-suite/dist/work-manager.js";
import {
  AutomationScheduler,
  AutomationService,
} from "../packages/orchestration/automation/dist/index.js";
import { scheduledSupervision } from "../packages/orchestration/automation-host/dist/targets.js";
import { WebhookInbox } from "../packages/orchestration/automation-host/dist/webhooks.js";
import {
  type ConversationOperation,
  ConversationService,
} from "../packages/orchestration/conversation/dist/index.js";
import { ConversationJournal } from "../packages/orchestration/conversation/dist/journal.js";
import {
  hash,
  openWorkspaceScope,
} from "../packages/orchestration/conversation/dist/scope.js";
import { operationEventSource } from "../packages/orchestration/operation-management/dist/automation-source.js";
import {
  automationOperations,
  supervisionOperations,
  workOperations,
} from "../packages/orchestration/operation-management/dist/domain-sources.js";
import { OperationManagement } from "../packages/orchestration/operation-management/dist/index.js";
import { openCarrierHumanEscalation } from "../packages/orchestration/supervision/dist/carrier-escalations.js";
import {
  type CarrierObservationOwner,
  type Checkpoint,
  type DelegationActionOwner,
  type EvaluationActor,
  type HumanEscalationOwner,
  type ObservationOwners,
  SupervisionError,
  SupervisionService,
  type WorkflowInterventionOwner,
  type WorkReassignmentOwner,
} from "../packages/orchestration/supervision/dist/index.js";
import { localWorkReassignment } from "../packages/orchestration/supervision/dist/local.js";
import { WorkService } from "../packages/orchestration/work/dist/index.js";
import { sentinelPython, startSentinel } from "./fixtures/sentinel.js";

const carrierPython = process.env.CONDUCTOR_CARRIER_FIXTURE_PYTHON;
const workPython = process.env.CONDUCTOR_WORK_MANAGER_TEST_PYTHON;
const suiteWorkPython = process.env.CONDUCTOR_SUITE_WORK_TEST_PYTHON;
const suiteRoot = process.env.CONDUCTOR_SUITE_ROOT;

const observed = {
  kind: "conversation_turn",
  conversationId: "target",
  turnId: "initial",
} as const;
const mandate = {
  title: "Review an accepted result",
  instruction: "Check the reported outcome.",
  supervisor: { conversationId: "supervisor" },
  watches: [observed],
  followUpTargets: ["target"],
  limits: { maxActionsPerEvaluation: 1 },
};
type Conversations = ConstructorParameters<
  typeof SupervisionService
>[0]["conversations"];

function receipt(
  operationId: string,
  conversationId: string,
  turnId: string | null,
): ConversationOperation {
  return {
    operationId,
    ownerOperationId: operationId,
    ownerAttemptId: null,
    turnId,
    conversationId,
    status: "accepted",
    kind: "send",
    launch: null,
    parentConversationId: null,
    executionId: null,
    resourceSnapshotRef: null,
    memberOperationIds: null,
    error: null,
  };
}

function owner() {
  const operations = new Map<string, ConversationOperation>();
  const results = new Map<
    string,
    { turn_id: string; status: string; final_text: string }
  >();
  const lost = new Set<string>();
  const turnKey = (conversationId: string, turnId: string) =>
    JSON.stringify([conversationId, turnId]);
  const settle = (
    conversationId: string,
    turnId: string,
    text: string,
    status = "completed",
  ) => {
    results.set(turnKey(conversationId, turnId), {
      turn_id: turnId,
      status,
      final_text: text,
    });
  };
  const conversations: Conversations = {
    inspect: vi.fn(async (conversationId) => {
      if (!["target", "supervisor", "new-supervisor"].includes(conversationId))
        throw new SupervisionError("not_found", "Unknown conversation.");
      return { conversation_id: conversationId };
    }),
    inspectOperation: vi.fn(async (key) => {
      const operation = operations.get(key);
      if (!operation)
        throw new SupervisionError("not_found", "No receipt yet.");
      return operation;
    }),
    result: vi.fn(async (conversationId, turnId) => {
      const result = results.get(turnKey(conversationId, turnId));
      if (!result)
        throw new SupervisionError("not_found", "The turn has no result yet.");
      return result;
    }),
    start: vi.fn<Conversations["start"]>(async ({ operationId }) => ({
      ...receipt(operationId, "new-supervisor", null),
      kind: "start",
      status: "completed",
    })),
    send: vi.fn(async ({ operationId, conversationId }) => {
      const earlier = operations.get(operationId);
      if (earlier) return earlier;
      const operation = receipt(
        operationId,
        conversationId,
        `turn-${operations.size + 1}`,
      );
      operations.set(operationId, operation);
      if (lost.delete(conversationId))
        throw new SupervisionError(
          "connection_lost",
          "Dropped accepted reply.",
        );
      return operation;
    }),
    control: vi.fn<Conversations["control"]>(
      async ({ action, operationId, conversationId }) => ({
        ...receipt(operationId, conversationId, null),
        kind: action,
        status: "completed",
      }),
    ),
  };
  return { conversations, settle, operations, lost };
}

let directory: string;
const removeMonitorOrigins = `
  DROP TRIGGER monitors_operation_insert;
  DROP TRIGGER monitors_operation_update;
  ALTER TABLE monitors DROP COLUMN automation_origin;
  ALTER TABLE monitors DROP COLUMN evaluation_origin;
  ALTER TABLE observations DROP COLUMN automation_origin;
  ALTER TABLE evaluations DROP COLUMN automation_origin;
  ALTER TABLE operator_requests DROP COLUMN automation_origin;
`;
const open: SupervisionService[] = [];
beforeEach(async () => {
  directory = await mkdtemp(join(tmpdir(), "supervision-"));
});
afterEach(async () => {
  while (open.length) open.pop()?.close();
  await rm(directory, { recursive: true, force: true });
});

function service(
  fixture: ReturnType<typeof owner>,
  scope = "suite:project",
  observationOwners?: ObservationOwners,
  now?: () => number,
) {
  const service = new SupervisionService({
    directory,
    scope,
    conversations: fixture.conversations,
    observationOwners,
    now,
  });
  open.push(service);
  return service;
}

function restart(
  current: SupervisionService,
  fixture: ReturnType<typeof owner>,
  now?: () => number,
) {
  open.splice(open.indexOf(current), 1);
  current.close();
  return service(fixture, undefined, undefined, now);
}

it.skipIf(!sentinelPython)(
  "reviews broader mandate revisions once across restart and rejects stale generations",
  async () => {
    const fixture = owner();
    const sentinel = await startSentinel(directory, undefined, {
      mandateReview: true,
    });
    const start = () => {
      const service = new SupervisionService({
        directory,
        scope: "suite:project",
        conversations: fixture.conversations,
        humanEscalation: {
          lookup: async () => null,
          publish: async () => {
            throw new Error("A grant must not publish a message");
          },
        },
        policy: new SentinelPolicy({
          url: sentinel.url,
          token: sentinel.client,
          project: "fixture-project",
          actor: "fixture-actor",
        }),
      });
      open.push(service);
      return service;
    };
    try {
      let runtime = start();
      const { monitor } = await runtime.create({
        key: "mandate-editor",
        mandate: {
          ...mandate,
          followUpTargets: [],
          limits: {
            maxEvaluations: 5,
            maxActionsPerEvaluation: 1,
            deadline: 4_000_000_000_000,
          },
        },
      });
      const request = {
        name: "revise" as const,
        key: "reviewed",
        monitorId: monitor.id,
        revision: {
          expectedRevision: 1,
          expectedGeneration: 1,
          direction: "Private instructions must stay with the monitor.",
          humanEscalation: {
            dataset: "mail",
            mailbox: "monitor",
            recipient: "operator",
          },
          limits: { maxActionsPerEvaluation: 2, deadline: 4_000_000_000_001 },
          followUpTargets: ["target"],
          allowSteering: true,
          workflowActions: ["hold" as const],
          delegationActions: ["assign" as const],
        },
      };
      expect(() => runtime.revise(monitor.id, request.revision)).toThrow(
        expect.objectContaining({ code: "configuration" }),
      );
      await expect(
        runtime.applyOperatorControl({
          ...request,
          revision: { ...request.revision, expectedGeneration: 2 },
        }),
      ).rejects.toMatchObject({ code: "revision_conflict" });
      await expect(
        runtime.applyOperatorControl({
          ...request,
          revision: { ...request.revision, followUpTargets: ["supervisor"] },
        }),
      ).rejects.toMatchObject({ code: "scope" });
      const pending = await runtime
        .applyOperatorControl(request)
        .catch((error) => error);
      expect(pending).toMatchObject({ code: "policy_approval_required" });
      const approvalId = pending.decision.approval_id;
      expect(runtime.inspect(monitor.id).monitor.revision).toBe(1);
      open.pop()?.close();
      runtime = start();
      await expect(runtime.applyOperatorControl(request)).rejects.toMatchObject(
        {
          code: "policy_approval_required",
          decision: { approval_id: approvalId },
        },
      );
      await expect(
        runtime.applyOperatorControl({
          ...request,
          revision: {
            ...request.revision,
            direction: "Swap the reviewed objective.",
          },
        }),
      ).rejects.toMatchObject({ code: "conflict" });
      const review = await fetch(
        `${sentinel.url}/v1/approvals/${approvalId}/review`,
        {
          method: "POST",
          headers: {
            authorization: `Bearer ${sentinel.operator}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({ resolution: "approved" }),
        },
      );
      expect(review.status).toBe(200);
      await expect(
        runtime.applyOperatorControl(request),
      ).resolves.toMatchObject({ revision: 2, generation: 2, replayed: false });
      expect(runtime.inspect(monitor.id).mandate).toMatchObject({
        followUpTargets: ["target"],
        allowSteering: true,
        workflowActions: ["hold"],
        delegationActions: ["assign"],
        humanEscalation: request.revision.humanEscalation,
      });
      const restrict = {
        name: "revise" as const,
        key: "restriction",
        monitorId: monitor.id,
        revision: {
          expectedRevision: 2,
          expectedGeneration: 2,
          allowSteering: false,
          limits: { maxEvaluations: 2 },
          humanEscalation: null,
          followUpTargets: [],
        },
      };
      await expect(
        runtime.applyOperatorControl(restrict),
      ).resolves.toMatchObject({ revision: 3, generation: 3 });
      await expect(runtime.applyOperatorControl(request)).resolves.toEqual({
        revision: 2,
        generation: 2,
        replayed: true,
      });
      expect(runtime.inspect(monitor.id).mandate.followUpTargets).toEqual([]);
      expect(
        runtime.inspect(monitor.id).mandate.humanEscalation,
      ).toBeUndefined();
      await expect(
        runtime.applyOperatorControl({ ...request, key: "stale" }),
      ).rejects.toMatchObject({ code: "revision_conflict" });
    } finally {
      await sentinel.close();
    }
  },
  45_000,
);

it.skipIf(!sentinelPython)(
  "checks mandate admission on effective grants and later edits",
  async () => {
    const fixture = owner();
    const sentinel = await startSentinel(directory, undefined, {
      mandateReview: true,
      mandateScope: "suite:project",
    });
    const start = (scope: string) => {
      const runtime = new SupervisionService({
        directory,
        scope,
        conversations: fixture.conversations,
        policy: new SentinelPolicy({
          url: sentinel.url,
          token: sentinel.client,
          project: "fixture-project",
          actor: "fixture-actor",
        }),
      });
      open.push(runtime);
      return runtime;
    };
    try {
      const runtime = start("suite:project");
      const passive = { ...mandate, followUpTargets: [] };
      const bounded = {
        ...mandate,
        completionCriteria: "Wait for the exact receipt.",
        limits: { deadline: 4_000_000_000_000 },
      };
      await expect(
        start("suite:other").create({ key: "wrong-scope", mandate: bounded }),
      ).rejects.toMatchObject({ code: "policy_denied" });
      for (const [i, grant] of [
        { followUpTargets: ["target"] },
        { allowSteering: true },
        { nesting: { maxDepth: 1, maxChildren: 1 } },
        { workflowActions: ["hold"] as ["hold"] },
        { delegationActions: ["assign"] as ["assign"] },
        {
          humanEscalation: {
            dataset: "support",
            mailbox: "help",
            recipient: "operator",
          },
        },
      ].entries()) {
        await expect(
          runtime.create({
            key: `incomplete-${i}`,
            mandate: { ...passive, ...grant },
          }),
        ).rejects.toMatchObject({ code: "policy_denied" });
      }
      await expect(
        runtime.create({
          key: "blank",
          mandate: { ...bounded, completionCriteria: "  " },
        }),
      ).rejects.toMatchObject({ code: "policy_denied" });
      const { monitor } = await runtime.create({
        key: "passive",
        mandate: passive,
      });
      await expect(
        runtime.applyOperatorControl({
          key: "expand",
          name: "revise",
          monitorId: monitor.id,
          revision: {
            expectedGeneration: 1,
            expectedRevision: 1,
            followUpTargets: ["target"],
          },
        }),
      ).rejects.toMatchObject({ code: "policy_denied" });
      expect(runtime.inspect(monitor.id).monitor.revision).toBe(1);
      const active = await runtime.create({
        key: "complete",
        mandate: {
          ...bounded,
          supervisor: { conversationId: "new-supervisor" },
        },
      });
      await expect(
        runtime.applyOperatorControl({
          key: "strip",
          name: "revise",
          monitorId: active.monitor.id,
          revision: {
            expectedGeneration: 1,
            expectedRevision: 1,
            completionCriteria: " ",
          },
        }),
      ).rejects.toMatchObject({ code: "policy_denied" });
    } finally {
      await sentinel.close();
    }
  },
  45_000,
);

it("rechecks mandate admission deadlines at commit and preserves completed receipts", async () => {
  let now = 100;
  const fixture = owner();
  const authorize = vi.fn(async () => "allowed");
  const runtime = new SupervisionService({
    directory,
    scope: "suite:project",
    conversations: fixture.conversations,
    now: () => now,
    policy: { enforcementIdentity: "live", authorize },
  });
  open.push(runtime);
  const request = {
    key: "deadline",
    mandate: {
      ...mandate,
      limits: { deadline: 150 },
      completionCriteria: "Inspect the receipt.",
    },
  };
  authorize.mockImplementationOnce(async () => {
    now = 150;
    return "allowed";
  });
  await expect(runtime.create(request)).rejects.toMatchObject({
    code: "authority_revoked",
  });
  now = 120;
  const { monitor } = await runtime.create(request);
  const edit = {
    key: "new-deadline",
    name: "revise" as const,
    monitorId: monitor.id,
    revision: {
      expectedRevision: 1,
      expectedGeneration: 1,
      limits: { deadline: 140 },
    },
  };
  await expect(
    runtime.applyOperatorControl(edit, undefined, undefined, async () => {
      now = 140;
    }),
  ).rejects.toMatchObject({ code: "authority_revoked" });
  now = 151;
  expect((await runtime.create(request)).replayed).toBe(true);
  expect(runtime.inspect(monitor.id).monitor.revision).toBe(1);
  expect(authorize).toHaveBeenCalledTimes(3);
});

it("pins monitor controls to the displayed generation and rechecks before commit", async () => {
  const fixture = owner();
  const runtime = service(fixture);
  const { monitor } = await runtime.create({ key: "controlled", mandate });
  const authorize = vi.fn(async () => "allow");
  const governed = new SupervisionService({
    directory,
    scope: "suite:project",
    conversations: fixture.conversations,
    policy: { enforcementIdentity: "operator", authorize },
  });
  open.push(governed);
  for (const name of ["pause", "resume", "cancel"] as const) {
    expect(() => governed[name](monitor.id)).toThrow(/governed/);
    for (const version of [{ expectedRevision: 2 }, { expectedGeneration: 2 }])
      await expect(
        governed.applyOperatorControl({
          name,
          key: name,
          monitorId: monitor.id,
          ...version,
        }),
      ).rejects.toMatchObject({ code: "revision_conflict" });
  }
  expect(authorize).not.toHaveBeenCalled();
  const request = {
    name: "pause" as const,
    key: "pause",
    monitorId: monitor.id,
    expectedRevision: 1,
    expectedGeneration: 1,
  };
  await expect(
    governed.applyOperatorControl(request, undefined, undefined, async () => {
      runtime.pause(monitor.id);
      runtime.resume(monitor.id);
    }),
  ).rejects.toMatchObject({ code: "revision_conflict" });
  const pause = { ...request, expectedGeneration: 3 };
  expect(await governed.applyOperatorControl(pause)).toMatchObject({
    generation: 4,
  });
  const resume = {
    ...request,
    name: "resume" as const,
    key: "resume",
    expectedGeneration: 4,
  };
  expect(await governed.applyOperatorControl(resume)).toMatchObject({
    generation: 5,
  });
  expect(await governed.applyOperatorControl(pause)).toMatchObject({
    generation: 4,
    replayed: true,
  });
  expect(authorize).toHaveBeenCalledTimes(3);
  expect(runtime.inspect(monitor.id).monitor).toMatchObject({
    state: "waiting",
    generation: 5,
  });
});

it("refuses to resume an expired or exhausted monitor without changing its state", async () => {
  let now = 100;
  const fixture = owner();
  const runtime = service(fixture, undefined, undefined, () => now);
  const first = await runtime.create({
    key: "expired",
    mandate: {
      ...mandate,
      supervisor: { conversationId: "new-supervisor" },
      limits: { deadline: 200 },
    },
  });
  runtime.pause(first.monitor.id);
  const second = await runtime.create({
    key: "exhausted",
    mandate: { ...mandate, watches: [], limits: { maxEvaluations: 1 } },
  });
  await runtime.tick();
  runtime.pause(second.monitor.id);
  now = 200;
  for (const [monitorId, code] of [
    [first.monitor.id, "authority_revoked"],
    [second.monitor.id, "evaluation_limit"],
  ] as const) {
    const before = runtime.inspect(monitorId);
    await expect(
      runtime.applyOperatorControl({
        name: "resume",
        key: `resume-${monitorId}`,
        monitorId,
      }),
    ).rejects.toMatchObject({ code });
    expect(runtime.inspect(monitorId)).toEqual(before);
    runtime.cancel(monitorId);
  }
});

it("rechecks the monitor generation after authorization and rejects unreviewed grant expansion", async () => {
  const fixture = owner();
  const runtime = service(fixture);
  const { monitor } = await runtime.create({ key: "race-monitor", mandate });
  const change = {
    key: "editor",
    monitorId: monitor.id,
    name: "revise" as const,
    revision: {
      expectedRevision: 1,
      expectedGeneration: 1,
      limits: { maxEvaluations: 4 },
    },
  };
  const authorize = vi.fn(async () => "allow");
  const governed = new SupervisionService({
    directory,
    scope: "suite:project",
    conversations: fixture.conversations,
    policy: { enforcementIdentity: "reviewer", authorize },
  });
  open.push(governed);
  await expect(
    governed.applyOperatorControl({
      ...change,
      revision: { ...change.revision, allowSteering: true },
    }),
  ).rejects.toMatchObject({ code: "scope" });
  await expect(
    governed.applyOperatorControl(change, undefined, undefined, async () => {
      runtime.pause(monitor.id);
      runtime.resume(monitor.id);
    }),
  ).rejects.toMatchObject({ code: "revision_conflict" });
  expect(runtime.inspect(monitor.id).monitor).toMatchObject({
    revision: 1,
    generation: 3,
  });
  await expect(governed.applyOperatorControl(change)).rejects.toMatchObject({
    code: "revision_conflict",
  });
  expect(authorize).toHaveBeenCalledTimes(2);
});

it("enforces Work admission at monitor creation and replays an accepted monitor", async () => {
  const fixture = owner();
  const runtime = service(fixture);
  const peer = service(fixture);
  const entered = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  vi.mocked(fixture.conversations.inspect).mockImplementationOnce(
    async (id) => {
      entered.resolve();
      await release.promise;
      return { conversation_id: id };
    },
  );
  let canDispatch = true;
  const admission = () => canDispatch;
  const creation = runtime.create({ key: "expired-work", mandate }, admission);
  const expired = expect(creation).rejects.toMatchObject({
    code: "authority_revoked",
  });
  try {
    await Promise.race([entered.promise, creation]);
    canDispatch = false;
    expect(peer.confirmUnsubmittedCreation("expired-work")).toBe(true);
  } finally {
    release.resolve();
    await expired;
  }
  expect(peer.lookup("expired-work")).toBeNull();
  canDispatch = true;
  const input = { key: "accepted-work", mandate };
  const { monitor } = await runtime.create(input, admission);
  canDispatch = false;
  expect(peer.confirmUnsubmittedCreation(input.key)).toBe(false);
  expect(await peer.create(input, admission)).toMatchObject({
    monitor: { id: monitor.id },
    replayed: true,
  });
});

it.skipIf(!sentinelPython)(
  "carries an enrolled mandate across revision and checks revocation after a worker restore",
  async () => {
    if (!sentinelPython) throw new Error("Sentinel is required.");
    const python = sentinelPython;
    const fixture = owner();
    const scope = "governed-project";
    const sentinel = await startSentinel(directory);
    function administer(script: string, ...args: string[]) {
      return execFileSync(
        python,
        [
          "-c",
          `
import json, sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
project = "fixture-project"
${script}
`,
          join(directory, "sentinel.sqlite3"),
          ...args,
        ],
        { encoding: "utf8" },
      );
    }
    try {
      const tokens: Record<"author" | "supervisor", string> = JSON.parse(
        administer(
          `
def register(actor, kind, operations, **limits):
    s.register_service(dict(schema_version=1, service_id=actor, project_id=project, actor_id=actor,
        principal=dict(id=actor, kind=kind), role="client", api_operations=["evaluate","verifyDecisionPrincipal"],
        owners=[dict(scope=sys.argv[2],route=sys.argv[2],operations=operations,**limits)]),operator_id="admin")
    return s.issue_credential(project,actor,"client",service_id=actor)["token"]
draft = s.save_draft(dict(schema_version=1, id="revise-enrolled", operation="supervision.revise",
    scope=dict(type="project",id=project),rules=[dict(id="source",reason="Require the original author.",
    effect="ALLOW",when={"all":[dict(field="initiator.id",op="eq",value="author"),
                                dict(field="principal.kind",op="eq",value="supervisor")]})]))
s.publish("revise-enrolled",expected_generation=draft["draft_generation"])
draft = s.save_draft(dict(schema_version=1,id="watch-enrolled",operation="supervision.watch",
    scope=dict(type="project",id=project),rules=[dict(id="watch",reason="Verify the mandate.",
    effect="ALLOW",when=dict(field="initiator.id",op="eq",value="author"))]))
s.publish("watch-enrolled",expected_generation=draft["draft_generation"])
print(json.dumps(dict(author=register("author","human",["supervision.create"]),
    supervisor=register("supervisor","supervisor",["supervision.evaluate","supervision.revise",
                        "supervision.watch","supervision.evaluation_read_evidence"], require_mandate_authority=True))))
`,
          scope,
        ),
      );
      const start = (actor: keyof typeof tokens) => {
        const runtime = new SupervisionService({
          directory,
          scope,
          conversations: fixture.conversations,
          policy: new SentinelPolicy({
            url: sentinel.url,
            project: "fixture-project",
            actor,
            token: tokens[actor],
          }),
        });
        open.push(runtime);
        return runtime;
      };
      const author = start("author");
      const create = (conversationId: string) =>
        author.create({
          key: `protected-${conversationId}`,
          mandate: {
            ...mandate,
            supervisor: { conversationId },
            watches: [observed],
            evaluateOnCreate: true,
          },
        });
      const { monitor } = await create("supervisor");
      const revise = {
        name: "revise" as const,
        key: "update",
        monitorId: monitor.id,
        revision: {
          expectedRevision: 1,
          expectedGeneration: 1,
          instruction: "Check the evidence again.",
        },
      };
      const offline = service(fixture, scope);
      await expect(offline.applyOperatorControl(revise)).rejects.toMatchObject({
        code: "policy_unavailable",
      });
      const supervisor = start("supervisor");
      fixture.settle("target", "initial", "Observed under mandate.");
      await expect(
        supervisor.applyOperatorControl(revise),
      ).resolves.toMatchObject({ revision: 2 });
      await supervisor.tick();
      expect(supervisor.inspect(monitor.id).evaluation?.phase).toBe("active");
      expect(fixture.conversations.send).toHaveBeenCalledTimes(1);
      const actor = actorOf(supervisor, monitor.id);
      const id = observation(supervisor, monitor.id);
      await expect(
        supervisor.readEvidence(monitor.id, id, 0, actor),
      ).resolves.toBeDefined();
      await expect(
        offline.readEvidence(monitor.id, id, 0, actor),
      ).rejects.toMatchObject({ code: "policy_unavailable" });
      const { monitor: second } = await create("new-supervisor");
      const original = author
        .activity(second.id)
        .items.find((item) => item.kind === "policy_authorized")
        ?.data.policyDecisionId;
      if (typeof original !== "string")
        throw new Error("Missing mandate decision.");
      const restore = vi.fn<NonNullable<Conversations["resumeEvaluation"]>>(
        async ({ operationId, conversationId }) => {
          administer(
            `s.restrict_decision_grant(project,sys.argv[2],operator="admin",reason="Withdraw",revoke=True)`,
            original,
          );
          return {
            ...receipt(operationId, conversationId, null),
            kind: "resume",
            status: "completed",
          };
        },
      );
      fixture.conversations.resumeEvaluation = restore;
      await supervisor.tick();
      expect(restore).toHaveBeenCalledTimes(1);
      expect(fixture.conversations.send).toHaveBeenCalledTimes(1);
      expect(supervisor.inspect(second.id).monitor.error).toContain(
        "policy_denied",
      );
      const root = author
        .activity(monitor.id)
        .items.find((item) => item.kind === "policy_authorized")
        ?.data.policyDecisionId;
      if (typeof root !== "string")
        throw new Error("Missing original mandate.");
      administer(
        `s.restrict_decision_grant(project,sys.argv[2],operator="admin",reason="Withdraw",revoke=True)`,
        root,
      );
      await expect(
        supervisor.readEvidence(monitor.id, id, 0, actor),
      ).rejects.toMatchObject({ code: "policy_denied" });
    } finally {
      await sentinel.close();
    }
  },
);

it.skipIf(!sentinelPython)(
  "governs monitor admission, exact evaluation actions and operator cancellation",
  async () => {
    const fixture = owner();
    const sentinel = await startSentinel(directory);
    try {
      const options = {
        url: sentinel.url,
        token: sentinel.client,
        project: "fixture-project",
        actor: "fixture-actor",
      };
      const openGoverned = (policy: SentinelPolicy) => {
        const supervision = new SupervisionService({
          directory,
          scope: "governed-project",
          conversations: fixture.conversations,
          policy,
        });
        open.push(supervision);
        return supervision;
      };
      const supervision = openGoverned(new SentinelPolicy(options));
      await expect(
        supervision.create({
          key: "too-many-watches",
          mandate: {
            ...mandate,
            watches: [observed, { kind: "timer", intervalSeconds: 60 }],
          },
        }),
      ).rejects.toMatchObject({ code: "policy_denied" });
      expect(supervision.lookup("too-many-watches")).toBeNull();
      const request = { key: "admitted-monitor", mandate };
      const { monitor } = await supervision.create(request);
      const recovered = openGoverned(new SentinelPolicy(options));
      const other = openGoverned(
        new SentinelPolicy({ ...options, actor: "other-operator" }),
      );
      const offline = service(fixture, "governed-project");
      await expect(recovered.create(request)).resolves.toMatchObject({
        replayed: true,
        monitor: { id: monitor.id },
      });
      for (const unauthorized of [other, offline])
        await expect(unauthorized.create(request)).rejects.toMatchObject({
          code: "policy_unavailable",
        });
      fixture.settle(
        observed.conversationId,
        observed.turnId,
        "Ready for review.",
      );
      await supervision.tick();
      const evaluation = supervision.inspect(monitor.id).evaluation;
      if (!evaluation?.conversationId || !evaluation.turnId)
        throw new Error("The evaluation has no accepted owner turn.");
      await expect(
        supervision.followUp(
          {
            monitorId: monitor.id,
            evaluationId: evaluation.id,
            conversationId: evaluation.conversationId,
            turnId: evaluation.turnId,
          },
          {
            key: "protected-followup",
            conversationId: "target",
            text: "Send the protected follow-up.",
          },
        ),
      ).rejects.toMatchObject({
        code: "policy_denied",
      });
      expect(fixture.conversations.send).toHaveBeenCalledTimes(1);
      const cancel = {
        name: "cancel",
        monitorId: monitor.id,
        key: "cancel-monitor",
      } as const;
      const pending = await supervision
        .applyOperatorControl(cancel)
        .catch((error) => error);
      expect(pending).toMatchObject({ code: "policy_approval_required" });
      const approvalId = pending.decision?.approval_id;
      expect(typeof approvalId).toBe("string");
      expect(supervision.inspect(monitor.id).monitor.state).toBe("running");
      const reviewed = await fetch(
        `${sentinel.url}/v1/approvals/${approvalId}/review`,
        {
          method: "POST",
          headers: {
            authorization: `Bearer ${sentinel.operator}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({ resolution: "approved" }),
        },
      );
      expect(reviewed.status).toBe(200);
      const approved = openGoverned(
        new SentinelPolicy({
          ...options,
          approval: { operationKey: cancel.key, approvalId },
        }),
      );
      expect(await approved.applyOperatorControl(cancel)).toMatchObject({
        replayed: false,
      });
      expect(approved.inspect(monitor.id).monitor.state).toBe("cancelled");
      expect(await approved.applyOperatorControl(cancel)).toMatchObject({
        replayed: true,
      });
      await expect(
        recovered.applyOperatorControl(cancel),
      ).resolves.toMatchObject({ replayed: true });
      for (const unauthorized of [other, offline])
        await expect(
          unauthorized.applyOperatorControl(cancel),
        ).rejects.toMatchObject({ code: "policy_unavailable" });
      expect(() => offline.operatorControl(cancel)).toThrow(/Restore Sentinel/);
    } finally {
      await sentinel.close();
    }
  },
);

it.skipIf(!sentinelPython).each(["webhook", "asynchronous source"] as const)(
  "rechecks a %s after Sentinel authorizes the exact monitor wake",
  async (mode) => {
    if (!sentinelPython)
      throw new Error("Set the Sentinel fixture interpreter.");
    const sentinel = await startSentinel(directory);
    const close: (() => void | Promise<void>)[] = [sentinel.close];
    try {
      execFileSync(sentinelPython, [
        "-c",
        `
import sys
from sentinel import Sentinel
sentinel = Sentinel(sys.argv[1])
for operation in ("supervision.wake", "automation.dispatch"):
    policy = {
        "schema_version": 1, "id": "test-monitor-" + operation.replace(".", "-"),
        "operation": operation, "scope": {"type": "project", "id": "fixture-project"},
        "rules": [{"id": "allow-wake", "effect": "ALLOW", "reason": "Authorize the monitor fixture.",
                   "when": {"field": "resource_id", "op": "exists"}}],
    }
    draft = sentinel.save_draft(policy, expected_generation=0)
    sentinel.publish(policy["id"], expected_generation=draft["draft_generation"])
`,
        join(directory, "sentinel.sqlite3"),
      ]);
      const fixture = owner();
      const policy = new SentinelPolicy({
        url: sentinel.url,
        token: sentinel.client,
        project: "fixture-project",
        actor: "fixture-actor",
      });
      const scope = "supervision:webhook";
      let secret = randomBytes(32);
      let now = Date.now();
      let revokeAtWake = true;
      const authorize = policy.authorize.bind(policy);
      const spy = vi
        .spyOn(policy, "authorize")
        .mockImplementation(async (...args) => {
          const decision = await authorize(...args);
          if (revokeAtWake && args[0].operation === "supervision.wake") {
            expect(decision).toEqual(expect.any(String));
            revokeAtWake = false;
            secret = randomBytes(32);
          }
          return decision;
        });
      close.unshift(() => spy.mockRestore());
      const supervision = new SupervisionService({
        directory,
        scope,
        conversations: fixture.conversations,
        policy,
      });
      open.push(supervision);
      const { monitor } = await supervision.create({
        key: "webhook-monitor",
        mandate: { ...mandate, watches: [], evaluateOnCreate: false },
      });
      const inbox = new WebhookInbox({
        directory,
        scope,
        now: () => now,
        channels: () => ({ monitors: secret.toString("hex") }),
      });
      close.unshift(() => inbox.close());
      const webhook = inbox.source();
      const scheduler = new AutomationService({
        directory,
        scope,
        now: () => now,
        policy,
        pollMs: 1,
        targets: {
          supervision: scheduledSupervision(supervision, "fixture:monitor"),
        },
        sources: {
          webhook:
            mode === "asynchronous source"
              ? {
                  validate: webhook.validate,
                  observe: webhook.observe,
                  async authorizeDispatch(source, eventId) {
                    return webhook.dispatchAllowed?.(source, eventId) === true;
                  },
                }
              : webhook,
        },
      });
      close.unshift(() => scheduler.close());
      const rule = await scheduler.createAuthorized({
        key: "wake-on-webhook",
        target: {
          kind: "supervision",
          reference: monitor.id,
          input: { expectedRevision: monitor.revision },
        },
        event: { source: { kind: "webhook", reference: "monitors" } },
      });
      const deliver = (id: string) => {
        const body = Buffer.from(
          JSON.stringify({ version: 1, id, type: "wake", payload: null }),
        );
        const timestamp = String(Math.floor(now / 1000));
        const signature = createHmac("sha256", secret)
          .update(`conductor.webhook.v1\nmonitors\n${timestamp}\n`)
          .update(body)
          .digest("hex");
        inbox.accept("monitors", timestamp, `v1=${signature}`, body);
      };
      deliver("revoked-at-wake");
      await scheduler.tick();
      const skipped = scheduler.inspect(rule.id)?.occurrences[0];
      expect(skipped).toMatchObject({
        state: "skipped",
        detail: "event_source_revoked",
      });
      expect(
        supervision.inspectOperatorControl({
          name: "wake",
          key: `automation:${skipped?.id}`,
          monitorId: monitor.id,
          expectedRevision: monitor.revision,
        }),
      ).toBeNull();
      await supervision.tick();
      expect(fixture.conversations.send).not.toHaveBeenCalled();
      now++;
      deliver("current-key");
      await scheduler.tick();
      const accepted = scheduler.inspect(rule.id)?.occurrences[1];
      expect(accepted).toMatchObject({
        state: "admitted",
        receipt: { monitorId: monitor.id },
      });
      const request = {
        name: "wake" as const,
        key: `automation:${accepted?.id}`,
        monitorId: monitor.id,
        expectedRevision: monitor.revision,
      };
      await expect(
        supervision.applyOperatorControl(request, () => false),
      ).resolves.toMatchObject({ replayed: true });
      await supervision.tick();
      expect(fixture.conversations.send).toHaveBeenCalledTimes(1);
      expect(
        supervision
          .activity(monitor.id)
          .items.filter(({ kind }) => kind === "scheduled_wakeup"),
      ).toHaveLength(1);
    } finally {
      for (const dispose of close) await dispose();
    }
  },
  30_000,
);

it.skipIf(!sentinelPython)(
  "checks the project budget after wake policy and before recording a scheduled monitor wake",
  async () => {
    if (!sentinelPython)
      throw new Error("Set the Sentinel fixture interpreter.");
    const sentinel = await startSentinel(directory, 100);
    const close: (() => void | Promise<void>)[] = [sentinel.close];
    try {
      const meterDecision = execFileSync(
        sentinelPython,
        [
          "-c",
          `
import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
for operation in ("supervision.wake", "automation.create", "automation.dispatch"):
    policy = {"schema_version": 1, "id": "budget-fixture-" + operation.replace(".", "-"),
        "operation": operation, "scope": {"type": "project", "id": "fixture-project"},
        "rules": [{"id": "allow-wake", "effect": "ALLOW", "reason": "Allow the exact schedule fixture.",
                   "when": {"field": "resource_id", "op": "exists"}}]}
    draft = s.save_draft(policy)
    s.publish(policy["id"], expected_generation=draft["draft_generation"])
run = s.evaluate({"schema_version": 1, "operation": "job.run", "project_id": "fixture-project",
    "actor_id": "fixture-actor", "resource_id": "meter-fixture",
    "context": {"conductor_operation": "workflow.submit"}})
assert run["effect"] == "ALLOW", run
decision = run["decision_id"]
s.ingest_event({"schema_version": 1, "decision_id": decision,
                "event_id": "budget-source", "sequence": 1, "kind": "started"})
print(decision)
`,
          join(directory, "sentinel.sqlite3"),
        ],
        { encoding: "utf8" },
      ).trim();
      const policy = new SentinelPolicy({
        url: sentinel.url,
        token: sentinel.client,
        project: "fixture-project",
        actor: "fixture-actor",
      });
      const fixture = owner();
      const scope = "supervision:automation-budget";
      const supervision = new SupervisionService({
        directory,
        scope,
        conversations: fixture.conversations,
        policy,
      });
      open.push(supervision);
      const { monitor } = await supervision.create({
        key: "budget-protected-monitor",
        mandate: { ...mandate, watches: [], evaluateOnCreate: false },
      });
      const authorize = policy.authorize.bind(policy);
      let meterAtWake = true;
      const spy = vi
        .spyOn(policy, "authorize")
        .mockImplementation(async (...args) => {
          const decision = await authorize(...args);
          if (meterAtWake && args[0].operation === "supervision.wake") {
            expect(decision).toEqual(expect.any(String));
            meterAtWake = false;
            const response = await fetch(`${sentinel.url}/v1/token-usage`, {
              method: "POST",
              headers: {
                authorization: `Bearer ${sentinel.meter}`,
                "content-type": "application/json",
              },
              body: JSON.stringify({
                schema_version: 1,
                decision_id: meterDecision,
                receipt_id: "spend-after-wake-review",
                input_tokens: 60,
                output_tokens: 0,
              }),
            });
            expect(response.status).toBe(200);
          }
          return decision;
        });
      close.unshift(() => spy.mockRestore());
      const now = Date.now();
      const scheduler = new AutomationService({
        directory,
        scope,
        now: () => now,
        policy,
        targets: {
          supervision: scheduledSupervision(supervision, "fixture:monitor"),
        },
      });
      close.unshift(() => scheduler.close());
      const schedule = (percent: number) =>
        scheduler.createAuthorized({
          key: `wake-at-budget-${percent}`,
          timing: { at: now },
          target: {
            kind: "supervision",
            reference: monitor.id,
            input: { expectedRevision: monitor.revision },
          },
          suspendOnBudget: { metric: "tokens", period: "day", percent },
        });
      const guarded = await schedule(60);
      await scheduler.tick(1);
      const observed = scheduler.inspect(guarded.id);
      expect(observed).toMatchObject({
        schedule: {
          enabled: false,
          lastSuspension: { budget: { used: "60", limit: "100" } },
        },
        occurrences: [
          {
            state: "skipped",
            receipt: { reason: "automation_project_budget_reached" },
          },
        ],
      });
      expect(
        supervision.inspectOperatorControl({
          name: "wake",
          key: `automation:${observed?.occurrences[0]?.id}`,
          monitorId: monitor.id,
          expectedRevision: monitor.revision,
        }),
      ).toBeNull();
      await supervision.tick();
      expect(fixture.conversations.send).not.toHaveBeenCalled();

      const withHeadroom = await schedule(80);
      await scheduler.tick(1);
      expect(scheduler.inspect(withHeadroom.id)?.occurrences[0]).toMatchObject({
        state: "admitted",
        receipt: { monitorId: monitor.id },
      });
      await supervision.tick();
      expect(fixture.conversations.send).toHaveBeenCalledTimes(1);
    } finally {
      for (const dispose of close) await dispose();
    }
  },
  45_000,
);

it("skips feedback from a send and a steer on the same turn without inheriting unrelated controls", async () => {
  const journal = new ConversationJournal(directory);
  const fixture = owner();
  const scope = "suite:project";
  const routeId = "chat-owner";
  fixture.conversations.turnAutomationOrigin = async (conversation, turn) =>
    journal.turnAutomationOrigin(scope, routeId, conversation, turn);
  const supervision = service(fixture);
  const operations = new OperationManagement({
    directory,
    scope: "activity:turn-lineage",
    sources: [supervisionOperations(supervision)],
  });
  const scheduler = new AutomationService({
    directory,
    scope: "automation:turn-lineage",
    now: () => 100,
    targets: {
      supervision: scheduledSupervision(supervision, "fixture:monitor"),
    },
    sources: { "conductor-operation": operationEventSource(operations) },
  });
  try {
    const { monitor } = await supervision.create({
      key: "watch-directed-turn",
      mandate: { ...mandate, evaluateOnCreate: false },
    });
    const view = operations.list({ kind: "supervision" }).operations[0];
    if (!view) throw new Error("Expected a retained monitor.");
    await operations.inspect(view.id);
    const schedule = (key: string) =>
      scheduler.create({
        key,
        target: {
          kind: "supervision",
          reference: monitor.id,
          input: { expectedRevision: monitor.revision },
        },
        event: {
          source: { kind: "conductor-operation", reference: view.id },
          where: [{ op: "equals", path: ["phase"], value: "running" }],
        },
      });
    const send = schedule("send");
    const steer = schedule("steer");
    const independent = schedule("independent");
    const origin = (scheduleId: string) => ({
      scope: "automation:turn-lineage",
      scheduleId,
      occurrenceId: randomUUID(),
      revision: 1,
      lineage: [scheduleId],
    });
    const base = {
      scope,
      routeId,
      conversationId: observed.conversationId,
      turnId: observed.turnId,
      digest: "intent",
      kind: "steer" as const,
      status: "completed" as const,
      automationOrigin: origin(independent.id),
    };
    for (const row of [
      {
        ...base,
        kind: "send" as const,
        status: "accepted" as const,
        automationOrigin: origin(send.id),
      },
      { ...base, automationOrigin: origin(steer.id) },
      { ...base, status: "failed" as const },
      { ...base, routeId: "foreign" },
      { ...base, scope: "foreign" },
      { ...base, turnId: "another-turn" },
      { ...base, conversationId: "another-chat" },
    ])
      journal.claim({
        ...row,
        operationId: randomUUID(),
        ownerOperationId: randomUUID(),
      });
    fixture.settle(observed.conversationId, observed.turnId, "Reviewed.");
    await supervision.tick();
    await scheduler.tick();
    const running = (id: string) =>
      scheduler
        .inspect(id)
        ?.occurrences.filter(({ event }) => event?.lineage.length);
    for (const { id } of [send, steer]) {
      expect(running(id)).toMatchObject([
        { state: "skipped", receipt: { reason: "event_feedback_loop" } },
      ]);
    }
    expect(running(independent.id)).toMatchObject([{ state: "admitted" }]);
  } finally {
    scheduler.close();
    operations.close();
    journal.close();
  }
});

it("skips feedback from either coalesced wake across restart and clears ancestry on an independent change", async () => {
  const fixture = owner();
  let supervision = service(fixture);
  const openOperations = () =>
    new OperationManagement({
      directory,
      scope: "activity:monitor-lineage",
      sources: [supervisionOperations(supervision)],
    });
  let operations = openOperations();
  let now = 100;
  const openScheduler = () =>
    new AutomationService({
      directory,
      scope: "automation:monitor-lineage",
      now: () => now,
      pollMs: 1,
      targets: {
        supervision: scheduledSupervision(supervision, "fixture:monitor"),
      },
      sources: { "conductor-operation": operationEventSource(operations) },
    });
  let scheduler = openScheduler();
  try {
    const { monitor } = await supervision.create({
      key: "monitor-lineage",
      mandate: { ...mandate, watches: [], evaluateOnCreate: false },
    });
    const view = operations.list({ kind: "supervision" }).operations[0];
    if (!view) throw new Error("Expected the monitor operation.");
    const operationId = view.id;
    await operations.inspect(operationId);
    const target = {
      kind: "supervision",
      reference: monitor.id,
      input: { expectedRevision: monitor.revision },
    };
    const first = scheduler.create({
      key: "first-wake",
      timing: { at: 10 },
      target,
    });
    const second = scheduler.create({
      key: "second-wake",
      timing: { at: 20 },
      target,
    });
    await scheduler.tick();
    for (const { id } of [first, second])
      expect(scheduler.inspect(id)?.occurrences).toMatchObject([
        { state: "admitted" },
      ]);

    scheduler.close();
    operations.close();
    supervision = restart(supervision, fixture);
    operations = openOperations();
    scheduler = openScheduler();
    await supervision.tick();
    const [call] = vi.mocked(fixture.conversations.send).mock.calls;
    const prompt = call?.[0].text;
    expect(prompt).toBeDefined();
    expect(prompt).not.toContain(first.id);
    expect(prompt).not.toContain(second.id);
    const origin = call?.[2];
    expect(new Set(origin?.lineage)).toEqual(new Set([first.id, second.id]));

    const event = {
      source: { kind: "conductor-operation", reference: operationId },
      where: [{ op: "equals" as const, path: ["phase"], value: "running" }],
    };
    for (const schedule of [first, second])
      scheduler.revise({
        id: schedule.id,
        expectedRevision: schedule.revision,
        timing: null,
        event,
      });
    const independent = scheduler.create({
      key: "independent-wake",
      target,
      event,
    });
    now++;
    await scheduler.tick();
    for (const { id } of [first, second]) {
      const feedback = scheduler
        .inspect(id)
        ?.occurrences.filter(({ event }) => event?.lineage.length);
      expect(feedback).toEqual([
        expect.objectContaining({
          state: "skipped",
          receipt: { reason: "event_feedback_loop" },
          event: expect.objectContaining({ lineage: origin?.lineage }),
        }),
      ]);
    }
    expect(
      scheduler
        .inspect(independent.id)
        ?.occurrences.filter(({ state }) => state === "admitted"),
    ).toEqual([expect.objectContaining({ state: "admitted" })]);
    await supervision.applyOperatorControl({
      name: "pause",
      monitorId: monitor.id,
      key: "independent-pause",
    });
    expect(
      (await operations.inspect(operationId)).eventLineage,
    ).toBeUndefined();
  } finally {
    scheduler.close();
    operations.close();
  }
});

it("admits an idempotent scheduled monitor wake and rejects stale revisions", async () => {
  const fixture = owner();
  const supervision = service(fixture);
  const { monitor } = await supervision.create({
    key: "scheduled-monitor",
    mandate: { ...mandate, watches: [], evaluateOnCreate: false },
  });
  const scheduler = new AutomationService({
    directory,
    scope: "automation:supervision",
    now: () => 100,
    targets: {
      supervision: scheduledSupervision(supervision, "fixture:monitor"),
    },
  });
  const operations = new OperationManagement({
    directory,
    scope: "activity:supervision",
    sources: [
      supervisionOperations(supervision),
      ...automationOperations(scheduler),
    ],
  });
  try {
    const target = {
      kind: "supervision",
      reference: monitor.id,
      input: { expectedRevision: monitor.revision },
    };
    const { id } = scheduler.create({ key: "wake", timing: { at: 0 }, target });
    await scheduler.tick();
    const occurrence = scheduler.inspect(id)?.occurrences[0];
    expect(occurrence).toMatchObject({
      state: "admitted",
      receipt: { monitorId: monitor.id, revision: monitor.revision },
    });
    expect(occurrence?.receipt).toMatchObject({
      operationId: `automation:${occurrence?.id}`,
    });
    await supervision.tick();
    expect(fixture.conversations.send).toHaveBeenCalledTimes(1);

    const stale = scheduler.create({
      key: "stale-wake",
      timing: { at: 0 },
      target: {
        ...target,
        input: { expectedRevision: monitor.revision + 1 },
      },
    });
    const missing = scheduler.create({
      key: "absent-monitor",
      timing: { at: 0 },
      target: { ...target, reference: "fcd94edd-5319-4c2d-a9cb-1f29218f8dcb" },
    });
    await scheduler.tick();
    expect(scheduler.inspect(stale.id)?.occurrences).toMatchObject([
      { state: "failed", detail: "revision_conflict" },
    ]);
    expect(scheduler.inspect(missing.id)?.occurrences).toMatchObject([
      { state: "failed", detail: "not_found" },
    ]);
    expect(await scheduler.tick()).toBe(0);
    expect(
      supervision
        .activity(monitor.id)
        .items.filter(({ kind }) => kind === "scheduled_wakeup"),
    ).toHaveLength(1);
    const monitorView = operations.list({ kind: "supervision" }).operations[0];
    const scheduleView = operations
      .list({ kind: "schedule" })
      .operations.find((view) => view.externalId === id);
    if (!monitorView || !scheduleView)
      throw new Error("Expected the monitor and schedule.");
    supervision.revise(monitor.id, {
      expectedRevision: monitor.revision,
      expectedGeneration: monitor.generation,
      direction: "Check the updated outcome.",
    });
    const staleControl = await operations.cancel({
      id: monitorView.id,
      key: "stale-control",
      expectedRevision: monitorView.revision,
    });
    expect(staleControl).toMatchObject({
      receipt: { state: "rejected", code: "revision_conflict" },
      operation: { ownerRevision: monitor.revision + 1, settled: false },
    });
    expect(
      await operations.cancel({
        id: monitorView.id,
        key: "cancel-monitor",
        expectedRevision: staleControl.operation.revision,
      }),
    ).toMatchObject({
      receipt: { state: "acknowledged" },
      operation: { phase: "cancelled" },
    });
    expect(
      await operations.cancel({
        id: scheduleView.id,
        key: "cancel-schedule",
        expectedRevision: scheduleView.revision,
      }),
    ).toMatchObject({
      receipt: { state: "acknowledged" },
      operation: { phase: "cancelled" },
    });
  } finally {
    operations.close();
    scheduler.close();
  }
});

// Allow three separate MCP processes to start on a busy Windows host.
it("binds evaluation MCP actions to an exact trusted turn and revokes them with the monitor", async () => {
  const fixture = owner();
  const { scope } = await openWorkspaceScope(directory);
  const monitors = service(fixture, `supervision:${hash(scope)}`);
  const { monitor } = await monitors.create({
    key: "evaluation-mcp",
    mandate: { ...mandate, watches: [] },
  });
  await monitors.tick();
  const evaluation = monitors.inspect(monitor.id).evaluation;
  if (!evaluation?.conversationId || !evaluation.turnId)
    throw new Error("Expected an active fixture evaluation.");
  const stamp = JSON.parse(evaluation.prompt.split("\n", 2)[1] ?? "{}");
  const descriptor = join(directory, "connection.json");
  await writeFile(
    descriptor,
    JSON.stringify({
      protocol: "orchestration-mcp/host-1",
      socket: join(directory, "orchestration.sock"),
      token: "offline-fixture",
    }),
    { mode: 0o600 },
  );
  if (process.platform === "win32") {
    await writeFile(
      join(directory, "orchestration.sock"),
      JSON.stringify({
        schema: "aixand.local/2",
        port: 1024,
        token: "0".repeat(64),
      }),
    );
  }
  const sessions: Client[] = [];
  const connect = async (group: string, context?: object) => {
    const client = new Client({
      name: "supervision-mcp-fixture",
      version: "1.0.0",
    });
    sessions.push(client);
    await client.connect(
      new StdioClientTransport({
        command: process.execPath,
        args: [
          fileURLToPath(
            new URL("../packages/mcps/dist/orchestration.js", import.meta.url),
          ),
        ],
        env: {
          CONDUCTOR_MCP_GROUPS: group,
          CONDUCTOR_STATE_DIR: directory,
          CONDUCTOR_WORKSPACE: directory,
          CONDUCTOR_MANAGER_DESCRIPTOR: descriptor,
          ...(context && {
            CONDUCTOR_MCP_EVALUATION_CONTEXT: JSON.stringify(context),
          }),
        },
      }),
    );
    return client;
  };
  const context = {
    monitorId: monitor.id,
    conversationId: evaluation.conversationId,
    turnId: evaluation.turnId,
    authority: stamp.authority,
  };
  const checkpoint = {
    name: "checkpoint_supervision_evaluation",
    arguments: {
      state: "needs_input",
      progress: "Retain this progress.",
      memory: "",
    },
  };
  try {
    const operator = await connect("supervision");
    const detail = await operator.callTool({
      name: "inspect_supervision_monitor",
      arguments: { monitorId: monitor.id },
    });
    expect(detail.structuredContent).toMatchObject({
      evaluation: { id: evaluation.id, turnId: evaluation.turnId },
    });
    expect(JSON.stringify(detail)).not.toContain(stamp.authority);
    await expect(operator.callTool(checkpoint)).rejects.toMatchObject({
      code: -32602,
    });

    const forged = await connect("evaluation", {
      ...context,
      turnId: "other-turn",
    });
    expect(await forged.callTool(checkpoint)).toMatchObject({
      isError: true,
      structuredContent: { code: "evaluation_revoked" },
    });
    expect(monitors.inspect(monitor.id).evaluation?.checkpoint).toBeNull();

    const evaluator = await connect("evaluation", context);
    expect(
      (await evaluator.listTools()).tools.map(({ name }) => name),
    ).not.toContain("revise_supervision_monitor");
    expect(await evaluator.callTool(checkpoint)).toMatchObject({
      structuredContent: {
        state: "needs_input",
        progress: "Retain this progress.",
      },
    });
    expect(
      await operator.callTool({
        name: "pause_supervision_monitor",
        arguments: {
          key: "pause-mcp",
          monitorId: monitor.id,
          expectedRevision: monitor.revision,
          expectedGeneration: monitor.generation,
        },
      }),
    ).toMatchObject({
      structuredContent: { replayed: false },
    });
    expect(await evaluator.callTool(checkpoint)).toMatchObject({
      isError: true,
      structuredContent: { code: "evaluation_revoked" },
    });
  } finally {
    for (const client of sessions.reverse()) await client.close();
  }
}, 60_000);

function actorOf(
  service: SupervisionService,
  monitorId: string,
): EvaluationActor {
  const evaluation = service.inspect(monitorId).evaluation;
  if (!evaluation?.conversationId || !evaluation.turnId)
    throw new Error("Expected an accepted supervisor turn");
  return {
    monitorId,
    evaluationId: evaluation.id,
    conversationId: evaluation.conversationId,
    turnId: evaluation.turnId,
  };
}

function observation(service: SupervisionService, monitorId: string) {
  const event = service
    .activity(monitorId)
    .items.find((entry) => entry.kind === "observed");
  const id = event?.data.evidenceId;
  if (typeof id !== "string") throw new Error("Expected observed evidence");
  return id;
}

it("requires the named Runner result before accepting a completion checkpoint", async () => {
  const fixture = owner();
  const verification = { key: "verification", jobId: "verified-job" };
  const unrelated = { key: "other-test", jobId: "unrelated-job" };
  let verified = false;
  const jobId = (key: string) =>
    key === verification.key ? verification.jobId : unrelated.jobId;
  const supervisor = service(fixture, undefined, {
    workflows: {
      status: async (key) => ({ reference: { jobId: jobId(key) } }),
      result: async (key) => ({
        id: jobId(key),
        state: key !== verification.key || verified ? "completed" : "running",
      }),
    },
  });
  await expect(
    supervisor.create({
      key: "missing-verification-watch",
      mandate: { ...mandate, workflowVerification: verification },
    }),
  ).rejects.toMatchObject({ code: "scope" });
  const { monitor } = await supervisor.create({
    key: "verify-report",
    mandate: {
      ...mandate,
      watches: [
        observed,
        { kind: "workflow_job", ...verification },
        { kind: "workflow_job", ...unrelated },
      ],
      workflowVerification: verification,
    },
  });
  fixture.settle(
    observed.conversationId,
    observed.turnId,
    "The worker says it passed.",
  );
  await supervisor.tick();
  const actor = actorOf(supervisor, monitor.id);
  const watch = supervisor
    .inspect(monitor.id)
    .watches.find(
      ({ target }) =>
        target.kind === "workflow_job" && target.jobId === verification.jobId,
    );
  if (!watch) throw new Error("Missing the mandate's verification watch.");
  expect(() => supervisor.unwatch(actor, [watch.id])).toThrow(
    expect.objectContaining({ code: "scope" }),
  );
  const retainedEvidence = () =>
    supervisor
      .activity(monitor.id)
      .items.flatMap(({ kind, data }) =>
        kind === "observed" && typeof data.evidenceId === "string"
          ? [data.evidenceId]
          : [],
      );
  const firstEvidence = retainedEvidence();
  expect(firstEvidence).toHaveLength(2);
  expect(() =>
    supervisor.checkpoint(actor, {
      state: "completed",
      progress: "The worker and a different workflow reported success.",
      memory: "",
      evidence: firstEvidence,
    }),
  ).toThrow(expect.objectContaining({ code: "evidence_required" }));
  supervisor.checkpoint(actor, {
    state: "waiting",
    progress: "Awaiting the required independent verification.",
    memory: "",
    evidence: firstEvidence,
  });
  fixture.settle(actor.conversationId, actor.turnId, "Waiting.");
  await supervisor.tick();
  verified = true;
  await supervisor.tick();
  const evaluated = actorOf(supervisor, monitor.id);
  const evidence = retainedEvidence().filter(
    (id) => !firstEvidence.includes(id),
  );
  expect(evidence).toHaveLength(1);
  supervisor.checkpoint(evaluated, {
    state: "completed",
    progress: "Runner confirmed the required workflow.",
    memory: "",
    evidence,
  });
  fixture.settle(evaluated.conversationId, evaluated.turnId, "Verified.");
  await supervisor.tick();
  expect(supervisor.inspect(monitor.id).monitor.state).toBe("completed");
});

it.skipIf(!workPython || !sentinelPython)(
  "requires an independent Work acceptance and rechecks it before completing supervision",
  async () => {
    if (!workPython || !sentinelPython)
      throw new Error("Configure the Work and Sentinel interpreters.");
    const fixture = owner();
    const sentinel = await startSentinel(directory);
    const database = join(directory, "work-verification.sqlite3");
    const fixturePath = fileURLToPath(
      new URL("./fixtures/work-manager.py", import.meta.url),
    );
    const invoke = (...args: string[]) =>
      execFileSync(workPython, ["-B", fixturePath, database, ...args], {
        encoding: "utf8",
      }).trim();
    let workOwner: ReturnType<typeof localWorkReassignment> | undefined;
    try {
      const seeded = JSON.parse(invoke("seed-work-verification"));
      const manager = localWorkManager({
        python: workPython,
        database,
        workspaceId: seeded.workspace,
        actorId: seeded.actor,
      });
      workOwner = localWorkReassignment(manager, directory);
      const verification = {
        owner: manager.route,
        workspaceId: seeded.workspace,
        workItemId: seeded.workItemId,
        definitionRevision: seeded.definitionRevision,
        reviewerId: seeded.reviewerId,
      };
      execFileSync(sentinelPython, [
        "-c",
        `import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
named = {"field": "context.work_verification.reviewerId", "op": "eq", "value": sys.argv[2]}
doc = {"schema_version": 1, "id": "named-work-reviewer", "operation": "supervision.create",
       "scope": {"type": "project", "id": "fixture-project"}, "rules": [
    {"id": "allow-named-reviewer", "effect": "ALLOW", "reason": "The Work reviewer is permitted.", "when": named},
    {"id": "deny-other-reviewer", "effect": "DENY", "reason": "Use the named Work reviewer.", "when": {"not": named}},
 ]}
draft = s.save_draft(doc)
s.publish(doc["id"], expected_generation=draft["draft_generation"])`,
        join(directory, "sentinel.sqlite3"),
        seeded.reviewerId,
      ]);
      const policy = new SentinelPolicy({
        url: sentinel.url,
        token: sentinel.client,
        project: "fixture-project",
        actor: "fixture-actor",
      });
      const start = () => {
        const runtime = new SupervisionService({
          directory,
          scope: "supervision:work-verification",
          conversations: fixture.conversations,
          observationOwners: { workVerification: manager.verification },
          workReassignment: workOwner?.owner,
          policy,
        });
        open.push(runtime);
        return runtime;
      };
      let supervisor = start();
      const { owner: _owner, ...verificationSelection } = verification;
      await expect(
        supervisor.captureWorkVerification(verificationSelection),
      ).resolves.toEqual({
        verification,
        watch: { kind: "work_verification", ...verification },
      });
      const configuredMandate = (required = verification) => ({
        ...mandate,
        workVerification: required,
        watches: [
          observed,
          { kind: "work_verification" as const, ...required },
        ],
      });
      await expect(
        supervisor.create({
          key: "missing-work-watch",
          mandate: { ...configuredMandate(), watches: [observed] },
        }),
      ).rejects.toMatchObject({ code: "scope" });
      await expect(
        supervisor.create({
          key: "unapproved-work-reviewer",
          mandate: configuredMandate({
            ...verification,
            reviewerId: seeded.actor,
          }),
        }),
      ).rejects.toMatchObject({ code: "policy_denied" });
      const { monitor } = await supervisor.create({
        key: "independent-work-verification",
        mandate: configuredMandate(),
      });
      const currentEvidence = () =>
        supervisor
          .activity(monitor.id)
          .items.flatMap(({ kind, data }) =>
            kind === "observed" && typeof data.evidenceId === "string"
              ? [data.evidenceId]
              : [],
          );
      const ownerContext = [seeded.workspace, seeded.workItemId];
      invoke("accept-independent", ...ownerContext, seeded.actor);
      if (!manager.verification) throw new Error("Missing work verification");
      expect(
        await manager.verification({
          ...verification,
          reviewerId: seeded.actor,
        }),
      ).toBeNull();
      fixture.settle(
        observed.conversationId,
        observed.turnId,
        "The worker claims the Work item passed.",
      );
      await supervisor.tick();
      const first = actorOf(supervisor, monitor.id);
      const workWatch = supervisor
        .inspect(monitor.id)
        .watches.find(({ target }) => target.kind === "work_verification");
      if (!workWatch)
        throw new Error("Expected a retained Work verification watch");
      expect(() => supervisor.unwatch(first, [workWatch.id])).toThrow(
        expect.objectContaining({ code: "scope" }),
      );
      const workerEvidence = currentEvidence();
      expect(workerEvidence).toHaveLength(1);
      expect(() =>
        supervisor.checkpoint(first, {
          state: "completed",
          progress: "The worker accepted its own result.",
          memory: "",
          evidence: workerEvidence,
        }),
      ).toThrow(expect.objectContaining({ code: "evidence_required" }));
      supervisor.checkpoint(first, {
        state: "waiting",
        progress: "Waiting for independent review.",
        memory: "",
        evidence: workerEvidence,
      });
      fixture.settle(first.conversationId, first.turnId, "Waiting.");
      await supervisor.tick();

      const firstApproval = JSON.parse(
        invoke("accept-independent", ...ownerContext, seeded.reviewerId),
      );
      await supervisor.tick();
      const second = actorOf(supervisor, monitor.id);
      const independent = currentEvidence().filter(
        (id) => !workerEvidence.includes(id),
      );
      expect(independent).toHaveLength(1);
      if (!independent[0]) throw new Error("Missing independent evidence.");
      expect(
        supervisor.evidence(monitor.id, independent[0]).data,
      ).toMatchObject({ ...firstApproval, workResultId: seeded.workResultId });
      supervisor.checkpoint(second, {
        state: "completed",
        progress: "The Work Manager outcome was independently accepted.",
        memory: "",
        evidence: independent,
      });
      invoke("withdraw-exception", ...ownerContext);
      fixture.settle(
        second.conversationId,
        second.turnId,
        "Checkpoint staged.",
      );
      supervisor.close();
      open.splice(open.indexOf(supervisor), 1);
      supervisor = start();
      await supervisor.tick();
      expect(supervisor.inspect(monitor.id).monitor).toMatchObject({
        state: "needs_input",
        error:
          "The independently accepted Work outcome is no longer current or available.",
      });

      const finalApproval = JSON.parse(
        invoke("accept-independent", ...ownerContext, seeded.reviewerId),
      );
      expect(finalApproval.acceptanceId).not.toBe(firstApproval.acceptanceId);
      await supervisor.applyOperatorControl({
        name: "resume",
        key: "resume-verification",
        monitorId: monitor.id,
      });
      await supervisor.tick();
      const last = actorOf(supervisor, monitor.id);
      const replacement = currentEvidence().find(
        (id) => ![...workerEvidence, ...independent].includes(id),
      );
      if (!replacement)
        throw new Error("Expected the replacement acceptance evidence");
      expect(supervisor.evidence(monitor.id, replacement).data).toMatchObject(
        finalApproval,
      );
      expect(() =>
        supervisor.checkpoint(last, {
          state: "completed",
          progress: "An earlier acceptance was recorded.",
          memory: "",
          evidence: independent,
        }),
      ).toThrow(expect.objectContaining({ code: "evidence_required" }));
      supervisor.checkpoint(last, {
        state: "completed",
        progress: "The current Work outcome is independently verified.",
        memory: "",
        evidence: [replacement],
      });
      fixture.settle(last.conversationId, last.turnId, "Reviewed.");
      await supervisor.tick();
      expect(supervisor.inspect(monitor.id).monitor.state).toBe("completed");
    } finally {
      workOwner?.close();
      await sentinel.close();
    }
  },
  process.platform === "win32" ? 180_000 : 95_000,
);

it("rechecks the exact evaluator before disclosing evidence after Sentinel admission", async () => {
  const fixture = owner();
  const operator = service(fixture);
  const { monitor } = await operator.create({
    key: "read-revocation",
    mandate,
  });
  fixture.settle(
    observed.conversationId,
    observed.turnId,
    "Confidential evidence",
  );
  await operator.tick();
  const actor = actorOf(operator, monitor.id);
  const evidenceId = observation(operator, monitor.id);
  const authorize = vi.fn(async () => {
    operator.pause(monitor.id);
    return "policy-allows-evidence";
  });
  const evaluator = new SupervisionService({
    directory,
    scope: "suite:project",
    conversations: fixture.conversations,
    accessPolicy: { authorize },
  });
  open.push(evaluator);
  const read = vi.spyOn(evaluator, "evidence");
  await expect(
    evaluator.readEvidence(monitor.id, evidenceId, 0, actor),
  ).rejects.toMatchObject({
    code: "evaluation_revoked",
  });
  expect(authorize).toHaveBeenCalledWith(
    expect.objectContaining({
      operation: "supervision.evaluation_read_evidence",
      context: expect.objectContaining({
        evidence_id: evidenceId,
        requesting_evaluation_id: actor.evaluationId,
        offset: 0,
      }),
    }),
  );
  expect(read).not.toHaveBeenCalled();
});

it("pages older activity within one monitor while new activity is appended", async () => {
  const fixture = owner();
  const supervisor = service(fixture);
  const outside = service(fixture, "suite:another");
  const { monitor } = await supervisor.create({ key: "paged", mandate });
  const { monitor: other } = await outside.create({ key: "other", mandate });
  for (let index = 0; index < 27; index++) {
    supervisor.pause(monitor.id);
    outside.pause(other.id);
    supervisor.resume(monitor.id);
    outside.resume(other.id);
  }
  const all = supervisor.activity(monitor.id, { limit: 100 }).items;
  const detail = supervisor.details(monitor.id);
  expect(detail.activity).toEqual(all.slice(-50));
  const before = detail.nextActivityBefore;
  if (before === null) throw new Error("Expected older activity");
  supervisor.pause(monitor.id);
  const older = supervisor.recentActivity(monitor.id, { before, limit: 3 });
  expect(older.items).toEqual(all.slice(2, 5));
  if (older.nextBefore === null) throw new Error("Expected another page");
  const earliest = supervisor.recentActivity(monitor.id, {
    before: older.nextBefore,
    limit: 3,
  });
  expect(earliest.nextBefore).toBeNull();
  expect([...earliest.items, ...older.items, ...detail.activity]).toEqual(all);
  expect(() => outside.recentActivity(monitor.id, { before })).toThrow(
    expect.objectContaining({ code: "not_found" }),
  );
});

it("retains tool-completion authority only while steering is in the current mandate", async () => {
  const fixture = owner();
  const supervisor = service(fixture);
  const result = await supervisor.create({
    key: "tool-guidance",
    mandate: {
      ...mandate,
      evaluateOnCreate: true,
      watches: [],
      allowSteering: true,
    },
  });
  const denied = await supervisor.create({
    key: "tool-guidance-no-steering",
    mandate: {
      ...mandate,
      supervisor: { conversationId: "new-supervisor" },
      evaluateOnCreate: true,
      watches: [],
    },
  });
  await supervisor.tick();
  const request = {
    kind: "queue",
    key: "tool-completion",
    conversationId: "target",
    turnId: "original-turn",
    mode: "next_tool_completion",
    text: "Review the captured tool results.",
  } as const;
  await expect(
    supervisor.queueFollowUp(actorOf(supervisor, denied.monitor.id), request),
  ).rejects.toMatchObject({ code: "scope" });
  vi.mocked(fixture.conversations.control).mockImplementationOnce(
    async ({ operationId, conversationId }) => ({
      ...receipt(operationId, conversationId, null),
      kind: "queue",
      queueId: "tool-queue",
    }),
  );
  const action = await supervisor.queueFollowUp(
    actorOf(supervisor, result.monitor.id),
    request,
  );
  await expect(
    supervisor.authorizeQueuedFollowup(action.id),
  ).resolves.toMatchObject({
    request: {
      mode: "next_tool_completion",
      turnId: "original-turn",
      conversationId: "target",
    },
  });
  supervisor.pause(result.monitor.id);
  await expect(
    supervisor.authorizeQueuedFollowup(action.id),
  ).rejects.toMatchObject({ code: "authority_revoked" });
});

it("computes a watch scope resource offline without disclosing owner IDs", () => {
  const cli = fileURLToPath(
    new URL(
      "../packages/orchestration/supervision/dist/cli.js",
      import.meta.url,
    ),
  );
  const selection = (target: object) =>
    JSON.parse(
      execFileSync(process.execPath, [cli, "watch-target"], {
        input: JSON.stringify(target),
        encoding: "utf8",
        stdio: ["pipe", "pipe", "pipe"],
      }),
    );
  const sample = {
    kind: "conversation_turn",
    conversationId: "sample-conversation",
    turnId: "sample-turn",
  };
  const watch = {
    kind: sample.kind,
    conversationId: hash(sample.conversationId),
    turnId: hash(sample.turnId),
  };
  expect(selection(sample)).toEqual({ resource_id: hash(watch), watch });
  const mailbox = { kind: "carrier_inbox", mailbox: "sample-private" };
  expect(selection(mailbox)).toEqual(
    selection({ ...mailbox, includeExisting: false }),
  );
  expect(() => selection({ ...mailbox, replayLimit: 1 })).toThrow();
}, 30_000);

it.skipIf(!sentinelPython)(
  "restricts watch scope before any target read and authorizes the exact delivered turn",
  async () => {
    const fixture = owner();
    const scope = "suite:project";
    const queue = {
      kind: "conversation_queue" as const,
      conversationId: "target",
      queueId: "queue",
      targetTurnId: "original",
      mode: "after_turn" as const,
    };
    const sentinel = await startSentinel(directory, undefined, {
      watchScope: {
        scope,
        targets: [
          hash({
            ...queue,
            conversationId: hash("target"),
            queueId: hash("queue"),
            targetTurnId: hash("original"),
          }),
          hash({
            kind: "conversation_turn",
            conversationId: hash("target"),
            turnId: hash("delivered"),
          }),
        ],
      },
    });
    let turnId = "unapproved";
    fixture.conversations.delivery = vi.fn(async () => ({
      schema: "conversation-manager/queued-delivery-1",
      item: {
        queue_id: "queue",
        target_turn_id: "original",
        mode: "after_turn",
        status: "delivered",
        turn_id: turnId,
      },
      outcome: "accepted",
      receipt: null,
    }));
    const runtime = new SupervisionService({
      directory,
      scope,
      conversations: fixture.conversations,
      accessPolicy: new SentinelPolicy({
        url: sentinel.url,
        token: sentinel.client,
        project: "fixture-project",
        actor: "fixture-actor",
      }),
    });
    open.push(runtime);
    try {
      const targets = [
        observed,
        { ...queue, targetTurnId: "other" },
        { ...queue, queueId: "other" },
        { ...queue, mode: "next_tool_completion" },
        {
          kind: "workflow_job",
          key: "submission",
          jobId: "job",
          afterSequence: 2,
        },
        {
          kind: "delegated_report",
          assignmentId: "assignment",
          attemptId: "attempt",
          ownerRoute: "route",
          ownerConversationId: "parent",
        },
        { kind: "conversation_receipt", operationId: "receipt" },
        {
          kind: "work_verification",
          owner: "work",
          workspaceId: randomUUID(),
          workItemId: randomUUID(),
          reviewerId: randomUUID(),
          definitionRevision: 1,
        },
        {
          kind: "conversation_history",
          conversationId: "target",
          includeExisting: true,
          replayLimit: 5,
        },
        { kind: "carrier_inbox", mailbox: "private" },
        {
          kind: "timer",
          intervalSeconds: 30,
          missed: { mode: "replay", limit: 2 },
        },
      ] as const;
      for (const [i, watch] of targets.entries()) {
        await expect(
          runtime.create({
            key: `reject-${i}`,
            mandate: {
              ...mandate,
              watches: [watch],
              ...(watch.kind === "work_verification" && {
                workVerification: {
                  owner: watch.owner,
                  workspaceId: watch.workspaceId,
                  workItemId: watch.workItemId,
                  reviewerId: watch.reviewerId,
                  definitionRevision: watch.definitionRevision,
                },
              }),
            },
          }),
        ).rejects.toMatchObject({ code: "policy_denied" });
      }
      expect(fixture.conversations.inspect).not.toHaveBeenCalled();
      expect(fixture.conversations.inspectOperation).not.toHaveBeenCalled();
      const { monitor } = await runtime.create({
        key: "queue-watch",
        mandate: { ...mandate, watches: [queue] },
      });
      await runtime.tick();
      expect(fixture.conversations.result).not.toHaveBeenCalled();
      expect(runtime.inspect(monitor.id).watches[0]).toMatchObject({
        error: "policy_denied",
        active: true,
      });
      turnId = "delivered";
      fixture.settle("target", turnId, "Scoped delivery.");
      await runtime.tick();
      expect(fixture.conversations.result).toHaveBeenCalledWith(
        "target",
        "delivered",
      );
      expect(runtime.inspect(monitor.id).watches[0]).toMatchObject({
        error: null,
        active: false,
      });
      expect(
        runtime.evidence(monitor.id, observation(runtime, monitor.id)).data,
      ).toMatchObject({ result: { turn_id: "delivered" } });
    } finally {
      await sentinel.close();
    }
  },
  45_000,
);

it("rechecks watch scope after restart, on implicit follow-ups and when a live actor adds a turn", async () => {
  const fixture = owner();
  let allow = true;
  const authorize = vi.fn(async (op: GovernedOperation) => {
    if (op.operation !== "supervision.watch")
      throw new Error("Unexpected operation");
    if (!allow)
      throw new SentinelPolicyError("policy_denied", "Revoked target.");
    return "accepted";
  });
  const start = () => {
    const runtime = new SupervisionService({
      directory,
      scope: "suite:project",
      conversations: fixture.conversations,
      accessPolicy: { authorize },
    });
    open.push(runtime);
    return runtime;
  };
  let runtime = start();
  const { monitor } = await runtime.create({
    key: "watch-scope",
    mandate: { ...mandate, evaluateOnCreate: true, watches: [] },
  });
  await runtime.tick();
  const actor = actorOf(runtime, monitor.id);
  const sent = await runtime.followUp(actor, {
    key: "follow",
    conversationId: "target",
    text: "Keep this private.",
  });
  const id =
    sent.receipt && "turnId" in sent.receipt ? sent.receipt.turnId : null;
  if (!id) throw new Error("Expected an accepted follow-up");
  fixture.settle("target", id, "Private result");
  open.pop()?.close();
  allow = false;
  runtime = start();
  await expect(runtime.watch(actor, [observed])).rejects.toMatchObject({
    code: "policy_denied",
  });
  await expect(
    runtime.providerCheckpoint(actor, {
      state: "waiting",
      progress: "Waiting.",
      memory: "",
      evidence: [],
      watches: [observed],
    }),
  ).rejects.toMatchObject({ code: "policy_denied" });
  expect(runtime.inspect(monitor.id).evaluation?.checkpoint).toBeNull();
  await runtime.tick();
  expect(fixture.conversations.result).not.toHaveBeenCalledWith("target", id);
  expect(runtime.inspect(monitor.id).watches).toEqual(
    expect.arrayContaining([
      expect.objectContaining({ error: "policy_denied", active: true }),
    ]),
  );
  allow = true;
  await runtime.tick();
  expect(fixture.conversations.result).toHaveBeenCalledWith("target", id);
  expect(JSON.stringify(authorize.mock.calls)).not.toContain(
    "Keep this private.",
  );
});

it("does not consume a timer when watch scope is withdrawn", async () => {
  const fixture = owner();
  let allowed = true;
  const runtime = new SupervisionService({
    directory,
    scope: "suite:project",
    conversations: fixture.conversations,
    now: () => 100,
    accessPolicy: {
      authorize: async () => {
        if (!allowed)
          throw new SentinelPolicyError("policy_denied", "Timer denied.");
        return "allowed";
      },
    },
  });
  open.push(runtime);
  const { monitor } = await runtime.create({
    key: "clock",
    mandate: { ...mandate, watches: [{ kind: "timer", at: 90 }] },
  });
  allowed = false;
  await runtime.tick();
  expect(runtime.inspect(monitor.id).watches[0]).toMatchObject({
    active: true,
    error: "policy_denied",
  });
  expect(fixture.conversations.send).not.toHaveBeenCalled();
  allowed = true;
  await runtime.tick();
  expect(runtime.inspect(monitor.id).watches[0]).toMatchObject({
    active: false,
    error: null,
  });
  expect(fixture.conversations.send).toHaveBeenCalledTimes(1);
});

it("recovers a queued follow-up and observes only its delivered turn", async () => {
  const fixture = owner();
  let status: "queued" | "failed" = "queued";
  fixture.conversations.delivery = vi.fn(async (_conversationId, queueId) => ({
    schema: "conversation-manager/queued-delivery-1",
    item: {
      queue_id: queueId,
      target_turn_id: "original-turn",
      mode: "after_turn",
      status,
    },
    outcome: status === "queued" ? "not_dispatched" : "accepted",
    receipt:
      status === "failed"
        ? { status: "accepted", result: { turn_id: "delivered-turn" } }
        : null,
  }));
  const control = vi.mocked(fixture.conversations.control);
  control.mockImplementationOnce(async ({ operationId, conversationId }) => {
    fixture.operations.set(operationId, {
      ...receipt(operationId, conversationId, null),
      kind: "queue",
      queueId: "accepted-queue",
    });
    throw new SupervisionError(
      "connection_lost",
      "The queue admission reply was lost.",
    );
  });
  let monitorService = service(fixture);
  const { monitor } = await monitorService.create({
    key: "queue-recovery",
    mandate: { ...mandate, evaluateOnCreate: true, watches: [] },
  });
  await monitorService.tick();
  const actor = actorOf(monitorService, monitor.id);
  await expect(
    monitorService.queueFollowUp(actor, {
      kind: "queue",
      key: "queued-follow-up",
      conversationId: "target",
      turnId: "original-turn",
      mode: "after_turn",
      text: "Please send the completed review.",
    }),
  ).rejects.toMatchObject({ code: "connection_lost" });
  monitorService = restart(monitorService, fixture);
  fixture.settle("target", "original-turn", "The original turn finished.");
  await monitorService.tick();
  expect(control).toHaveBeenCalledTimes(1);
  expect(monitorService.inspect(monitor.id).watches[0]?.target).toMatchObject({
    kind: "conversation_queue",
    queueId: "accepted-queue",
  });
  const action = monitorService.details(monitor.id).actions[0];
  if (!action)
    throw new Error("Expected the retained supervision queue action");
  await expect(
    monitorService.authorizeQueuedFollowup(action.id),
  ).resolves.toMatchObject({
    request: {
      conversationId: "target",
      turnId: "original-turn",
      text: "Please send the completed review.",
    },
    context: {
      monitor_id: monitor.id,
      evaluation_id: actor.evaluationId,
      supervisor_turn_id: actor.turnId,
    },
  });
  await expect(
    service(fixture, "suite:outside").authorizeQueuedFollowup(action.id),
  ).rejects.toMatchObject({
    code: "authority_revoked",
  });
  monitorService.checkpoint(actor, {
    state: "waiting",
    progress: "Queued.",
    memory: "Waiting for the exact follow-up.",
  });
  fixture.settle("supervisor", actor.turnId, "Waiting.");
  await monitorService.tick();
  expect(monitorService.inspect(monitor.id).monitor.state).toBe("waiting");
  await expect(
    monitorService.authorizeQueuedFollowup(action.id),
  ).resolves.toMatchObject({
    context: { followup_kind: "supervision", generation: 1 },
  });
  status = "failed";
  await monitorService.tick();
  expect(monitorService.inspect(monitor.id).evaluation).toBeNull();
  const enqueue = randomUUID();
  const steering = randomUUID();
  const origin = (scheduleId: string) => ({
    scope: "suite:project",
    scheduleId,
    occurrenceId: randomUUID(),
    revision: 1,
    lineage: [scheduleId],
  });
  fixture.conversations.queueDeliveryOrigin = () => origin(enqueue);
  fixture.conversations.turnAutomationOrigin = async (chat, turn) =>
    chat === "target" && turn === "delivered-turn"
      ? origin(steering)
      : undefined;
  fixture.settle("target", "delivered-turn", "The follow-up result.");
  await monitorService.tick();
  expect(
    monitorService.evidence(monitor.id, observation(monitorService, monitor.id))
      .data,
  ).toMatchObject({
    result: { turn_id: "delivered-turn", final_text: "The follow-up result." },
  });
  expect(monitorService.inspect(monitor.id).monitor.evaluations).toBe(2);
  expect(
    vi.mocked(fixture.conversations.send).mock.calls.at(-1)?.[2]?.lineage,
  ).toEqual([steering, enqueue]);
  monitorService.pause(monitor.id);
  monitorService.resume(monitor.id);
  await expect(
    monitorService.authorizeQueuedFollowup(action.id),
  ).rejects.toMatchObject({
    code: "authority_revoked",
  });
});

it("retains a definite denial across competitors and restart without blocking the checkpoint", async () => {
  const fixture = owner();
  fixture.settle("target", "initial", "The original result is retained.");
  const started = Promise.withResolvers<void>();
  const allowance = Promise.withResolvers<string>();
  const allow = vi.fn(async ({ operation }: GovernedOperation) => {
    if (operation !== "supervision.follow_up") return undefined;
    started.resolve();
    return allowance.promise;
  });
  const denial = new SentinelPolicyError(
    "policy_denied",
    "The intervention limit was reached.",
    {
      schema_version: 1,
      effect: "DENY",
      reason: "intervention_limit",
      decision_id: "blocked",
    },
  );
  const deny = vi.fn(async () => {
    throw denial;
  });
  const options = {
    directory,
    scope: "suite:project",
    conversations: fixture.conversations,
  };
  const first = new SupervisionService({
    ...options,
    policy: { authorize: allow },
  });
  const peer = new SupervisionService({
    ...options,
    policy: { authorize: deny },
  });
  open.push(first, peer);
  const { monitor } = await first.create({
    key: "definite-policy-denial",
    mandate,
  });
  await first.tick();
  const actor = actorOf(first, monitor.id);
  const request = {
    key: "same-action",
    conversationId: "target",
    text: "Send a follow-up.",
  };
  const competing = first.followUp(actor, request).catch((error) => error);
  await started.promise;
  await expect(peer.followUp(actor, request)).rejects.toBe(denial);
  allowance.resolve("competing-allow");
  await expect(competing).resolves.toMatchObject({
    code: "policy_denied",
    decision: { decision_id: "blocked" },
  });
  expect(fixture.conversations.send).toHaveBeenCalledTimes(1);

  const [action] = first.details(monitor.id).actions;
  if (!action) throw new Error("Expected the denied action");
  expect(action.status).toBe("denied");
  open.pop()?.close();
  const reopened = new SupervisionService({
    ...options,
    policy: { authorize: deny },
  });
  open.push(reopened);
  await expect(reopened.followUp(actor, request)).rejects.toMatchObject({
    code: "policy_denied",
    decision: { decision_id: "blocked" },
  });
  expect(deny).toHaveBeenCalledOnce();
  await expect(
    reopened.inspectAction(monitor.id, action.id),
  ).resolves.toMatchObject({
    receipt: {
      kind: "policy_denial",
      operationId: action.id,
      status: "denied",
    },
  });
  reopened.checkpoint(actor, {
    state: "completed",
    progress: "Reviewed the policy denial.",
    memory: "Follow-up blocked.",
    evidence: [observation(reopened, monitor.id)],
  });
  fixture.settle(actor.conversationId, actor.turnId, "Checkpoint complete.");
  await reopened.tick();
  expect(reopened.inspect(monitor.id).monitor).toMatchObject({
    state: "completed",
    error: null,
    progress: "Reviewed the policy denial.",
  });
  expect(reopened.updates(0).nextReceiptCheck).toBeNull();
});

it.each(["tracked", "legacy"] as const)(
  "leaves a %s action recoverable when a later policy denial races an owner dispatch",
  async (tracking) => {
    const fixture = owner();
    const send = vi.mocked(fixture.conversations.send);
    const original = send.getMockImplementation();
    if (!original) throw new Error("Expected an owner for the test");
    const drivingOwner = Promise.withResolvers<void>();
    const releaseOwner = Promise.withResolvers<void>();
    send.mockImplementation(async (input, admit) => {
      if (input.conversationId === "target") {
        drivingOwner.resolve();
        await releaseOwner.promise;
      }
      return original(input, admit);
    });
    const options = {
      directory,
      scope: "suite:project",
      conversations: fixture.conversations,
    };
    const first = new SupervisionService(options);
    open.push(first);
    const { monitor } = await first.create({
      key: "dispatch-before-denial",
      mandate: { ...mandate, evaluateOnCreate: true, watches: [] },
    });
    await first.tick();
    const actor = actorOf(first, monitor.id);
    const request = {
      key: "same-action",
      conversationId: "target",
      text: "Send a follow-up.",
    };
    fixture.lost.add("target");
    const initial = first.followUp(actor, request).catch((error) => error);
    await drivingOwner.promise;
    if (tracking === "legacy") {
      const database = openPrivateDatabase(directory, "supervision.sqlite3");
      try {
        database.exec("DROP TABLE action_admissions");
      } finally {
        database.close();
      }
    }
    const peer = new SupervisionService({
      ...options,
      policy: {
        authorize: async () => {
          throw new SentinelPolicyError("policy_denied", "A policy changed.");
        },
      },
    });
    open.push(peer);
    await expect(peer.followUp(actor, request)).rejects.toMatchObject({
      code: "policy_denied",
    });
    const [action] = peer.details(monitor.id).actions;
    if (!action) throw new Error("Expected the dispatched action");
    expect(action.status).toBe("pending");
    releaseOwner.resolve();
    await expect(initial).resolves.toMatchObject({ code: "connection_lost" });
    await expect(
      peer.inspectAction(monitor.id, action.id),
    ).resolves.toMatchObject({
      receipt: { operationId: action.id, kind: "send", status: "accepted" },
    });
    expect(
      send.mock.calls.filter(
        ([request]) => request.conversationId === "target",
      ),
    ).toHaveLength(1);
  },
);

it("retries a supervisor action after policy service recovery and approval", async () => {
  const fixture = owner();
  const authorize = vi.fn(
    async (_: GovernedOperation): Promise<string | undefined> => undefined,
  );
  const runtime = new SupervisionService({
    directory,
    scope: "suite:project",
    conversations: fixture.conversations,
    policy: { authorize },
  });
  open.push(runtime);
  const { monitor } = await runtime.create({
    key: "supervisor-approval",
    mandate: { ...mandate, evaluateOnCreate: true, watches: [] },
  });
  await runtime.tick();
  const actor = actorOf(runtime, monitor.id);
  const request = {
    key: "same-action",
    conversationId: "target",
    text: "Send a follow-up.",
  };
  for (const code of [
    "policy_unavailable",
    "policy_approval_required",
  ] as const) {
    authorize.mockRejectedValueOnce(new SentinelPolicyError(code, code));
    await expect(runtime.followUp(actor, request)).rejects.toMatchObject({
      code,
    });
    expect(runtime.details(monitor.id).actions[0]?.status).toBe("pending");
  }
  authorize.mockResolvedValueOnce("approved");
  await expect(runtime.followUp(actor, request)).resolves.toMatchObject({
    receipt: { kind: "send", status: "accepted" },
  });
  expect(runtime.details(monitor.id).actions).toHaveLength(1);
});

it.skipIf(!sentinelPython)(
  "recovers a retained action approval and revalidates the current policy before a retry",
  async () => {
    if (!sentinelPython) throw new Error("Configure the Sentinel fixture.");
    const sentinel = await startSentinel(directory);
    const fixture = owner();
    let runtime: SupervisionService | undefined;
    try {
      const python = sentinelPython;
      const publish = (generation: number, reason: string) =>
        execFileSync(python, [
          "-c",
          `
import sys
from sentinel import Sentinel
service = Sentinel(sys.argv[1])
document = {
    "schema_version": 1,
    "id": "retained-supervisor-review",
    "operation": "supervision.follow_up",
    "scope": {"type": "project", "id": "fixture-project"},
    "rules": [{
        "id": "independent-review", "effect": "REQUIRE_APPROVAL", "independent_reviewer": True,
        "reason": sys.argv[3], "when": {"field": "resource_id", "op": "exists"},
    }],
}
saved = service.save_draft(document, expected_generation=int(sys.argv[2]))
service.publish(document["id"], expected_generation=saved["draft_generation"])
`,
          join(directory, "sentinel.sqlite3"),
          String(generation),
          reason,
        ]);
      publish(0, "Review the initial follow-up.");
      const policy = new SentinelPolicy({
        url: sentinel.url,
        project: "fixture-project",
        actor: "fixture-actor",
        token: sentinel.client,
      });
      const reopen = (authority?: SentinelPolicy) => {
        runtime?.close();
        runtime = new SupervisionService({
          directory,
          scope: "suite:project",
          conversations: fixture.conversations,
          policy: authority,
        });
        return runtime;
      };
      let supervisor = reopen(policy);
      const { monitor } = await supervisor.create({
        key: "retained-review",
        mandate: { ...mandate, watches: [], evaluateOnCreate: true },
      });
      await supervisor.tick();
      const actor = actorOf(supervisor, monitor.id);
      const request = {
        key: "reviewed-follow-up",
        conversationId: "target",
        text: "Review this result.",
      };
      const pending = await supervisor
        .followUp(actor, request)
        .catch((error: unknown) => error);
      expect(pending).toMatchObject({ code: "policy_approval_required" });
      if (
        !(pending instanceof SentinelPolicyError) ||
        !pending.decision?.approval_id
      )
        throw new Error("Expected a retained action review.");
      const approvalId = pending.decision.approval_id;
      supervisor = reopen(policy);
      await expect(supervisor.followUp(actor, request)).rejects.toMatchObject({
        code: "policy_approval_required",
        decision: { approval_id: approvalId },
      });
      const reviewed = await fetch(
        `${sentinel.url}/v1/approvals/${approvalId}/review`,
        {
          method: "POST",
          headers: {
            authorization: `Bearer ${sentinel.operator}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({ resolution: "approved" }),
        },
      );
      expect(reviewed.status).toBe(200);
      const send = vi.mocked(fixture.conversations.send);
      send.mockRejectedValueOnce(
        new SupervisionError("connection_lost", "The owner reply was lost."),
      );
      await expect(supervisor.followUp(actor, request)).rejects.toMatchObject({
        code: "connection_lost",
      });
      expect(
        send.mock.calls.filter(([input]) => input.conversationId === "target"),
      ).toHaveLength(1);

      supervisor = reopen();
      await expect(supervisor.followUp(actor, request)).rejects.toMatchObject({
        code: "authority_changed",
      });
      publish(1, "The review rule now has a different basis.");
      supervisor = reopen(policy);
      await expect(supervisor.followUp(actor, request)).rejects.toMatchObject({
        code: "policy_denied",
        decision: { reason: "approval_policy_changed" },
      });
      expect(
        send.mock.calls.filter(([input]) => input.conversationId === "target"),
      ).toHaveLength(1);
    } finally {
      runtime?.close();
      await sentinel.close();
    }
  },
  35_000,
);

it("recovers late owner evidence from a settled evaluation without dispatching", async () => {
  const fixture = owner();
  const supervisor = service(fixture);
  const { monitor } = await supervisor.create({
    key: "late-action-owner",
    mandate: { ...mandate, evaluateOnCreate: true, watches: [] },
  });
  await supervisor.tick();
  const actor = actorOf(supervisor, monitor.id);
  fixture.lost.add("target");
  await expect(
    supervisor.followUp(actor, {
      key: "late-owner-follow-up",
      conversationId: "target",
      text: "Check the retained result.",
    }),
  ).rejects.toMatchObject({ code: "connection_lost" });
  const action = supervisor.details(monitor.id).actions[0];
  if (!action) throw new Error("Expected the retained follow-up");
  vi.mocked(fixture.conversations.inspectOperation).mockRejectedValueOnce(
    new SupervisionError("host_unavailable", "The owner is offline."),
  );
  supervisor.checkpoint(actor, {
    state: "needs_input",
    progress: "Owner unavailable.",
    memory: "Awaiting admission.",
  });
  fixture.settle(actor.conversationId, actor.turnId, "Waiting.");
  await supervisor.tick();
  expect(supervisor.inspect(monitor.id).monitor.state).toBe("needs_input");
  expect(supervisor.action(monitor.id, action.id).receipt).toBeNull();
  const resumed = restart(supervisor, fixture);
  expect(await resumed.inspectAction(monitor.id, action.id)).toMatchObject({
    receipt: { operationId: action.id, status: "accepted" },
  });
  expect(fixture.conversations.send).toHaveBeenCalledTimes(2);
  expect(resumed.inspect(monitor.id).watches[0]?.target.kind).toBe(
    "conversation_turn",
  );
});

it("retries a settled action in the background and applies the original checkpoint", async () => {
  const fixture = owner();
  let now = 10_000;
  const options = {
    directory,
    scope: "suite:project",
    conversations: fixture.conversations,
    now: () => now,
  };
  const first = new SupervisionService(options);
  open.push(first);
  const { monitor } = await first.create({
    key: "background-receipt",
    mandate: { ...mandate, evaluateOnCreate: true, watches: [] },
  });
  await first.tick();
  const actor = actorOf(first, monitor.id);
  fixture.lost.add("target");
  await expect(
    first.followUp(actor, {
      key: "same-follow-up",
      conversationId: "target",
      text: "Please review the data.",
    }),
  ).rejects.toMatchObject({ code: "connection_lost" });
  const action = first.details(monitor.id).actions[0];
  if (!action) throw new Error("Expected the retained action");
  const lookup = vi.mocked(fixture.conversations.inspectOperation);
  const passiveRead = lookup.getMockImplementation();
  if (!passiveRead) throw new Error("Expected the fixture's operation lookup");
  let ownerAvailable = false;
  lookup.mockImplementation(async (operationId) => {
    if (operationId === action.id && !ownerAvailable)
      throw new SupervisionError(
        "host_unavailable",
        "The owner is unavailable.",
      );
    return passiveRead(operationId);
  });
  first.checkpoint(actor, {
    state: "waiting",
    progress: "The review was requested.",
    memory: "Wait for its exact result.",
  });
  fixture.settle(actor.conversationId, actor.turnId, "Checkpoint staged.");
  await first.tick();
  expect(first.inspect(monitor.id).monitor).toMatchObject({
    state: "needs_input",
    error: "A supervisor action has an unconfirmed outcome.",
  });
  expect(first.updates(0)).toMatchObject({
    active: false,
    nextReceiptCheck: now,
  });
  await first.tick();
  const nextCheck = first.updates(0).nextReceiptCheck;
  expect(nextCheck).toBeGreaterThan(now);
  if (nextCheck === null) throw new Error("Expected a deferred receipt check");
  open.pop()?.close();
  ownerAvailable = true;
  const reopened = new SupervisionService(options);
  const peer = new SupervisionService(options);
  open.push(reopened, peer);
  lookup.mockClear();
  await reopened.tick();
  expect(lookup).not.toHaveBeenCalled();
  now = nextCheck;
  await Promise.all([reopened.tick(), peer.tick()]);
  expect(lookup.mock.calls.filter(([key]) => key === action.id)).toHaveLength(
    1,
  );
  expect(fixture.conversations.send).toHaveBeenCalledTimes(2);
  expect(reopened.action(monitor.id, action.id).receipt).toMatchObject({
    status: "accepted",
  });
  expect(reopened.inspect(monitor.id).monitor).toMatchObject({
    state: "waiting",
    error: null,
    progress: "The review was requested.",
    memory: "Wait for its exact result.",
    evaluations: 1,
  });
  expect(reopened.updates(0)).toMatchObject({
    active: true,
    nextReceiptCheck: null,
  });
  const followup = fixture.operations.get(action.id);
  if (!followup?.turnId) throw new Error("Expected the accepted target turn");
  fixture.settle("target", followup.turnId, "Review completed.");
  await reopened.tick();
  expect(reopened.inspect(monitor.id).monitor.evaluations).toBe(2);
  expect(
    reopened.evidence(monitor.id, observation(reopened, monitor.id)).data,
  ).toMatchObject({
    turn_id: followup.turnId,
    final_text: "Review completed.",
  });
});

it.each(["cancelled", "paused"] as const)(
  "recovers a receipt for a %s monitor from version 5 without restoring a checkpoint",
  async (state) => {
    const fixture = owner();
    const supervisor = service(fixture);
    const { monitor } = await supervisor.create({
      key: "stopped-action-owner",
      mandate: { ...mandate, evaluateOnCreate: true, watches: [] },
    });
    await supervisor.tick();
    const actor = actorOf(supervisor, monitor.id);
    fixture.lost.add("target");
    await expect(
      supervisor.followUp(actor, {
        key: "stopped-follow-up",
        conversationId: "target",
        text: "Keep the independently accepted work.",
      }),
    ).rejects.toMatchObject({ code: "connection_lost" });
    const action = supervisor.details(monitor.id).actions[0];
    if (!action) throw new Error("Expected a retained action");
    supervisor.checkpoint(actor, {
      state: "waiting",
      progress: "Waiting.",
      memory: "Original checkpoint.",
    });
    const lookup = vi.mocked(fixture.conversations.inspectOperation);
    const inspect = lookup.getMockImplementation();
    if (!inspect) throw new Error("Expected the fixture operation route");
    lookup.mockImplementation(async (id) => {
      if (id === action.id)
        throw new SupervisionError(
          "host_unavailable",
          "The action lookup is offline.",
        );
      return inspect(id);
    });
    supervisor[state === "cancelled" ? "cancel" : "pause"](monitor.id);
    fixture.settle(
      actor.conversationId,
      actor.turnId,
      "The revoked turn ended.",
    );
    await supervisor.tick();
    expect(supervisor.action(monitor.id, action.id).receipt).toBeNull();
    lookup.mockImplementation(inspect);
    open.pop()?.close();
    const db = openPrivateDatabase(directory, "supervision.sqlite3");
    db.exec(
      `${removeMonitorOrigins} DROP TABLE action_receipt_checks; ALTER TABLE watches DROP COLUMN error; PRAGMA user_version = 5;`,
    );
    db.close();
    const reopened = service(fixture);
    expect(reopened.updates(0)).toMatchObject({
      active: false,
      nextReceiptCheck: 0,
    });
    await reopened.tick();
    expect(reopened.action(monitor.id, action.id).receipt).toMatchObject({
      status: "accepted",
    });
    const retained = reopened.inspect(monitor.id);
    expect(retained.monitor).toMatchObject({
      state,
      evaluations: 1,
      memory: "",
    });
    expect(retained.watches).toHaveLength(state === "paused" ? 1 : 0);
    expect(reopened.updates(0)).toMatchObject({
      active: false,
      nextReceiptCheck: null,
    });
    expect(fixture.conversations.send).toHaveBeenCalledTimes(2);
  },
);

it("advances passive inbox cursors with evidence and rejects a replaced dataset", async () => {
  const fixture = owner();
  let instance = "carrier-dataset";
  const messages = [{ id: 4, sender: "worker", content: "A previous report" }];
  const observations = vi.fn<CarrierObservationOwner["observations"]>(
    async ({ after, tail }) => {
      const selected = tail ? [] : messages.filter(({ id }) => id > after);
      return {
        instance,
        messages: selected,
        cursor: tail
          ? (messages.at(-1)?.id ?? 0)
          : (selected.at(-1)?.id ?? after),
      };
    },
  );
  const owners = { carrier: { observations } };
  const first = service(fixture, "suite:project", owners);
  const second = service(fixture, "suite:project", owners);
  const { monitor } = await first.create({
    key: "carrier-inbox",
    mandate: {
      ...mandate,
      watches: [{ kind: "carrier_inbox", mailbox: "user" }],
    },
  });
  await first.tick();
  expect(first.inspect(monitor.id).evaluation).toBeNull();
  messages.push({ id: 8, sender: "worker", content: "A new report" });
  await Promise.all([first.tick(), second.tick()]);
  const observed = () =>
    first.activity(monitor.id).items.filter(({ kind }) => kind === "observed");
  expect(observed()).toHaveLength(1);
  expect(
    first.evidence(monitor.id, observation(first, monitor.id)).data,
  ).toMatchObject({
    instance,
    message: { id: 8, content: "A new report" },
  });
  expect(observations).toHaveBeenCalledWith({
    mailbox: "user",
    after: 4,
    instance,
  });
  expect(first.inspect(monitor.id).watches[0]).toMatchObject({
    active: true,
    cursor: { position: 8 },
  });
  instance = "replacement-dataset";
  messages.push({ id: 9, sender: "worker", content: "A different inbox" });
  await second.tick();
  expect(observed()).toHaveLength(1);
  expect(first.activity(monitor.id).items).toContainEqual(
    expect.objectContaining({
      kind: "owner_unavailable",
      data: { code: "stale_reference", watchId: expect.any(String) },
    }),
  );
  expect(first.inspect(monitor.id).watches[0]).toMatchObject({
    error: "stale_reference",
    cursor: { dataset: "carrier-dataset", position: 8 },
  });
});

it("dispatches another monitor while an exact observation is blocked", async () => {
  const fixture = owner();
  const runtime = service(fixture);
  const result = vi.mocked(fixture.conversations.result);
  const read = result.getMockImplementation();
  if (!read) throw new Error("Expected the fixture result route");
  const blocked = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  result.mockImplementation(async (conversationId, turnId) => {
    if (
      conversationId === observed.conversationId &&
      turnId === observed.turnId
    ) {
      blocked.resolve();
      await release.promise;
    }
    return read(conversationId, turnId);
  });
  await runtime.create({ key: "blocked-observer", mandate });
  const { monitor } = await runtime.create({
    key: "independent-observer",
    mandate: {
      ...mandate,
      watches: [],
      supervisor: { conversationId: "new-supervisor" },
    },
  });
  const tick = runtime.tick();
  try {
    await blocked.promise;
    await expect
      .poll(() => runtime.inspect(monitor.id).evaluation)
      .toMatchObject({
        phase: "active",
        conversationId: "new-supervisor",
        turnId: expect.any(String),
      });
  } finally {
    release.resolve();
    await tick;
  }
});

const historyTarget = {
  kind: "conversation_history",
  conversationId: "target",
} as const;

function historyDigest(value: unknown) {
  return `sha256:${hash(value)}`;
}

function historyProof(after = 0, head: number, through = head) {
  return {
    session_key: historyDigest("session"),
    origin: head ? historyDigest("origin") : null,
    after: after && after <= head ? historyDigest(after) : null,
    through: through ? historyDigest(through) : null,
  };
}

function withHistoryProof(page: ReturnType<typeof historySnapshot>, after = 0) {
  return {
    ...page,
    history_proof: historyProof(
      after,
      page.head_cursor,
      Math.min(page.head_cursor, page.cursor),
    ),
  };
}

function historyOwner() {
  const fixture = owner();
  const result = fixture.conversations.result;
  fixture.conversations.result = vi.fn<Conversations["result"]>(
    async (id, turn) => {
      const artifact = await result(id, turn);
      return id === "target"
        ? {
            ...(artifact as object),
            session_key: historyDigest("session"),
            history_event_ref: historyDigest(["event", turn]),
          }
        : artifact;
    },
  );
  return fixture;
}

function historySnapshot(
  head: number,
  cursor: number,
  more: boolean,
  ...positions: number[]
) {
  return {
    schema: "conversation-manager/history-1",
    history_id: "target-history",
    head_cursor: head,
    cursor,
    has_more: more,
    entries: positions.map((position) => ({
      history_cursor: position,
      turn_id: String(position),
      history_event_ref: historyDigest(["event", String(position)]),
      kind: "turn.completed",
      payload: { status: "completed" },
    })),
  };
}

it.each(["origin", "after", "session_key", "missing"])(
  "preserves the last verified cursor when a history proof changes after restart (%s)",
  async (field) => {
    const fixture = historyOwner();
    let changed = false;
    fixture.conversations.history = vi.fn(async (_, after) => {
      const page =
        after === Number.MAX_SAFE_INTEGER
          ? historySnapshot(3, after, false)
          : historySnapshot(5, 5, false, 5);
      const original = withHistoryProof(page, after);
      if (!changed) return original;
      if (field === "missing") return page;
      return {
        ...page,
        history_proof: {
          ...original.history_proof,
          [field]: historyDigest("other"),
        },
      };
    });
    let runtime = service(fixture);
    const { monitor } = await runtime.create({
      key: "replaced-history",
      mandate: { ...mandate, watches: [historyTarget] },
    });
    fixture.settle("target", "5", "Verified result");
    const saved = runtime.inspect(monitor.id).watches[0]?.cursor;
    changed = true;
    runtime = restart(runtime, fixture);
    await runtime.tick();
    expect(runtime.inspect(monitor.id).watches[0]).toMatchObject({
      cursor: saved,
      error: expect.any(String),
    });
    expect(fixture.conversations.result).not.toHaveBeenCalled();
    changed = false;
    await runtime.tick();
    expect(runtime.inspect(monitor.id).watches[0]).toMatchObject({
      cursor: { position: 5 },
      error: null,
    });
  },
);

it.each(["status", "history_event_ref", "session_key"])(
  "rejects an unrelated result before advancing history (%s)",
  async (field) => {
    const fixture = historyOwner();
    fixture.conversations.history = vi.fn(async (_, after) =>
      withHistoryProof(
        after === Number.MAX_SAFE_INTEGER
          ? historySnapshot(0, after, false)
          : historySnapshot(2, 2, false, 2),
        after,
      ),
    );
    const runtime = service(fixture);
    const { monitor } = await runtime.create({
      key: "wrong-result",
      mandate: { ...mandate, watches: [historyTarget] },
    });
    fixture.settle("target", "2", "Correct result");
    vi.mocked(fixture.conversations.result).mockResolvedValueOnce({
      turn_id: "2",
      status: "completed",
      final_text: "Unrelated result",
      session_key: historyDigest("session"),
      history_event_ref: historyDigest(["event", "2"]),
      [field]: field === "status" ? "failed" : historyDigest("other"),
    });
    await runtime.tick();
    expect(runtime.inspect(monitor.id).watches[0]).toMatchObject({
      cursor: { position: 0 },
      error: "stale_reference",
    });
    expect(runtime.inspect(monitor.id).evaluation).toBeNull();
    await runtime.tick();
    expect(
      runtime.evidence(monitor.id, observation(runtime, monitor.id)).data,
    ).toMatchObject({
      result: { final_text: "Correct result" },
    });
  },
);

it("rejects inconsistent history snapshots before reading results and resumes at the saved cursor", async () => {
  const fixture = historyOwner();
  let page = historySnapshot(1, Number.MAX_SAFE_INTEGER, false);
  fixture.conversations.history = vi.fn(async (_, after) =>
    withHistoryProof(page, after),
  );
  const runtime = service(fixture);
  const { monitor } = await runtime.create({
    key: "history-snapshots",
    mandate: { ...mandate, watches: [historyTarget] },
  });
  const watch = () => runtime.inspect(monitor.id).watches[0];
  fixture.settle("target", "2", "Current result");
  for (const invalid of [
    historySnapshot(5, 1, true),
    historySnapshot(5, 2, false, 2),
    historySnapshot(2, 2, true, 2),
    historySnapshot(
      15,
      15,
      false,
      ...Array.from({ length: 13 }, (_, i) => i + 2),
    ),
    { ...historySnapshot(5, 5, false, 2), history_id: "other" },
  ]) {
    page = invalid;
    await runtime.tick();
    expect(watch()).toMatchObject({
      cursor: { position: 1 },
      error: expect.any(String),
    });
    expect(fixture.conversations.result).not.toHaveBeenCalled();
    expect(runtime.inspect(monitor.id).evaluation).toBeNull();
  }
  page = historySnapshot(5, 5, false, 2);
  await runtime.tick();
  expect(watch()).toMatchObject({ cursor: { position: 5 }, error: null });
  expect(
    runtime.evidence(monitor.id, observation(runtime, monitor.id)).data,
  ).toMatchObject({ turnId: "2" });
});

it("retains the history head across a restart and rejects a truncated replay", async () => {
  const fixture = historyOwner();
  let page = historySnapshot(8, Number.MAX_SAFE_INTEGER, false);
  fixture.conversations.history = vi.fn(async (_, after) =>
    withHistoryProof(page, after),
  );
  let runtime = service(fixture);
  const { monitor } = await runtime.create({
    key: "history-rollback",
    mandate: {
      ...mandate,
      watches: [{ ...historyTarget, includeExisting: true }],
    },
  });
  const watch = () => runtime.inspect(monitor.id).watches[0];
  fixture.settle("target", "2", "Earlier result");
  fixture.settle("target", "7", "Later result");
  page = historySnapshot(6, 6, false, 2);
  await runtime.tick();
  expect(watch()).toMatchObject({
    cursor: { position: 0 },
    error: "stale_reference",
  });
  page = historySnapshot(12, 2, true, 2);
  await runtime.tick();
  expect(watch()).toMatchObject({ cursor: { position: 2 }, error: null });
  runtime = restart(runtime, fixture);
  page = historySnapshot(8, 8, false, 7);
  await runtime.tick();
  expect(watch()).toMatchObject({
    cursor: { position: 2 },
    error: "stale_reference",
  });
  page = historySnapshot(12, 12, false, 7);
  await runtime.tick();
  expect(watch()).toMatchObject({ cursor: { position: 12 }, error: null });
  expect(
    runtime
      .activity(monitor.id)
      .items.filter((item) => item.kind === "observed"),
  ).toHaveLength(2);
});

it.each(["recover", "replace", "remove"])(
  "protects history evidence through a gap and watch change (%s)",
  async (change) => {
    const fixture = historyOwner();
    let page = historySnapshot(1, Number.MAX_SAFE_INTEGER, false);
    fixture.conversations.history = vi.fn(async (_, after) =>
      withHistoryProof(page, after),
    );
    let runtime = service(fixture);
    const { monitor } = await runtime.create({
      key: "history-gap",
      mandate: { ...mandate, watches: [historyTarget] },
    });
    fixture.settle("target", "2", "Retained result");
    page = historySnapshot(4, 4, false, 2);
    await runtime.tick();
    const actor = actorOf(runtime, monitor.id);
    const evidenceId = observation(runtime, monitor.id);
    const checkpoint = {
      state: "completed" as const,
      progress: "Done",
      memory: "",
      evidence: [evidenceId],
    };
    page = historySnapshot(3, 4, false);
    await runtime.tick();
    const watch = runtime.inspect(monitor.id).watches[0];
    if (!watch) throw new Error("Expected a history watch");
    expect(watch.error).toBe("stale_reference");
    runtime.unwatch(actor, [watch.id]);
    runtime = restart(runtime, fixture);
    if (change !== "remove") {
      page = {
        ...historySnapshot(4, Number.MAX_SAFE_INTEGER, false),
        history_id: change === "replace" ? "other" : "target-history",
      };
      await runtime.watch(actor, [historyTarget]);
    }
    expect(runtime.evidence(monitor.id, evidenceId).data).toMatchObject({
      turnId: "2",
    });
    const action = {
      key: "retry",
      conversationId: "target",
      text: "Verify this result.",
    };
    await expect(runtime.followUp(actor, action)).rejects.toMatchObject({
      code: "stale_reference",
    });
    expect(fixture.conversations.send).toHaveBeenCalledTimes(1);
    expect(() => runtime.checkpoint(actor, checkpoint)).toThrow(/history/i);
    if (change === "recover") {
      page = historySnapshot(5, 5, false);
      await runtime.tick();
      expect(fixture.conversations.history).toHaveBeenLastCalledWith(
        "target",
        4,
        12,
        true,
      );
      await runtime.followUp(actor, action);
      expect(fixture.conversations.send).toHaveBeenCalledTimes(2);
      expect(runtime.checkpoint(actor, checkpoint).state).toBe("completed");
    } else {
      expect(
        runtime.checkpoint(actor, { ...checkpoint, state: "needs_input" })
          .state,
      ).toBe("needs_input");
    }
  },
);

it("rechecks history evidence when the owner moves behind a staged checkpoint", async () => {
  const fixture = historyOwner();
  let page = historySnapshot(0, Number.MAX_SAFE_INTEGER, false);
  fixture.conversations.history = vi.fn(async (_, after) =>
    withHistoryProof(page, after),
  );
  const runtime = service(fixture);
  const { monitor } = await runtime.create({
    key: "history-after-stage",
    mandate: { ...mandate, watches: [historyTarget] },
  });
  fixture.settle("target", "2", "Retained result");
  page = historySnapshot(4, 4, false, 2);
  await runtime.tick();
  const actor = actorOf(runtime, monitor.id);
  runtime.checkpoint(actor, {
    state: "completed",
    progress: "Done",
    memory: "",
    evidence: [observation(runtime, monitor.id)],
  });
  page = historySnapshot(1, 4, false);
  fixture.settle(actor.conversationId, actor.turnId, "Checkpoint sealed.");
  await runtime.tick();
  expect(runtime.inspect(monitor.id).monitor).toMatchObject({
    state: "needs_input",
    error: expect.stringMatching(/history/i),
  });
});

it.skipIf(!sentinelPython || !process.env.CONDUCTOR_FIXTURE_PYTHON)(
  "drains the Manager history projection under Sentinel review after live event pruning",
  async () => {
    const fixture = historyOwner();
    const scope = "suite:project";
    const python = process.env.CONDUCTOR_FIXTURE_PYTHON;
    if (!python) throw new Error("Missing Manager fixture Python");
    const manager = (cursor: number, limit: number) =>
      JSON.parse(
        execFileSync(
          python,
          [
            "-B",
            "-c",
            `
import json, sys
from conversation_manager.store import Store
home, after, limit = sys.argv[1:]
store = Store(home)
session = dict(session_id="local", backend_id="codex", adapter_id="native-codex",
               native_session_id="thread", cwd=home, resource_snapshot_ref=None)
if int(after) == 2**53 - 1:
    for number in range(13):
        ref = dict(connection_id="source")
        turn = dict(turn_id=str(number))
        result = dict(**turn, status="completed", final_text="result " + str(number),
                      schema="conversation-manager/turn-result-1", session_key=store.history_key(session))
        store.append(ref, 1, "turn.completed", dict(status="completed"), session=session,
                     turn=turn, artifact=result)
        store.append_history(session, dict(kind="message.delta", payload=dict(text="filtered")))
    with store.db(True) as db:
        db.execute("DELETE FROM events")
page = store.history_page(session, int(after), int(limit), supervision_events=True)
results = {item["turn_id"]: store.turn_result(session, item["turn_id"]) for item in page["entries"]}
print(json.dumps([page, results]))
`,
            join(directory, "history"),
            String(cursor),
            String(limit),
          ],
          { encoding: "utf8", timeout: 10000 },
        ),
      );
    let results: Record<
      string,
      Awaited<ReturnType<Conversations["result"]>>
    > = {};
    fixture.conversations.history = vi.fn(
      async (_, cursor, limit, projected) => {
        expect(projected).toBe(true);
        const [page, artifacts] = manager(cursor ?? 0, limit ?? 12);
        results = artifacts;
        return page;
      },
    );
    const result = fixture.conversations.result;
    fixture.conversations.result = async (id, turn) => {
      if (id !== "target") return result(id, turn);
      const artifact = results[turn];
      if (artifact === undefined)
        throw new Error("Missing projected turn artifact.");
      return artifact;
    };
    const sentinel = await startSentinel(directory, undefined, {
      replay: {
        scope,
        target: hash(["conversation_history", "target"]),
        disclosure: "turn_results",
      },
    });
    try {
      const start = () => {
        const runtime = new SupervisionService({
          directory,
          scope,
          conversations: fixture.conversations,
          policy: new SentinelPolicy({
            url: sentinel.url,
            token: sentinel.client,
            project: "fixture-project",
            actor: "fixture-actor",
          }),
        });
        open.push(runtime);
        return runtime;
      };
      let runtime = start();
      const { monitor } = await runtime.create({
        key: "manager-replay",
        mandate: {
          ...mandate,
          watches: [{ ...historyTarget, includeExisting: true }],
        },
      });
      await runtime.tick();
      const actor = actorOf(runtime, monitor.id);
      const watch = () => runtime.inspect(monitor.id).watches[0];
      expect(watch()?.cursor).toMatchObject({ position: 23, pendingHead: 26 });
      const checkpoint = {
        state: "completed" as const,
        progress: "Reviewed",
        memory: "",
        evidence: [observation(runtime, monitor.id)],
      };
      expect(() => runtime.checkpoint(actor, checkpoint)).toThrow(/history/i);
      open.splice(open.indexOf(runtime), 1);
      runtime.close();
      runtime = start();
      await runtime.tick();
      expect(watch()?.cursor?.position).toBe(26);
      expect(watch()?.cursor?.pendingHead).toBeUndefined();
      const items = runtime
        .activity(monitor.id)
        .items.filter((item) => item.kind === "observed");
      expect(items).toHaveLength(13);
      const retained = items.map(
        (item) =>
          runtime.evidence(monitor.id, String(item.data.evidenceId)).data,
      );
      expect(retained).toContainEqual(
        expect.objectContaining({
          turnId: "12",
          result: expect.objectContaining({ final_text: "result 12" }),
        }),
      );
      expect(JSON.stringify(retained)).not.toContain("filtered");
      expect(runtime.checkpoint(actor, checkpoint).state).toBe("completed");
    } finally {
      await sentinel.close();
    }
  },
  30000,
);

it("suspends queued follow-up authority until its history evidence recovers", async () => {
  const fixture = historyOwner();
  let page = historySnapshot(0, Number.MAX_SAFE_INTEGER, false);
  fixture.conversations.history = vi.fn(async (_, after) =>
    withHistoryProof(page, after),
  );
  const runtime = service(fixture);
  const { monitor } = await runtime.create({
    key: "queued-history",
    mandate: { ...mandate, watches: [historyTarget] },
  });
  fixture.settle("target", "2", "Original result");
  page = historySnapshot(4, 4, false, 2);
  await runtime.tick();
  vi.mocked(fixture.conversations.control).mockImplementationOnce(
    async ({ operationId, conversationId }) => ({
      ...receipt(operationId, conversationId, null),
      kind: "queue",
      queueId: "after-result",
    }),
  );
  const queued = await runtime.queueFollowUp(actorOf(runtime, monitor.id), {
    kind: "queue",
    key: "check-again",
    conversationId: "target",
    turnId: "in-flight",
    mode: "after_turn",
    text: "Confirm the earlier result.",
  });
  await expect(
    runtime.authorizeQueuedFollowup(queued.id),
  ).resolves.toMatchObject({ request: { turnId: "in-flight" } });
  page = historySnapshot(1, 4, false);
  await runtime.tick();
  await expect(
    runtime.authorizeQueuedFollowup(queued.id),
  ).rejects.toMatchObject({ code: "authority_revoked" });
  page = historySnapshot(5, 5, false);
  await runtime.tick();
  await expect(
    runtime.authorizeQueuedFollowup(queued.id),
  ).resolves.toMatchObject({ request: { turnId: "in-flight" } });
  expect(fixture.conversations.control).toHaveBeenCalledTimes(1);
});

it("recovers a failed history watch at its saved cursor without losing or replaying wakeups", async () => {
  const fixture = historyOwner();
  const dataset = "target-history";
  let online = true;
  let head = 5;
  const entries: { history_cursor: number; turn_id: string }[] = [];
  fixture.conversations.history = vi.fn(async (_conversation, cursor) => {
    if (!online)
      throw new SupervisionError("connection_lost", "History is offline.");
    const pending = entries.filter((entry) => entry.history_cursor > cursor);
    const page = pending.slice(0, 1);
    const hasMore = pending.length > page.length;
    const through = hasMore && page[0] ? page[0].history_cursor : head;
    return {
      schema: "conversation-manager/history-1",
      history_id: dataset,
      history_proof: historyProof(cursor, head, through),
      head_cursor: head,
      cursor: Math.max(cursor, through),
      has_more: hasMore,
      entries: page.map((entry) => ({
        ...entry,
        history_event_ref: historyDigest(["event", entry.turn_id]),
        kind: "turn.completed",
        payload: { status: "completed" },
      })),
    };
  });
  const history = {
    kind: "conversation_history",
    conversationId: "target",
  } as const;
  let supervisor = service(fixture);
  const { monitor } = await supervisor.create({
    key: "history-watch",
    mandate: { ...mandate, watches: [history, observed] },
  });
  const historyWatch = () =>
    supervisor
      .inspect(monitor.id)
      .watches.find(({ target }) => target.kind === "conversation_history");
  const events = (kind: string) =>
    supervisor
      .activity(monitor.id)
      .items.filter((entry) => entry.kind === kind);
  const initial = historyWatch();
  if (!initial) throw new Error("Expected the bound history watch");
  expect(initial.cursor).toMatchObject({ dataset, position: 5 });

  online = false;
  fixture.settle("target", "initial", "Exact turn still available.");
  await supervisor.tick();
  const first = actorOf(supervisor, monitor.id);
  expect(historyWatch()).toMatchObject({
    error: "connection_lost",
    cursor: initial.cursor,
  });
  expect(supervisor.recent().monitors[0]?.error).toContain("connection_lost");
  expect(events("owner_unavailable").map(({ data }) => data)).toEqual([
    { watchId: initial.id, code: "connection_lost" },
  ]);
  supervisor.checkpoint(first, {
    state: "waiting",
    progress: "Listening for results.",
    memory: "",
  });
  fixture.settle(first.conversationId, first.turnId, "Checkpoint recorded.");
  await supervisor.tick();

  supervisor = restart(supervisor, fixture);
  expect(supervisor.inspect(monitor.id).monitor).toMatchObject({
    state: "waiting",
    progress: "Listening for results.",
    error: expect.stringContaining("connection_lost"),
  });
  expect(historyWatch()).toMatchObject({
    id: initial.id,
    error: "connection_lost",
    cursor: initial.cursor,
  });
  expect(events("owner_unavailable")).toHaveLength(1);

  online = true;
  await supervisor.tick();
  expect(historyWatch()).toMatchObject({
    error: null,
    cursor: initial.cursor,
  });
  expect(supervisor.inspect(monitor.id).monitor.error).toBeNull();
  expect(supervisor.recent().monitors[0]?.error).toBeNull();
  expect(events("watch_recovered").map(({ data }) => data)).toEqual([
    { watchId: initial.id },
  ]);
  expect(events("observed")).toHaveLength(1);
  expect(supervisor.inspect(monitor.id).evaluation).toBeNull();

  head = 9;
  await supervisor.tick();
  expect(historyWatch()?.cursor).toMatchObject({ dataset, position: 9 });
  fixture.settle(
    "target",
    "after-gap",
    "Result retained after the cursor gap.",
  );
  entries.push(
    { history_cursor: 12, turn_id: "after-gap" },
    { history_cursor: 16, turn_id: "after-gap" },
  );
  head = 20;
  await supervisor.tick();
  const second = actorOf(supervisor, monitor.id);
  expect(second.evaluationId).not.toBe(first.evaluationId);
  supervisor = restart(supervisor, fixture);
  await supervisor.tick();
  expect(historyWatch()).toMatchObject({ cursor: { dataset, position: 20 } });
  expect(actorOf(supervisor, monitor.id)).toEqual(second);
  const evidence = events("observed");
  expect(evidence).toHaveLength(2);
  expect(
    supervisor.evidence(monitor.id, String(evidence[1]?.data.evidenceId)).data,
  ).toMatchObject({
    turnId: "after-gap",
    historyCursor: 12,
    result: { final_text: "Result retained after the cursor gap." },
  });

  fixture.settle(second.conversationId, second.turnId, "No checkpoint.");
  await supervisor.tick();
  online = false;
  await supervisor.tick();
  expect(historyWatch()?.error).toBe("connection_lost");
  expect(supervisor.inspect(monitor.id).monitor).toMatchObject({
    state: "needs_input",
    error: expect.stringContaining("without a checkpoint"),
  });
});

it.skipIf(!sentinelPython)(
  "bounds historical replay before content access and restricts disclosure",
  async () => {
    const fixture = historyOwner();
    const scope = "suite:project";
    const sentinel = await startSentinel(directory, undefined, {
      replay: {
        scope,
        target: hash(["conversation_history", "target"]),
        disclosure: "turn_results",
      },
    });
    const observations = vi.fn<CarrierObservationOwner["observations"]>(
      async ({ tail }) => {
        if (!tail)
          throw new Error("A denied replay must not retrieve inbox content");
        return { instance: "mail", messages: [], cursor: 12 };
      },
    );
    const history = vi.fn<NonNullable<Conversations["history"]>>(
      async (_, cursor) => {
        const entries =
          cursor === Number.MAX_SAFE_INTEGER
            ? []
            : [
                {
                  history_cursor: 60,
                  turn_id: "permitted",
                  history_event_ref: historyDigest(["event", "permitted"]),
                  kind: "turn.completed",
                  payload: { status: "completed" },
                },
              ];
        return {
          schema: "conversation-manager/history-1",
          history_id: "dataset",
          history_proof: historyProof(cursor, 60),
          head_cursor: 60,
          cursor: Math.max(cursor ?? 0, 60),
          has_more: false,
          entries,
        };
      },
    );
    fixture.conversations.history = history;
    const runtime = new SupervisionService({
      directory,
      scope,
      conversations: fixture.conversations,
      observationOwners: { carrier: { observations } },
      policy: new SentinelPolicy({
        url: sentinel.url,
        token: sentinel.client,
        project: "fixture-project",
        actor: "fixture-actor",
      }),
    });
    open.push(runtime);
    const target = {
      kind: "conversation_history" as const,
      conversationId: "target",
      includeExisting: true,
    };
    try {
      await expect(
        runtime.create({
          key: "private-inbox",
          mandate: {
            ...mandate,
            watches: [
              { kind: "carrier_inbox", mailbox: "user", includeExisting: true },
            ],
          },
        }),
      ).rejects.toMatchObject({ code: "policy_denied" });
      expect(observations).toHaveBeenCalledExactlyOnceWith({
        mailbox: "user",
        after: 0,
        tail: true,
      });
      await expect(
        runtime.create({
          key: "old",
          mandate: { ...mandate, watches: [target] },
        }),
      ).rejects.toMatchObject({ code: "policy_denied" });
      expect(history).toHaveBeenCalledExactlyOnceWith(
        "target",
        Number.MAX_SAFE_INTEGER,
        1,
        true,
      );
      await expect(
        runtime.create({
          key: "ignored",
          mandate: {
            ...mandate,
            watches: [{ ...target, includeExisting: false, replayLimit: 1 }],
          },
        }),
      ).rejects.toMatchObject({ code: "validation" });
      const { monitor } = await runtime.create({
        key: "recent",
        mandate: { ...mandate, watches: [{ ...target, replayLimit: 50 }] },
      });
      expect(runtime.inspect(monitor.id).watches[0]?.cursor).toMatchObject({
        position: 10,
        replay: { after: 10, through: 60 },
      });
      fixture.settle("target", "permitted", "Retained result.");
      await runtime.tick();
      expect(history).toHaveBeenLastCalledWith("target", 10, 12, true);
      expect(
        runtime.evidence(monitor.id, observation(runtime, monitor.id)).data,
      ).toMatchObject({
        historyCursor: 60,
        result: { final_text: "Retained result." },
      });
    } finally {
      await sentinel.close();
    }
  },
  45_000,
);

it("checks historical replay again before the next page after restart", async () => {
  const fixture = owner();
  const observations = vi.fn<CarrierObservationOwner["observations"]>(
    async ({ tail, after }) => ({
      instance: "private",
      cursor: tail ? 103 : after + 1,
      messages: tail
        ? []
        : [{ id: after + 1, sender: "worker", content: "Private message." }],
    }),
  );
  let allowed = true;
  const authorize = vi.fn(async (operation: GovernedOperation) => {
    if (operation.operation === "supervision.replay" && !allowed)
      throw new SentinelPolicyError("policy_denied", "Replay was revoked.");
    return "allowed";
  });
  const start = () => {
    const runtime = new SupervisionService({
      directory,
      scope: "suite:project",
      conversations: fixture.conversations,
      observationOwners: { carrier: { observations } },
      policy: { enforcementIdentity: "test", authorize },
    });
    open.push(runtime);
    return runtime;
  };
  const first = start();
  const { monitor } = await first.create({
    key: "limited-inbox",
    mandate: {
      ...mandate,
      watches: [
        {
          kind: "carrier_inbox",
          mailbox: "user",
          includeExisting: true,
          replayLimit: 3,
        },
      ],
    },
  });
  await first.tick();
  expect(observations).toHaveBeenLastCalledWith({
    instance: "private",
    mailbox: "user",
    after: 100,
  });
  open.pop()?.close();
  allowed = false;
  const second = start();
  await second.tick();
  expect(second.inspect(monitor.id).watches[0]).toMatchObject({
    error: "policy_denied",
    cursor: { position: 101 },
  });
  expect(observations).toHaveBeenCalledTimes(2);
  const last = authorize.mock.calls
    .map(([op]) => op)
    .filter((op) => op.operation === "supervision.replay")
    .at(-1);
  expect(last?.context).toMatchObject({
    history_replay: {
      position: 101,
      through: 103,
      after: 100,
      span: 3,
      disclosure: "message_content",
    },
  });
  expect(JSON.stringify(last)).not.toContain("Private message.");
  allowed = true;
  await second.tick();
  expect(observations).toHaveBeenLastCalledWith({
    instance: "private",
    mailbox: "user",
    after: 101,
  });
});

it("admits an inbox watch that includes existing history against a scanned prefix", async () => {
  const fixture = owner();
  const observations = vi.fn<CarrierObservationOwner["observations"]>(
    async ({ after, tail }) => {
      if (tail)
        throw new SupervisionError(
          "history_catching_up",
          "The mailbox tail is not known.",
        );
      return {
        instance: "catching-up-inbox",
        messages:
          after < 2
            ? [
                {
                  id: 2,
                  sender: "worker",
                  content: "Previously retained evidence.",
                },
              ]
            : [],
        cursor: Math.max(after, 2),
      };
    },
  );
  const supervisor = service(fixture, "suite:project", {
    carrier: { observations },
  });
  const { monitor } = await supervisor.create({
    key: "carrier-existing-history",
    mandate: {
      ...mandate,
      watches: [
        { kind: "carrier_inbox", mailbox: "user", includeExisting: true },
      ],
    },
  });
  expect(supervisor.inspect(monitor.id).watches[0]?.cursor).toEqual({
    dataset: "catching-up-inbox",
    position: 0,
  });
  await supervisor.tick();
  expect(
    supervisor.evidence(monitor.id, observation(supervisor, monitor.id)).data,
  ).toMatchObject({
    message: { id: 2, content: "Previously retained evidence." },
  });
  expect(observations).toHaveBeenLastCalledWith({
    mailbox: "user",
    after: 0,
    instance: "catching-up-inbox",
  });
});

it("delivers one overdue timer after a pause and keeps recurring deadlines in automation", async () => {
  const fixture = owner();
  let now = 1_000;
  const options = {
    directory,
    scope: "suite:project",
    conversations: fixture.conversations,
    now: () => now,
  };
  const first = new SupervisionService(options);
  open.push(first);
  const { monitor, watches } = await first.create({
    key: "recurring-timer",
    mandate: {
      ...mandate,
      watches: [{ kind: "timer", at: 30_000, intervalSeconds: 30 }],
    },
  });
  const scheduleId = watches[0]?.scheduleId;
  if (!scheduleId)
    throw new Error("The timer should have a scheduler identity");
  first.pause(monitor.id);
  now = 185_000;
  await first.tick();
  expect(first.inspect(monitor.id).evaluation).toBeNull();
  expect(
    first.activity(monitor.id).items.filter(({ kind }) => kind === "observed"),
  ).toHaveLength(0);
  first.resume(monitor.id);
  const second = new SupervisionService(options);
  open.push(second);
  await Promise.all([first.tick(), second.tick()]);
  const evidence = first.evidence(monitor.id, observation(first, monitor.id));
  expect(evidence).toMatchObject({
    outcome: "due",
    data: { scheduledAt: 30_000, scheduleId, occurrenceId: expect.any(String) },
  });
  await second.tick();
  expect(
    first.activity(monitor.id).items.filter(({ kind }) => kind === "observed"),
  ).toHaveLength(1);
  const db = openPrivateDatabase(directory, "supervision.sqlite3");
  try {
    const scheduler = new AutomationScheduler(db, options.scope, options.now);
    expect(scheduler.inspect(scheduleId)).toMatchObject({ nextDue: 210_000 });
    const due = scheduler.history(scheduleId)[0];
    const saved = db
      .prepare(
        "SELECT o.automation_origin as source, e.automation_origin as evaluation FROM observations o JOIN evaluations e ON o.evaluation_id=e.id WHERE o.id=?",
      )
      .get(evidence.id) as { source: string; evaluation: string };
    const origin = {
      scope: options.scope,
      scheduleId,
      occurrenceId: due?.id,
      revision: 1,
      lineage: [scheduleId],
    };
    expect(JSON.parse(saved.source)).toEqual(origin);
    expect(JSON.parse(saved.evaluation)).toEqual(origin);
    expect(scheduler.history(scheduleId)).toMatchObject([
      {
        state: "admitted",
        dueAt: 30_000,
        receipt: { evidenceId: evidence.id },
      },
    ]);
    first.cancel(monitor.id);
    expect(scheduler.inspect(scheduleId)).toMatchObject({
      enabled: false,
      nextDue: null,
    });
    expect(scheduler.history(scheduleId)).toHaveLength(1);
  } finally {
    db.close();
  }
});

it("recovers a claimed occurrence after reopening and replays the original admission receipt", () => {
  let now = 100_000;
  let db = openPrivateDatabase(directory, "automation.sqlite3");
  try {
    let scheduler = new AutomationScheduler(db, "suite:project", () => now);
    const { id } = scheduler.create({
      timing: { at: 30_000, intervalSeconds: 30 },
      target: { kind: "supervision", reference: "watch" },
    });
    const occurrence = scheduler.take(id);
    if (!occurrence) throw new Error("Expected a due occurrence");
    expect(scheduler.inspect(id)?.nextDue).toBe(120_000);
    expect(() =>
      scheduler.deliver(occurrence.id, () => {
        throw Error("Interrupted admission");
      }),
    ).toThrow("Interrupted admission");
    db.close();
    db = openPrivateDatabase(directory, "automation.sqlite3");
    now = 305_000;
    scheduler = new AutomationScheduler(db, "suite:project", () => now);
    expect(scheduler.take(id)).toEqual({ ...occurrence, coalesced: 9 });
    expect(scheduler.inspect(id)?.nextDue).toBe(330_000);
    const admit = vi.fn(() => ({
      state: "admitted" as const,
      receipt: { id: "evidence-id" },
    }));
    expect(scheduler.deliver(occurrence.id, admit)).toMatchObject({
      state: "admitted",
    });
    expect(scheduler.deliver(occurrence.id, admit)).toMatchObject({
      receipt: { id: "evidence-id" },
    });
    expect(admit).toHaveBeenCalledTimes(1);
    expect(scheduler.take(id)).toBeNull();
    expect(new AutomationScheduler(db, "another-scope").history(id)).toEqual(
      [],
    );
    const oneShot = scheduler.create({
      timing: { at: now },
      target: { kind: "supervision", reference: "one-shot" },
    });
    const single = scheduler.take(oneShot.id);
    if (!single) throw new Error("Expected a due one-shot occurrence");
    scheduler.deliver(single.id, admit);
    now += 90_000;
    expect(scheduler.take(oneShot.id)).toBeNull();
    expect(scheduler.history(oneShot.id)).toHaveLength(1);
  } finally {
    if (db.open) db.close();
  }
});

it("retains one wakeup, one evaluation, and a staged checkpoint through restart and a lost send reply", async () => {
  const fixture = owner();
  let monitorService = service(fixture);
  const { monitor } = await monitorService.create({
    key: "operator-request",
    mandate,
  });
  await monitorService.tick();
  expect(fixture.conversations.send).not.toHaveBeenCalled();
  fixture.settle("target", "initial", "Accepted evidence");
  fixture.lost.add("supervisor");
  await monitorService.tick();
  const sending = monitorService.inspect(monitor.id).evaluation;
  expect(sending).toMatchObject({ phase: "sending", turnId: null });
  monitorService = restart(monitorService, fixture);
  const accepted = [...fixture.operations.values()].find(
    (operation) => operation.conversationId === "supervisor",
  );
  if (!sending || !accepted?.turnId)
    throw new Error("Expected a retained acceptance");
  const proposed = {
    monitorId: monitor.id,
    evaluationId: sending.id,
    conversationId: "supervisor",
    turnId: accepted.turnId,
  };
  await expect(
    monitorService.bindEvaluationActor({ ...proposed, turnId: "forged" }),
  ).rejects.toMatchObject({ code: "evaluation_revoked" });
  await expect(monitorService.bindEvaluationActor(proposed)).resolves.toEqual(
    proposed,
  );
  await monitorService.tick();
  const actor = actorOf(monitorService, monitor.id);
  expect(actor.evaluationId).toBe(sending?.id);
  expect(fixture.conversations.send).toHaveBeenCalledTimes(1);
  const evidenceId = observation(monitorService, monitor.id);
  const checkpoint: Checkpoint = {
    state: "completed",
    progress: "Verified the report",
    memory: "retain source",
    evidence: [evidenceId],
  };
  expect(() =>
    monitorService.checkpoint({ ...actor, turnId: "another-turn" }, checkpoint),
  ).toThrow(expect.objectContaining({ code: "evaluation_revoked" }));
  expect(() =>
    monitorService.checkpoint(actor, { ...checkpoint, evidence: [] }),
  ).toThrow(expect.objectContaining({ code: "evidence_required" }));
  monitorService.checkpoint(actor, checkpoint);
  monitorService = restart(monitorService, fixture);
  expect(monitorService.checkpoint(actor, checkpoint)).toEqual(checkpoint);
  await monitorService.tick();
  expect(monitorService.inspect(monitor.id).monitor).toMatchObject({
    state: "running",
    memory: "",
  });
  fixture.settle(actor.conversationId, actor.turnId, "Done");
  await monitorService.tick();
  expect(monitorService.inspect(monitor.id).monitor).toMatchObject({
    state: "completed",
    progress: checkpoint.progress,
    memory: checkpoint.memory,
    evaluations: 1,
  });
  expect(monitorService.evidence(monitor.id, evidenceId).data).toMatchObject({
    turn_id: "initial",
    final_text: "Accepted evidence",
  });
  expect(
    monitorService
      .activity(monitor.id)
      .items.filter((entry) => entry.kind === "observed"),
  ).toHaveLength(1);
  monitorService = restart(monitorService, fixture);
  const replayed = await monitorService.create({
    key: "operator-request",
    mandate,
  });
  expect(replayed).toMatchObject({
    replayed: true,
    monitor: {
      id: monitor.id,
      state: "completed",
      progress: checkpoint.progress,
      memory: checkpoint.memory,
      evaluations: 1,
    },
  });
  expect(fixture.conversations.send).toHaveBeenCalledTimes(1);
  const outside = service(fixture, "suite:another");
  expect(outside.list().items).toEqual([]);
  expect(() => outside.evidence(monitor.id, evidenceId)).toThrow(
    expect.objectContaining({ code: "not_found" }),
  );
});

it("recovers an accepted follow-up by the original action key and wakes on a result received before checkpoint", async () => {
  const fixture = owner();
  let monitorService = service(fixture);
  const { monitor } = await monitorService.create({
    key: "follow-up-monitor",
    mandate,
  });
  fixture.settle("target", "initial", "First report");
  await monitorService.tick();
  const actor = actorOf(monitorService, monitor.id);
  fixture.lost.add("target");
  const input = {
    key: "clarify",
    conversationId: "target",
    text: "Confirm the retained amount",
  };
  await expect(monitorService.followUp(actor, input)).rejects.toMatchObject({
    code: "connection_lost",
  });
  expect(fixture.conversations.send).toHaveBeenCalledWith(
    expect.objectContaining({
      conversationId: input.conversationId,
      text: input.text,
    }),
    expect.any(Function),
    undefined,
    actor.conversationId,
    {
      monitorId: monitor.id,
      evaluationId: actor.evaluationId,
      revision: monitor.revision,
      generation: monitor.generation,
      supervisorTurnId: actor.turnId,
    },
  );
  const original = [...fixture.operations.values()].find(
    (operation) => operation.conversationId === "target",
  );
  expect(original?.turnId).toBeTruthy();
  fixture.settle(
    "target",
    original?.turnId ?? "",
    "The follow-up finished before checkpoint",
  );
  monitorService = restart(monitorService, fixture);
  await monitorService.tick();
  const retained = await monitorService.followUp(actor, input);
  expect(retained.receipt).toEqual(original);
  await expect(
    monitorService.followUp(actor, { ...input, key: "other" }),
  ).rejects.toMatchObject({ code: "action_limit" });
  monitorService.checkpoint(actor, {
    state: "waiting",
    progress: "Waiting for the exact follow-up result",
    memory: "use the receipt",
  });
  fixture.settle(actor.conversationId, actor.turnId, "Checkpoint recorded");
  await monitorService.tick();
  await monitorService.tick();
  expect(actorOf(monitorService, monitor.id).evaluationId).not.toBe(
    actor.evaluationId,
  );
  expect(monitorService.action(monitor.id, retained.id).receipt).toEqual(
    original,
  );
  const observed = monitorService
    .activity(monitor.id)
    .items.filter((entry) => entry.kind === "observed");
  expect(observed).toHaveLength(2);
  expect(fixture.conversations.send).toHaveBeenCalledTimes(3);
});

it.each(["before", "during"] as const)(
  "interrupts the exact turn when the deadline expires %s an unavailable result read",
  async (timing) => {
    const fixture = owner();
    const deadline = 10_000;
    let now = deadline - 1;
    const clock = () => now;
    let monitorService = service(fixture, undefined, undefined, clock);
    const { monitor } = await monitorService.create({
      key: "deadline-monitor",
      mandate: { ...mandate, limits: { ...mandate.limits, deadline } },
    });
    fixture.settle("target", "initial", "First report");
    await monitorService.tick();
    const actor = actorOf(monitorService, monitor.id);
    const independent = await monitorService.followUp(actor, {
      key: "independent-work",
      conversationId: "target",
      text: "Finish this independent work.",
    });
    const checkpoint = {
      state: "completed" as const,
      progress: "Ready to apply",
      memory: "",
      evidence: [observation(monitorService, monitor.id)],
    };
    monitorService.checkpoint(actor, checkpoint);

    const result = vi.mocked(fixture.conversations.result);
    const read = result.getMockImplementation();
    if (!read) throw new Error("Expected the fixture result route");
    const calls: string[] = [];
    let unavailable = true;
    result.mockImplementation(async (conversationId, turnId) => {
      if (
        unavailable &&
        conversationId === actor.conversationId &&
        turnId === actor.turnId
      ) {
        calls.push("result");
        now = deadline;
        throw new SupervisionError(
          "connection_lost",
          "The exact result route is unavailable.",
        );
      }
      return read(conversationId, turnId);
    });
    vi.mocked(fixture.conversations.control).mockImplementationOnce(
      async (request) => {
        if (request.action !== "interrupt")
          throw new Error("Expected an exact interrupt");
        calls.push("interrupt");
        fixture.operations.set(request.operationId, {
          ...receipt(
            request.operationId,
            request.conversationId,
            request.turnId ?? null,
          ),
          kind: request.action,
        });
        throw new SupervisionError(
          "connection_lost",
          "The accepted interrupt reply was lost.",
        );
      },
    );
    if (timing === "before") now = deadline;
    await monitorService.tick();
    expect(calls).toEqual(
      timing === "before" ? ["interrupt", "result"] : ["result", "interrupt"],
    );
    expect(fixture.conversations.control).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({
        action: "interrupt",
        conversationId: actor.conversationId,
        turnId: actor.turnId,
      }),
    );
    expect(() => monitorService.checkpoint(actor, checkpoint)).toThrow(
      expect.objectContaining({ code: "evaluation_revoked" }),
    );
    expect(monitorService.inspect(monitor.id).monitor).toMatchObject({
      state: "needs_input",
      currentId: actor.evaluationId,
      progress: monitor.progress,
      error: "The supervision deadline was reached.",
    });

    monitorService = restart(monitorService, fixture, clock);
    await monitorService.tick();
    expect(fixture.conversations.control).toHaveBeenCalledTimes(1);
    expect(actorOf(monitorService, monitor.id)).toEqual(actor);
    unavailable = false;
    fixture.settle(
      actor.conversationId,
      actor.turnId,
      "Interrupted",
      "interrupted",
    );
    await monitorService.tick();
    expect(monitorService.inspect(monitor.id).monitor).toMatchObject({
      state: "needs_input",
      currentId: null,
      evaluations: 1,
      progress: monitor.progress,
      error: "The supervision deadline was reached.",
    });
    expect(
      monitorService.evaluation(monitor.id, actor.evaluationId),
    ).toMatchObject({ phase: "revoked", outcome: "interrupted", checkpoint });
    expect(monitorService.action(monitor.id, independent.id).receipt).toEqual(
      independent.receipt,
    );
    expect(fixture.conversations.control).toHaveBeenCalledTimes(1);
    expect(fixture.conversations.send).toHaveBeenCalledTimes(2);
    expect(
      monitorService
        .activity(monitor.id)
        .items.filter(({ kind }) => kind === "evaluation_deadline"),
    ).toHaveLength(1);
  },
);

it("revokes a paused evaluation and interrupts only the exact supervisor turn", async () => {
  const fixture = owner();
  const monitorService = service(fixture);
  const { monitor } = await monitorService.create({
    key: "pause-monitor",
    mandate,
  });
  fixture.settle("target", "initial", "First report");
  await monitorService.tick();
  const actor = actorOf(monitorService, monitor.id);
  monitorService.pause(monitor.id);
  expect(() =>
    monitorService.checkpoint(actor, {
      state: "needs_input",
      progress: "Too late",
      memory: "",
    }),
  ).toThrow(expect.objectContaining({ code: "evaluation_revoked" }));
  await monitorService.tick();
  expect(fixture.conversations.control).toHaveBeenCalledExactlyOnceWith(
    expect.objectContaining({
      action: "interrupt",
      conversationId: actor.conversationId,
      turnId: actor.turnId,
    }),
  );
  fixture.settle(actor.conversationId, actor.turnId, "Ended");
  await monitorService.tick();
  expect(monitorService.inspect(monitor.id)).toMatchObject({
    monitor: { state: "paused", currentId: null },
    evaluation: null,
  });
  expect(monitorService.evaluation(monitor.id, actor.evaluationId).phase).toBe(
    "revoked",
  );
  expect(fixture.conversations.send).toHaveBeenCalledTimes(1);
});

it("revokes the evaluation if paused during supervisor launch and sends no turn", async () => {
  const fixture = owner();
  const original = fixture.conversations.start;
  let release: () => void = () => {};
  const held = new Promise<void>((resolve) => {
    release = resolve;
  });
  fixture.conversations.start = vi.fn(async (input) => {
    await held;
    return original(input);
  });
  const monitorService = service(fixture);
  const { monitor } = await monitorService.create({
    key: "pause-launch",
    mandate: {
      ...mandate,
      supervisor: {
        launch: { provider: "codex", environmentId: "fixture", cwd: "." },
      },
    },
  });
  fixture.settle("target", "initial", "Available evidence");
  const running = monitorService.tick();
  try {
    await expect
      .poll(() => vi.mocked(fixture.conversations.start).mock.calls.length)
      .toBe(1);
    monitorService.pause(monitor.id);
  } finally {
    release();
    await running;
  }
  expect(monitorService.inspect(monitor.id)).toMatchObject({
    monitor: { state: "paused", currentId: null },
    evaluation: null,
  });
  expect(fixture.conversations.send).not.toHaveBeenCalled();
  expect(
    monitorService
      .activity(monitor.id)
      .items.filter((event) => event.kind === "observed"),
  ).toHaveLength(1);
});

it("keeps a pending evaluation held when its Sentinel authority disappears or changes", async () => {
  const fixture = owner();
  const start = (enforcementIdentity: string) => {
    const instance = new SupervisionService({
      directory,
      scope: "suite:project",
      conversations: fixture.conversations,
      policy: {
        enforcementIdentity,
        async authorize(request, options) {
          if (request.operation !== "supervision.evaluate") return "granted";
          if (options?.recoverApproval?.approvalId === "review")
            return "approved";
          throw new SentinelPolicyError(
            "policy_approval_required",
            "Review this evaluation.",
            {
              schema_version: 1,
              effect: "REQUIRE_APPROVAL",
              reason: "review",
              decision_id: "held",
              approval_id: "review",
            },
          );
        },
      },
    });
    open.push(instance);
    return instance;
  };
  const original = start("original");
  const { monitor } = await original.create({
    key: "evaluate-review",
    mandate: { ...mandate, watches: [], evaluateOnCreate: true },
  });
  await original.tick();
  expect(original.inspect(monitor.id).monitor.error).toContain(
    "policy_approval_required",
  );
  const unguarded = restart(original, fixture);
  await unguarded.tick();
  expect(unguarded.inspect(monitor.id).monitor.error).toContain(
    "authority_changed",
  );
  open.pop()?.close();
  const changed = start("changed");
  await changed.tick();
  expect(changed.inspect(monitor.id).monitor.error).toContain(
    "authority_changed",
  );
  expect(fixture.conversations.send).not.toHaveBeenCalled();
  open.pop()?.close();
  const restored = start("original");
  await restored.tick();
  expect(restored.inspect(monitor.id).evaluation?.phase).toBe("active");
  expect(fixture.conversations.send).toHaveBeenCalledTimes(1);
});

it("clears a pending resume review only after the owner accepts the evaluation", async () => {
  const fixture = owner();
  const resume = vi
    .fn<NonNullable<Conversations["resumeEvaluation"]>>()
    .mockRejectedValueOnce(
      new SentinelPolicyError(
        "policy_approval_required",
        "Review the restore.",
      ),
    )
    .mockImplementationOnce(async ({ operationId, conversationId }) => ({
      ...receipt(operationId, conversationId, null),
      kind: "resume",
      status: "uncertain",
    }))
    .mockImplementation(async ({ operationId, conversationId }) => ({
      ...receipt(operationId, conversationId, null),
      kind: "resume",
      status: "completed",
    }));
  fixture.conversations.resumeEvaluation = resume;
  const first = service(fixture);
  const { monitor } = await first.create({ key: "resume-review", mandate });
  fixture.settle("target", "initial", "Available evidence");
  await first.tick();
  expect(first.inspect(monitor.id).monitor.error).toContain(
    "policy_approval_required",
  );
  const recovered = restart(first, fixture);
  await recovered.tick();
  expect(recovered.inspect(monitor.id).monitor.error).toContain(
    "policy_approval_required",
  );
  expect(fixture.conversations.send).not.toHaveBeenCalled();
  await recovered.tick();
  expect(recovered.inspect(monitor.id)).toMatchObject({
    monitor: { error: null },
    evaluation: { phase: "active" },
  });
  expect(fixture.conversations.send).toHaveBeenCalledTimes(1);
  expect(
    recovered
      .activity(monitor.id)
      .items.filter((item) => item.kind === "owner_unavailable"),
  ).toHaveLength(1);
});

it("reconciles the same pending supervisor resume before sending an evaluation", async () => {
  const fixture = owner();
  const resume = vi.fn<NonNullable<Conversations["resumeEvaluation"]>>(
    async ({ operationId, conversationId }) => ({
      ...receipt(operationId, conversationId, null),
      kind: "resume",
      status: "uncertain",
    }),
  );
  fixture.conversations.resumeEvaluation = resume;
  const first = service(fixture);
  const { monitor } = await first.create({ key: "resume-worker", mandate });
  fixture.settle("target", "initial", "Available evidence");
  await first.tick();
  const evaluation = first.inspect(monitor.id).evaluation;
  expect(evaluation?.phase).toBe("sending");
  expect(fixture.conversations.send).not.toHaveBeenCalled();
  const [input] = resume.mock.calls[0] ?? [];
  expect(input).toMatchObject({
    conversationId: "supervisor",
    monitorId: monitor.id,
    evaluationId: evaluation?.id,
    revision: evaluation?.revision,
    generation: evaluation?.generation,
  });

  resume.mockImplementation(async ({ operationId, conversationId }) => ({
    ...receipt(operationId, conversationId, null),
    kind: "resume",
    status: "completed",
  }));
  const recovered = restart(first, fixture);
  await recovered.tick();
  await recovered.tick();
  expect(resume).toHaveBeenCalledTimes(2);
  expect(resume.mock.calls[1]?.[0]).toEqual(input);
  expect(fixture.conversations.send).toHaveBeenCalledTimes(1);
  expect(recovered.inspect(monitor.id).evaluation?.phase).toBe("active");
});

it.each(["conversation.start", "conversation.resume", "conversation.send"])(
  "checks a supervisor mandate again after %s authorization",
  async (operation) => {
    const fixture = owner();
    const unexpected = async () => {
      throw new Error("The conversation owner should receive no effect.");
    };
    const managedOwner: ConversationOwner = {
      routeId: "guarded-supervisor-operations",
      listTargets: unexpected,
      start: vi.fn(unexpected),
      send: vi.fn(unexpected),
      lookup: unexpected,
      capabilities: unexpected,
      delivery: unexpected,
      control: vi.fn(unexpected),
      startNative: unexpected,
      inspectNative: unexpected,
      nativeOutput: unexpected,
      stopNative: unexpected,
      inspect: unexpected,
      events: unexpected,
      result: unexpected,
      ...(operation === "conversation.resume"
        ? {
            inspectConversationResumeQuota: async () => ({
              mode: "replacement",
              observation: null,
              evidence: null,
              reason: null,
            }),
          }
        : {}),
    };
    const hold = Promise.withResolvers<void>();
    const authorize = vi.fn(async (request: GovernedOperation) => {
      if (request.operation === operation) await hold.promise;
      return "policy-decision";
    });
    const policy = { authorize };
    const conversations = await ConversationService.open({
      stateDirectory: directory,
      workspace: directory,
      owner: managedOwner,
      policy,
      scopedConversationOwner: true,
    });
    const runtime = new SupervisionService({
      directory,
      scope: "guarded-supervisor-operations",
      policy,
      conversations: {
        ...fixture.conversations,
        start: conversations.start.bind(conversations),
        send: conversations.send.bind(conversations),
        resumeEvaluation: conversations.resumeEvaluation.bind(conversations),
        inspectOperation: conversations.inspectOperation.bind(conversations),
      },
    });
    open.push(runtime);
    try {
      const { monitor } = await runtime.create({
        key: "pause-during-conversation-admission",
        mandate: {
          ...mandate,
          supervisor:
            operation === "conversation.start"
              ? {
                  launch: {
                    provider: "codex",
                    environmentId: "fixture",
                    cwd: ".",
                  },
                }
              : mandate.supervisor,
        },
      });
      fixture.settle("target", "initial", "Available evidence");
      const running = runtime.tick();
      const request = () =>
        authorize.mock.calls.find(
          ([item]) => item.operation === operation,
        )?.[0];
      try {
        await expect.poll(request).toBeDefined();
        if (operation !== "conversation.send")
          expect(request()?.context?.source).toBe("supervision");
        await runtime.applyOperatorControl({
          name: "pause",
          monitorId: monitor.id,
          key: "pause-during-owner-admission",
        });
      } finally {
        hold.resolve();
        await running;
      }
      expect(managedOwner.start).not.toHaveBeenCalled();
      expect(managedOwner.control).not.toHaveBeenCalled();
      expect(managedOwner.send).not.toHaveBeenCalled();
      expect(runtime.inspect(monitor.id)).toMatchObject({
        monitor: { state: "paused", currentId: null },
        evaluation: null,
      });
      const operationId = request()?.operationKey;
      if (!operationId) throw new Error("The policy request was missing.");
      await expect(
        conversations.inspectOperation(operationId),
      ).rejects.toMatchObject({
        code: "not_found",
      });
    } finally {
      conversations.close();
    }
  },
);

it.each(["send", "steer", "queue"] as const)(
  "rechecks the active supervisor after conversation.%s authorizes a follow-up",
  async (operation) => {
    const fixture = owner();
    const unexpected = async () => {
      throw new Error("No fresh owner dispatch was expected.");
    };
    const managedOwner: ConversationOwner = {
      routeId: "guarded-follow-up",
      listTargets: unexpected,
      start: unexpected,
      send: vi.fn(unexpected),
      lookup: unexpected,
      capabilities: unexpected,
      delivery: unexpected,
      control: vi.fn(unexpected),
      startNative: unexpected,
      inspectNative: unexpected,
      nativeOutput: unexpected,
      stopNative: unexpected,
      inspect: unexpected,
      events: unexpected,
      result: unexpected,
    };
    const held = Promise.withResolvers<GovernedOperation>();
    const release = Promise.withResolvers<void>();
    const conversations = await ConversationService.open({
      stateDirectory: directory,
      workspace: directory,
      owner: managedOwner,
      scopedConversationOwner: true,
      policy: {
        async authorize(request) {
          if (request.operation === `conversation.${operation}`) {
            held.resolve(request);
            await release.promise;
          }
          return "owner-admission";
        },
      },
    });
    const runtime = new SupervisionService({
      directory,
      scope: "follow-up-authority",
      conversations: {
        ...fixture.conversations,
        send: (input, admit) =>
          input.conversationId === "target"
            ? conversations.send(input, admit)
            : fixture.conversations.send(input, admit),
        control: conversations.control.bind(conversations),
      },
      policy: { authorize: async () => "supervisor-admission" },
    });
    open.push(runtime);
    try {
      const { monitor } = await runtime.create({
        key: "follow-up",
        mandate: { ...mandate, evaluateOnCreate: true, allowSteering: true },
      });
      await runtime.tick();
      const actor = actorOf(runtime, monitor.id);
      const message = {
        key: operation,
        conversationId: "target",
        text: "Check the result.",
      };
      const action =
        operation === "queue"
          ? runtime.queueFollowUp(actor, {
              ...message,
              kind: "queue",
              mode: "after_turn",
              turnId: "active-turn",
            })
          : operation === "steer"
            ? runtime.steer(actor, {
                ...message,
                kind: "steer",
                turnId: "active-turn",
              })
            : runtime.followUp(actor, message);
      const request = await Promise.race([
        held.promise,
        action.then(() => {
          throw new Error("The follow-up finished before owner admission.");
        }),
      ]);
      try {
        expect(request.target).toBe("target");
        await runtime.applyOperatorControl({
          name: "pause",
          monitorId: monitor.id,
          key: "pause-during-owner-admission",
        });
      } finally {
        release.resolve();
      }
      expect(await action).toMatchObject({ receipt: null });
      expect(managedOwner.send).not.toHaveBeenCalled();
      expect(managedOwner.control).not.toHaveBeenCalled();
      await expect(
        conversations.inspectOperation(request.operationKey),
      ).rejects.toMatchObject({
        code: "not_found",
      });
    } finally {
      conversations.close();
    }
  },
);

it("surfaces a supervisor turn that ended without checkpoint and runs no replacement in the background", async () => {
  const fixture = owner();
  const monitorService = service(fixture);
  const { monitor } = await monitorService.create({
    key: "needs-attention",
    mandate,
  });
  fixture.settle("target", "initial", "First report");
  await monitorService.tick();
  const actor = actorOf(monitorService, monitor.id);
  fixture.settle(
    actor.conversationId,
    actor.turnId,
    "Ordinary reply without checkpoint",
  );
  await monitorService.tick();
  await monitorService.tick();
  expect(monitorService.inspect(monitor.id).monitor).toMatchObject({
    state: "needs_input",
    error: expect.stringContaining("without a checkpoint"),
  });
  expect(fixture.conversations.send).toHaveBeenCalledTimes(1);
});

it("removes or restores exact watches without deleting evidence or widening authority", async () => {
  const fixture = owner();
  const monitorService = service(fixture);
  const { monitor } = await monitorService.create({
    key: "watch-control",
    mandate,
  });
  fixture.settle("target", "initial", "Accepted report");
  await monitorService.tick();
  const actor = actorOf(monitorService, monitor.id);
  const evidenceId = observation(monitorService, monitor.id);
  const [active] = await monitorService.watch(actor, [
    { ...observed, turnId: "later" },
  ]);
  if (!active) throw new Error("Expected a watch for the later turn");
  await expect(
    monitorService.watch(actor, [
      { ...observed, conversationId: "supervisor" },
    ]),
  ).rejects.toMatchObject({ code: "scope" });
  monitorService.unwatch(actor, [active.id]);
  fixture.settle("target", "later", "Later result");
  await monitorService.tick();
  expect(
    monitorService
      .activity(monitor.id)
      .items.filter((event) => event.kind === "observed"),
  ).toHaveLength(1);
  expect(monitorService.evidence(monitor.id, evidenceId).data).toMatchObject({
    final_text: "Accepted report",
  });
  expect(
    await monitorService.watch(actor, [{ ...observed, turnId: "later" }]),
  ).toEqual([active]);
  await monitorService.tick();
  expect(
    monitorService
      .activity(monitor.id)
      .items.filter((event) => event.kind === "observed"),
  ).toHaveLength(2);
});

it("wakes on an operator mandate and revokes the old turn when a direction is saved", async () => {
  const fixture = owner();
  const monitorService = service(fixture);
  const { monitor } = await monitorService.create({
    key: "operator-wakeup",
    mandate: { ...mandate, watches: [] },
  });
  await monitorService.tick();
  const oldActor = actorOf(monitorService, monitor.id);
  const prompt = monitorService.inspect(monitor.id).evaluation?.prompt;
  if (!prompt) throw new Error("Expected a saved provider prompt");
  const { authority } = JSON.parse(prompt.split("\n", 2)[1] ?? "") as {
    authority: string;
  };
  await expect(
    monitorService.bindProviderActor({ ...oldActor, authority }),
  ).resolves.toEqual(oldActor);
  expect(monitorService.inspect(monitor.id).watches).toEqual([]);
  monitorService.revise(monitor.id, {
    expectedRevision: 1,
    expectedGeneration: 1,
    direction: "Check the second source",
    limits: { maxEvaluations: 10 },
  });
  expect(monitorService.inspect(monitor.id).mandate).toMatchObject({
    instruction: expect.stringContaining("Check the second source"),
    limits: { maxEvaluations: 10, maxActionsPerEvaluation: 1 },
  });
  expect(() =>
    monitorService.checkpoint(oldActor, {
      state: "needs_input",
      progress: "Old direction",
      memory: "",
    }),
  ).toThrow(expect.objectContaining({ code: "evaluation_revoked" }));
  fixture.settle(oldActor.conversationId, oldActor.turnId, "Ended");
  await monitorService.tick();
  await monitorService.tick();
  expect(actorOf(monitorService, monitor.id).evaluationId).not.toBe(
    oldActor.evaluationId,
  );
  const replacement = actorOf(monitorService, monitor.id);
  await expect(
    monitorService.bindProviderActor({ ...replacement, authority }),
  ).rejects.toMatchObject({
    code: "evaluation_revoked",
  });
  expect(monitorService.inspect(monitor.id).evaluation?.prompt).toContain(
    "Check the second source",
  );
});

it.each(["pause", "turn completion", "child", "denial"] as const)(
  "fences supervised workflow authorship on %s",
  async (mode) => {
    const fixture = owner();
    const reference = {
      schema: "aixand.saved-workflow-ref/v1" as const,
      scope: "registry",
      workflowId: crypto.randomUUID(),
      revision: 3,
      digest: "a".repeat(64),
    };
    const grant = {
      reference,
      title: "Report",
      projectId: crypto.randomUUID(),
      runnerRoute: "local",
      allowRevision: true as const,
    };
    const write = vi.fn();
    const runtime = new SupervisionService({
      directory,
      scope: "suite:project",
      conversations: fixture.conversations,
      policy: {
        enforcementIdentity: "project",
        authorize: async () => "allowed",
      },
      workflowLaunch: {
        lookup: async () => null,
        dispatch: async () => null,
        async revise(_input, _grant, evidence, commit) {
          if (!commit) return null;
          const actor = actorOf(runtime, evidence.monitorId);
          if (mode === "denial")
            throw new SentinelPolicyError(
              "policy_denied",
              "Publication denied.",
            );
          if (mode === "pause")
            await runtime.applyOperatorControl({
              name: "pause",
              key: "pause",
              monitorId: actor.monitorId,
            });
          else fixture.settle(actor.conversationId, actor.turnId, "Superseded");
          await commit(write);
          throw new Error("The owner wrote an unauthorized revision.");
        },
      },
    });
    open.push(runtime);
    const { monitor } = await runtime.create({
      key: "editable",
      mandate: {
        ...mandate,
        evaluateOnCreate: true,
        workflowGrants: [grant],
        supervisor: {
          conversationId: "supervisor",
          launch: { provider: "codex", cwd: ".", environmentId: "worker" },
        },
        nesting: { maxChildren: 1, maxDepth: 1 },
      },
    });
    await runtime.tick();
    const actor = actorOf(runtime, monitor.id);
    if (mode === "child") {
      const child = await runtime.spawnChild(actor, {
        key: "child",
        mandate: {
          title: "Child",
          instruction: "Observe the report",
          watches: [observed],
          workflowGrants: [
            { workflowId: reference.workflowId, revision: reference.revision },
          ],
        },
      });
      const inherited = runtime.inspect(child.monitor.id).mandate
        .workflowGrants;
      expect(inherited).toMatchObject([{ reference }]);
      expect(inherited?.[0]).not.toHaveProperty("allowRevision");
      return;
    }
    const revision = {
      kind: "workflow_revision" as const,
      key: "edit",
      workflowId: reference.workflowId,
      expectedRevision: 3,
      title: "New report",
      workflow: { project_id: grant.projectId },
    };
    await expect(runtime.reviseWorkflow(actor, revision)).rejects.toMatchObject(
      {
        code: mode === "denial" ? "policy_denied" : "evaluation_revoked",
      },
    );
    expect(write).not.toHaveBeenCalled();
    expect(runtime.details(monitor.id).actions).toMatchObject([
      { tool: "revise_command_workflow", status: "failed" },
    ]);
  },
);

it("links a bounded child to its parent and delivers its checkpoint as scoped evidence", async () => {
  const fixture = owner();
  let runtime = service(fixture);
  const { monitor: parent } = await runtime.create({
    key: "project-supervision",
    mandate: {
      ...mandate,
      evaluateOnCreate: true,
      assignment: { kind: "project", id: "project" },
      supervisor: {
        conversationId: "supervisor",
        launch: { provider: "codex", cwd: ".", environmentId: "worker" },
      },
      nesting: { maxChildren: 1, maxDepth: 1 },
      limits: { maxEvaluations: 5, maxActionsPerEvaluation: 1 },
    },
  });
  await runtime.tick();
  const parentActor = actorOf(runtime, parent.id);
  const request = {
    key: "audit",
    mandate: {
      title: "Audit",
      instruction: "Evaluate the report",
      watches: [observed],
    },
  };
  await expect(
    runtime.spawnChild(parentActor, {
      ...request,
      mandate: { ...request.mandate, followUpTargets: ["other"] },
    }),
  ).rejects.toMatchObject({ code: "scope" });
  await expect(
    runtime.spawnChild(parentActor, {
      ...request,
      mandate: { ...request.mandate, limits: { maxEvaluations: 6 } },
    }),
  ).rejects.toMatchObject({ code: "scope" });
  const child = await runtime.spawnChild(parentActor, request);
  expect(child.parent).toMatchObject({
    parentId: parent.id,
    evaluationId: parentActor.evaluationId,
  });
  expect(runtime.childStatus(parentActor, child.monitor.id)).toMatchObject({
    parentId: parent.id,
    assignment: { kind: "project", id: "project" },
  });
  await expect(runtime.spawnChild(parentActor, request)).resolves.toMatchObject(
    {
      monitor: { id: child.monitor.id },
      replayed: true,
    },
  );
  await expect(
    runtime.spawnChild(parentActor, { ...request, key: "another" }),
  ).rejects.toMatchObject({ code: "nested_limit" });
  await expect(
    runtime.followUp(parentActor, {
      key: "over-budget",
      conversationId: "target",
      text: "Follow up",
    }),
  ).rejects.toMatchObject({ code: "action_limit" });
  runtime.checkpoint(parentActor, {
    state: "waiting",
    progress: "Waiting for the audit",
    memory: "",
  });
  fixture.settle(
    parentActor.conversationId,
    parentActor.turnId,
    "Audit assigned",
  );
  await runtime.tick();
  fixture.settle("target", "initial", "The work report");
  await runtime.tick();
  const childActor = actorOf(runtime, child.monitor.id);
  await expect(runtime.spawnChild(childActor, request)).rejects.toMatchObject({
    code: "nested_limit",
  });
  await expect(
    runtime.spawnChild(childActor, {
      ...request,
      mandate: {
        ...request.mandate,
        supervisor: { conversationId: parentActor.conversationId },
      },
    } as typeof request),
  ).rejects.toMatchObject({ name: "ZodError" });
  const reportId = observation(runtime, child.monitor.id);
  const escalation = runtime.escalate(childActor, {
    kind: "escalation",
    key: "human-approval",
    reason: "Review the supplied report.",
  });
  expect(escalation.receipt).toMatchObject({ parentMonitorId: parent.id });
  if (escalation.receipt?.kind !== "escalation")
    throw new Error("Expected an escalation receipt");
  expect(
    runtime.evidence(parent.id, escalation.receipt.evidenceId).data,
  ).toMatchObject({
    childMonitorId: child.monitor.id,
    reason: "Review the supplied report.",
  });
  expect(
    runtime.escalate(childActor, {
      kind: "escalation",
      key: "human-approval",
      reason: "Review the supplied report.",
    }),
  ).toEqual(escalation);
  runtime.checkpoint(childActor, {
    state: "completed",
    progress: "Audit passed",
    memory: "",
    evidence: [reportId],
  });
  fixture.settle(
    childActor.conversationId,
    childActor.turnId,
    "Audit complete",
  );
  runtime = restart(runtime, fixture);
  await runtime.tick();
  const childActivity = runtime
    .activity(parent.id)
    .items.find(
      (row) =>
        row.kind === "observed" &&
        row.data.status === "completed" &&
        JSON.stringify(row.data.target).includes(child.monitor.id),
    );
  expect(childActivity).toBeDefined();
  expect(
    runtime.evidence(parent.id, String(childActivity?.data.evidenceId)).data,
  ).toMatchObject({
    childMonitorId: child.monitor.id,
    progress: "Audit passed",
  });
  expect(() => runtime.evidence(parent.id, reportId)).toThrow(
    expect.objectContaining({ code: "not_found" }),
  );
});

it("rejects a retained lineage cycle without blocking another monitor", async () => {
  const fixture = owner();
  const runtime = service(fixture);
  const { monitor: parent } = await runtime.create({
    key: "cycle-parent",
    mandate: {
      ...mandate,
      watches: [],
      supervisor: {
        conversationId: "supervisor",
        launch: { provider: "codex", cwd: ".", environmentId: "worker" },
      },
      nesting: { maxChildren: 2, maxDepth: 2 },
    },
  });
  await runtime.tick();
  const parentActor = actorOf(runtime, parent.id);
  const { monitor: child } = await runtime.spawnChild(parentActor, {
    key: "cycle-child",
    mandate: { title: "Check the report", instruction: "Review the result." },
  });
  await runtime.tick();
  const childActor = actorOf(runtime, child.id);
  const db = openPrivateDatabase(directory, "supervision.sqlite3");
  try {
    // Normal admission only links a new child. Simulate a damaged retained link.
    db.prepare(
      "INSERT INTO monitor_links (child_id, parent_id, evaluation_id, digest) VALUES (?, ?, ?, ?)",
    ).run(parent.id, child.id, childActor.evaluationId, "invalid-backlink");
  } finally {
    db.close();
  }
  expect(() =>
    runtime.checkpoint(childActor, {
      state: "needs_input",
      progress: "Unexpected.",
      memory: "",
    }),
  ).toThrow(expect.objectContaining({ code: "supervision_cycle" }));
  await expect(
    runtime.spawnChild(parentActor, {
      key: "refuse-new-branch",
      mandate: { title: "Other", instruction: "Review the result." },
    }),
  ).rejects.toMatchObject({ code: "supervision_cycle" });

  const { monitor: independent } = await runtime.create({
    key: "independent-evaluation",
    mandate: {
      ...mandate,
      watches: [],
      followUpTargets: [],
      supervisor: { conversationId: "target" },
    },
  });
  await runtime.tick();
  expect(actorOf(runtime, independent.id)).toMatchObject({
    conversationId: "target",
  });
  const summaries = runtime.updates(0).monitors;
  for (const id of [parent.id, child.id]) {
    expect(summaries.find((monitor) => monitor.id === id)).toMatchObject({
      parentId: null,
      suspendedByParent: true,
      error: "The monitor parent links contain a cycle.",
    });
    expect(runtime.details(id).monitor).toMatchObject({
      suspendedByParent: true,
    });
    expect(runtime.activity(id).items).toContainEqual(
      expect.objectContaining({
        kind: "owner_unavailable",
        data: { code: "supervision_cycle" },
      }),
    );
  }
  expect(fixture.conversations.send).toHaveBeenCalledTimes(3);
  expect(fixture.conversations.control).not.toHaveBeenCalled();
});

it("invalidates a child's turn on parent pause and resume under the same durable link", async () => {
  const fixture = owner();
  const runtime = service(fixture);
  const { monitor } = await runtime.create({
    key: "pause-tree",
    mandate: {
      ...mandate,
      watches: [],
      nesting: { maxChildren: 2, maxDepth: 1 },
      supervisor: {
        conversationId: "supervisor",
        launch: { provider: "codex", cwd: ".", environmentId: "worker" },
      },
    },
  });
  await runtime.tick();
  const parent = actorOf(runtime, monitor.id);
  const child = await runtime.spawnChild(parent, {
    key: "worker",
    mandate: { title: "Worker", instruction: "Check the result" },
  });
  await runtime.tick();
  const actor = actorOf(runtime, child.monitor.id);
  runtime.pause(monitor.id);
  runtime.resume(monitor.id);
  await expect(runtime.bindEvaluationActor(actor)).rejects.toMatchObject({
    code: "evaluation_revoked",
  });
  await runtime.tick();
  expect(fixture.conversations.control).toHaveBeenCalledWith(
    expect.objectContaining({
      action: "interrupt",
      conversationId: actor.conversationId,
      turnId: actor.turnId,
    }),
  );
  runtime.cancel(monitor.id);
  expect(runtime.inspect(child.monitor.id).monitor.state).toBe("cancelled");
  expect(runtime.inspect(child.monitor.id).parent?.parentId).toBe(monitor.id);
});

it("serializes hourly wake requests, replays success and rolls back blocked changes", async () => {
  let now = 4_000_000;
  const clock = () => now;
  const fixture = owner();
  let runtime = service(fixture, undefined, undefined, clock);
  const other = service(fixture, undefined, undefined, clock);
  const { monitor } = await runtime.create({
    key: "rate",
    mandate: {
      ...mandate,
      evaluateOnCreate: true,
      limits: { maxOperatorWakesPerHour: 1 },
    },
  });
  const request = (key: string) => ({
    name: "wake" as const,
    monitorId: monitor.id,
    key,
    expectedRevision: 1,
  });
  const results = await Promise.allSettled([
    runtime.applyOperatorControl(request("a")),
    other.applyOperatorControl(request("b")),
  ]);
  expect(results.filter((r) => r.status === "fulfilled")).toHaveLength(1);
  expect(results.find((r) => r.status === "rejected")).toMatchObject({
    reason: { code: "wake_limit" },
  });
  runtime = restart(runtime, fixture, clock);
  expect(
    await runtime.applyOperatorControl(
      request(results[0]?.status === "fulfilled" ? "a" : "b"),
    ),
  ).toMatchObject({ replayed: true });
  expect(() =>
    runtime.revise(monitor.id, {
      expectedGeneration: monitor.generation,
      expectedRevision: 1,
      direction: "Check again.",
    }),
  ).toThrow(/hourly operator/);
  expect(runtime.inspect(monitor.id).monitor).toEqual(monitor);
  runtime.pause(monitor.id);
  const paused = runtime.inspect(monitor.id).monitor;
  now += 3_599_999;
  expect(() => runtime.resume(monitor.id)).toThrow(/hourly operator/);
  expect(runtime.inspect(monitor.id).monitor).toEqual(paused);
  now++;
  runtime.resume(monitor.id);
  expect(runtime.inspect(monitor.id).monitor.state).toBe("waiting");
  runtime.cancel(monitor.id);
});

it("leaves excess timers pending across restart until the hourly wake window opens", async () => {
  let now = 4_000_000;
  const clock = () => now;
  const fixture = owner();
  let runtime = service(fixture, undefined, undefined, clock);
  const { monitor } = await runtime.create({
    key: "timers",
    mandate: {
      ...mandate,
      evaluateOnCreate: false,
      watches: [
        { kind: "timer", at: now - 2 },
        { kind: "timer", at: now - 1 },
      ],
      limits: { maxTimerWakesPerHour: 1, maxOperatorWakesPerHour: 1 },
    },
  });
  const deliveries = () =>
    runtime
      .activity(monitor.id)
      .items.filter((item) => item.kind === "observed");
  await Promise.all([
    runtime.tick(),
    service(fixture, undefined, undefined, clock).tick(),
  ]);
  expect(deliveries()).toHaveLength(1);
  runtime = restart(runtime, fixture, clock);
  const scheduler = new AutomationService({
    directory,
    scope: "automation:limited",
    now: clock,
    targets: { supervision: scheduledSupervision(runtime, "fixture:monitor") },
  });
  try {
    const target = {
      kind: "supervision",
      reference: monitor.id,
      input: { expectedRevision: monitor.revision },
    };
    for (const [key, state] of [
      ["first", "admitted"],
      ["second", "failed"],
    ] as const) {
      const { id } = scheduler.create({ key, timing: { at: now - 1 }, target });
      await scheduler.tick();
      expect(scheduler.inspect(id)?.occurrences).toMatchObject([
        { state, ...(state === "failed" ? { detail: "wake_limit" } : {}) },
      ]);
    }
  } finally {
    scheduler.close();
  }
  now += 3_599_999;
  await runtime.tick();
  expect(deliveries()).toHaveLength(1);
  now++;
  await runtime.tick();
  await runtime.tick();
  expect(deliveries()).toHaveLength(2);
});

it("shares hourly wake capacity between siblings even after cancellation", async () => {
  const fixture = owner();
  const runtime = service(fixture);
  const { monitor } = await runtime.create({
    key: "tree",
    mandate: {
      ...mandate,
      watches: [],
      limits: { maxOperatorWakesPerHour: 1, maxTimerWakesPerHour: 0 },
      nesting: { maxChildren: 2, maxDepth: 1 },
      supervisor: {
        conversationId: "supervisor",
        launch: { provider: "codex", cwd: ".", environmentId: "worker" },
      },
    },
  });
  await runtime.tick();
  const parent = actorOf(runtime, monitor.id);
  const child = { title: "Audit", instruction: "Check the result" };
  await expect(
    runtime.spawnChild(parent, {
      key: "too-wide",
      mandate: { ...child, limits: { maxTimerWakesPerHour: 1 } },
    }),
  ).rejects.toMatchObject({ code: "scope" });
  const a = await runtime.spawnChild(parent, { key: "a", mandate: child });
  const b = await runtime.spawnChild(parent, { key: "b", mandate: child });
  const wake = (monitorId: string) =>
    runtime.applyOperatorControl({
      name: "wake",
      key: `wake-${monitorId}`,
      monitorId,
      expectedRevision: 1,
    });
  await wake(a.monitor.id);
  runtime.cancel(a.monitor.id);
  await expect(wake(b.monitor.id)).rejects.toMatchObject({
    code: "wake_limit",
  });
  runtime.pause(b.monitor.id);
  runtime.pause(monitor.id);
  const before = runtime.inspect(b.monitor.id).monitor;
  expect(() => runtime.resume(b.monitor.id)).toThrow(
    expect.objectContaining({ code: "authority_revoked" }),
  );
  expect(runtime.inspect(b.monitor.id).monitor).toEqual(before);
});

it("charges child evaluations to the parent's shared budget", async () => {
  const fixture = owner();
  const runtime = service(fixture);
  const { monitor } = await runtime.create({
    key: "shared-evaluations",
    mandate: {
      ...mandate,
      watches: [],
      limits: { maxEvaluations: 2 },
      nesting: { maxChildren: 2, maxDepth: 1 },
      supervisor: {
        conversationId: "supervisor",
        launch: { provider: "codex", cwd: ".", environmentId: "worker" },
      },
    },
  });
  await runtime.tick();
  const parent = actorOf(runtime, monitor.id);
  const childRequest = { title: "Audit", instruction: "Check the result" };
  const a = await runtime.spawnChild(parent, {
    key: "first",
    mandate: childRequest,
  });
  const b = await runtime.spawnChild(parent, {
    key: "second",
    mandate: childRequest,
  });
  await runtime.tick();
  const children = [a.monitor.id, b.monitor.id].map(
    (id) => runtime.inspect(id).monitor,
  );
  expect(children.map(({ evaluations }) => evaluations).sort()).toEqual([0, 1]);
  expect(children.find(({ evaluations }) => !evaluations)?.state).toBe(
    "needs_input",
  );
  expect(fixture.conversations.start).toHaveBeenCalledTimes(1);
});

it("journals a steering action against the authorized exact target turn", async () => {
  const fixture = owner();
  let runtime = service(fixture);
  const { monitor } = await runtime.create({
    key: "steer-test",
    mandate: { ...mandate, allowSteering: true, watches: [] },
  });
  await runtime.tick();
  const actor = actorOf(runtime, monitor.id);
  const intent = {
    kind: "steer",
    key: "redirect",
    conversationId: "target",
    turnId: "existing",
    text: "Use a smaller scope.",
  } as const;
  await expect(
    runtime.steer(actor, { ...intent, conversationId: "unassigned" }),
  ).rejects.toMatchObject({ code: "scope" });
  const action = await runtime.steer(actor, intent);
  expect(action.receipt).toMatchObject({ kind: "steer", status: "completed" });
  expect(fixture.conversations.control).toHaveBeenCalledWith(
    {
      action: "steer",
      operationId: action.id,
      conversationId: "target",
      turnId: "existing",
      text: intent.text,
    },
    undefined,
    expect.any(Function),
    undefined,
    actor.conversationId,
    {
      monitorId: monitor.id,
      evaluationId: actor.evaluationId,
      revision: monitor.revision,
      generation: monitor.generation,
      supervisorTurnId: actor.turnId,
    },
  );
  runtime = restart(runtime, fixture);
  await expect(runtime.steer(actor, intent)).resolves.toEqual(action);
  await expect(
    runtime.steer(actor, { ...intent, turnId: "later" }),
  ).rejects.toMatchObject({ code: "conflict" });
  expect(fixture.conversations.control).toHaveBeenCalledTimes(1);
  expect(runtime.inspect(monitor.id).watches).toContainEqual(
    expect.objectContaining({
      target: {
        kind: "conversation_turn",
        conversationId: "target",
        turnId: "existing",
      },
    }),
  );
});

it.each(["matching", "another-scope", "another-dataset", "another-mailbox"])(
  "binds an inbox read racing a lost Carrier reply to the exact dispatch (%s)",
  async (key) => {
    const fixture = owner();
    const target = {
      dataset: "inbox-instance",
      mailbox: "user",
      recipient: "suite/test/user",
    };
    let operationId = "";
    const sender = new SupervisionService({
      directory,
      scope: "suite:project",
      conversations: fixture.conversations,
      humanEscalation: {
        lookup: async () => null,
        publish: async (input) => {
          operationId = input.operationId;
          throw new SupervisionError("connection_lost", "Lost publish reply");
        },
      },
    });
    open.push(sender);
    const { monitor, watches } = await sender.create({
      key: "scheduled-escalation",
      mandate: {
        ...mandate,
        humanEscalation: target,
        watches: [{ kind: "timer", at: 1 }],
      },
    });
    await sender.tick();
    const reason = "Please review.";
    await expect(
      sender.escalateHuman(actorOf(sender, monitor.id), {
        kind: "human_escalation",
        key: "escalate",
        reason,
      }),
    ).rejects.toMatchObject({ code: "connection_lost" });
    const content = JSON.stringify({
      schema: "aixand.carrier",
      version: 1,
      kind: "agent.question",
      title: "Supervisor requests attention",
      body: reason,
      run_id: monitor.id,
    });
    const message = {
      sender: target.recipient,
      content,
      supervisionOperationId: operationId,
    };
    const scope = key === "another-scope" ? "suite:other" : "suite:project";
    const instance = key === "another-dataset" ? "other" : target.dataset;
    const mailbox = key === "another-mailbox" ? "other" : target.mailbox;
    const reader = service(fixture, scope, {
      carrier: {
        observations: async () => ({
          instance,
          cursor: 5,
          messages: [
            { ...message, id: 1 },
            { ...message, id: 2, sender: "other" },
            { ...message, id: 3, content: "not the original" },
            { ...message, id: 4, supervisionOperationId: undefined },
            {
              ...message,
              id: 5,
              supervisionOperationId: `supervision:${"a".repeat(64)}`,
            },
          ],
        }),
      },
    });
    const watcher = await reader.create({
      key,
      mandate: {
        ...mandate,
        supervisor: { conversationId: "new-supervisor" },
        watches: [{ kind: "carrier_inbox", mailbox, includeExisting: true }],
      },
    });
    await reader.tick();
    const db = openPrivateDatabase(directory, "supervision.sqlite3");
    try {
      expect(
        db.prepare("SELECT COUNT(*) FROM human_deliveries").pluck().get(),
      ).toBe(0);
      const rows = db
        .prepare(`SELECT o.data, o.automation_origin as origin,e.automation_origin as evaluation
        FROM observations o JOIN evaluations e ON e.id=o.evaluation_id
        WHERE o.monitor_id=? AND o.outcome='received' ORDER BY o.sequence`)
        .all(watcher.monitor.id) as {
        data: string;
        origin: string | null;
        evaluation: string | null;
      }[];
      expect(rows).toHaveLength(5);
      expect(
        rows.every((row) => !row.data.includes("supervisionOperationId")),
      ).toBe(true);
      expect(rows.slice(1).every((row) => row.origin === null)).toBe(true);
      if (key === "matching") {
        expect(JSON.parse(rows[0]?.origin ?? "null")).toMatchObject({
          scheduleId: watches[0]?.scheduleId,
        });
        expect(rows[0]?.evaluation).toEqual(rows[0]?.origin);
      } else expect(rows[0]).toMatchObject({ origin: null, evaluation: null });
    } finally {
      db.close();
    }
  },
);

it("reconciles human escalation through the pinned delivery owner after losing the reply", async () => {
  const fixture = owner();
  const humanEscalation = {
    dataset: "carrier-dataset",
    mailbox: "user",
    recipient: "suite/local/user",
  };
  let saved: Awaited<ReturnType<HumanEscalationOwner["lookup"]>>;
  const publish = vi.fn<HumanEscalationOwner["publish"]>(
    async ({ operationId }) => {
      saved = {
        kind: "human_escalation",
        operationId,
        status: "completed",
        messageId: 52,
      };
      throw new SupervisionError(
        "connection_lost",
        "Dropped the Carrier acceptance reply",
      );
    },
  );
  const options = {
    directory,
    scope: "suite:project",
    conversations: fixture.conversations,
    humanEscalation: {
      publish,
      lookup: vi.fn<HumanEscalationOwner["lookup"]>(async () => saved ?? null),
    },
  };
  const first = new SupervisionService(options);
  open.push(first);
  const { monitor } = await first.create({
    key: "human-escalation",
    mandate: { ...mandate, humanEscalation, watches: [] },
  });
  await first.tick();
  const actor = actorOf(first, monitor.id);
  const value = {
    kind: "human_escalation",
    key: "approval",
    reason: "Approve the remaining step.",
  } as const;
  await expect(first.escalateHuman(actor, value)).rejects.toMatchObject({
    code: "connection_lost",
  });
  const second = new SupervisionService(options);
  open.push(second);
  await second.tick();
  const retried = await second.escalateHuman(actor, value);
  expect(retried.receipt).toMatchObject({ messageId: 52, status: "completed" });
  expect(publish).toHaveBeenCalledOnce();
  expect(publish).toHaveBeenCalledWith(
    expect.objectContaining({ target: humanEscalation, monitorId: monitor.id }),
    expect.any(Function),
  );
});

it.skipIf(!sentinelPython)(
  "authorizes a Carrier credential reference before sending it to an origin",
  async () => {
    if (!sentinelPython)
      throw new Error("Configure the Sentinel fixture interpreter.");
    const sentinel = await startSentinel(directory);
    const token = "carrier-only-fixture-token";
    const first = vi.fn();
    const alternate = vi.fn();
    const fixtures = [first, alternate].map((record) =>
      createServer((request, response) => {
        record(request.headers.authorization);
        response.setHeader("content-type", "application/json");
        response.end(JSON.stringify({ features: ["exact_fallback"] }));
      }),
    );
    try {
      const [allowedOrigin, unapprovedOrigin] = await Promise.all(
        fixtures.map(async (api) => {
          api.listen(0, "127.0.0.1");
          await once(api, "listening");
          const address = api.address();
          if (!address || typeof address === "string")
            throw new Error("Carrier fixture has no port.");
          return `http://127.0.0.1:${address.port}`;
        }),
      );
      if (!allowedOrigin || !unapprovedOrigin)
        throw new Error("Missing fixture origins.");
      execFileSync(sentinelPython, [
        "-c",
        `
import sys
from sentinel import Sentinel

sentinel = Sentinel(sys.argv[1])
policy = sentinel.save_draft({
    "schema_version": 1,
    "id": "review-carrier-credential",
    "scope": {"type": "project", "id": "fixture-project"},
    "operation": "supervision.carrier_credential_use",
    "rules": [{
        "id": "private-carrier-probe",
        "effect": "ALLOW",
        "reason": "Allow a capability read at the selected Carrier",
        "when": {"all": [
            {"field": "context.carrier_origin", "op": "eq", "value": sys.argv[2]},
            {"field": "context.credential_use", "op": "eq", "value": "capabilities"},
            {"field": "context.credential_ref", "op": "eq", "value": "escalation-mailbox"},
        ]},
    }, {
        "id": "decide-before-monitor-revocation", "effect": "ALLOW",
        "reason": "Allow this exact fixture delivery at the selected Carrier.",
        "guard": {"field": "context.credential_use", "op": "eq", "value": "send_primary"},
        "when": {"all": [
            {"field": "context.carrier_origin", "op": "eq", "value": sys.argv[2]},
            {"field": "context.operation_id", "op": "eq", "value": "revoke-after-credential"},
        ]},
    }],
})
sentinel.publish("review-carrier-credential", expected_generation=policy["draft_generation"])
`,
        join(directory, "sentinel.sqlite3"),
        allowedOrigin,
      ]);
      const realPolicy = new SentinelPolicy({
        url: sentinel.url,
        token: sentinel.client,
        project: "fixture-project",
        actor: "fixture-actor",
      });
      const requests: GovernedOperation[] = [];
      let active = true;
      const policy = {
        enforcementIdentity: realPolicy.enforcementIdentity,
        async authorize(request: GovernedOperation) {
          requests.push(request);
          const allowed = await realPolicy.authorize(request);
          if (request.context?.operation_id === "revoke-after-credential")
            active = false;
          return allowed;
        },
      };
      const config = join(directory, "carrier-secret.json");
      vi.stubEnv(
        "CONDUCTOR_SUPERVISION_CARRIER_CREDENTIAL_REF",
        "escalation-mailbox",
      );
      const openCarrier = async (url: string) => {
        await writeFile(
          config,
          JSON.stringify({
            url,
            token,
            sender: "supervisor-mailbox",
            recipients: ["recipient"],
          }),
          { mode: 0o600 },
        );
        const owner = openCarrierHumanEscalation(config, {
          policy,
          scope: "supervision:secret-fixture",
        });
        if (!owner) throw new Error("Carrier fixture is unavailable.");
        return owner;
      };
      await expect(
        (await openCarrier(unapprovedOrigin)).check(),
      ).rejects.toMatchObject({
        code: "policy_denied",
      });
      expect(alternate).not.toHaveBeenCalled();
      const permitted = await openCarrier(allowedOrigin);
      const target = permitted.targets[0];
      if (!target)
        throw new Error("Carrier fixture has no authorized recipient.");
      await expect(
        permitted.owner.publish({
          operationId: "unapproved-write",
          monitorId: "fixture-monitor",
          target,
          reason: "A private escalation",
        }),
      ).rejects.toMatchObject({ code: "policy_denied" });
      await expect(
        permitted.owner.publish(
          {
            operationId: "revoke-after-credential",
            monitorId: "fixture-monitor",
            target,
            reason: "A private escalation",
          },
          () => active,
        ),
      ).rejects.toMatchObject({ code: "authority_revoked" });
      expect(first).not.toHaveBeenCalled();
      await expect(permitted.check()).resolves.toBeUndefined();
      expect(first).toHaveBeenCalledExactlyOnceWith(`Bearer ${token}`);
      expect(JSON.stringify(requests)).not.toContain(token);
      expect(JSON.stringify(requests)).not.toContain("A private escalation");
    } finally {
      vi.unstubAllEnvs();
      await Promise.all(
        fixtures.map(
          (api) => new Promise<void>((resolve) => api.close(() => resolve())),
        ),
      );
      await sentinel.close();
    }
  },
  20_000,
);

it.skipIf(!carrierPython || !sentinelPython)(
  "retains exact Carrier acknowledgments and recovers one independently reviewed fallback across restart",
  async () => {
    if (!carrierPython || !sentinelPython)
      throw new Error(
        "Configure the Carrier and Sentinel fixture interpreters.",
      );
    const sentinel = await startSentinel(directory);
    const carrierPolicyToken = join(directory, "carrier-policy.token");
    execFileSync(sentinelPython, [
      "-c",
      `
import os
import sys
from sentinel import Sentinel
sentinel = Sentinel(sys.argv[1])
project = "fixture-carrier-project"
actor = "fixture-carrier-owner"
credential = sentinel.issue_credential(project, actor, "client")
fd = os.open(sys.argv[2], os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
with os.fdopen(fd, "w", encoding="ascii") as token_file:
    token_file.write(credential["token"])
for operation, field, mailbox in (
    ("carrier.message.send", "sender", "incident-source"),
    ("carrier.message.fallback", "sender", "incident-source"),
    ("carrier.message.ack", "recipient", "incident-operator"),
    ("carrier.message.delivery_status", "mailbox", "incident-source"),
    ("carrier.message.read_inbox", "mailbox", "incident-backup"),
):
    policy = sentinel.save_draft({
        "schema_version": 1, "id": "fixture-" + operation, "operation": operation,
        "scope": {"type": "project", "id": project},
        "rules": [{"id": "allow-fixture-owner", "effect": "ALLOW", "reason": "Allow this test mailbox route.",
            "when": {"field": "context." + field, "op": "eq", "value": mailbox}}],
    }, expected_generation=0)
    sentinel.publish("fixture-" + operation, expected_generation=policy["draft_generation"])
`,
      join(directory, "sentinel.sqlite3"),
      carrierPolicyToken,
    ]);
    const carrier = spawn(
      carrierPython,
      [
        fileURLToPath(
          new URL("./fixtures/carrier-incident-host.py", import.meta.url),
        ),
        directory,
      ],
      {
        stdio: ["pipe", "pipe", "inherit"],
        env: {
          ...process.env,
          CARRIER_SENTINEL_URL: sentinel.url,
          CARRIER_SENTINEL_TOKEN_FILE: carrierPolicyToken,
          CARRIER_SENTINEL_ACTOR: "fixture-carrier-owner",
          CARRIER_SENTINEL_PROJECT: "fixture-carrier-project",
          CARRIER_SENTINEL_OWNER: "conductor-carrier-fixture",
          CARRIER_SENTINEL_READ_ACCESS: "1",
          ...(process.env.CONDUCTOR_CARRIER_FIXTURE_SOURCE
            ? { PYTHONPATH: process.env.CONDUCTOR_CARRIER_FIXTURE_SOURCE }
            : {}),
        },
      },
    );
    const closed = once(carrier, "close");
    const lines = createInterface({ input: carrier.stdout });
    const policyConfig = {
      url: sentinel.url,
      token: sentinel.client,
      project: "fixture-project",
      actor: "fixture-actor",
    };
    const fixture = owner();
    const cleanups: (() => void)[] = [];
    let now = Date.now();
    try {
      execFileSync(sentinelPython, [
        "-c",
        `
import sys
from sentinel import Sentinel
sentinel = Sentinel(sys.argv[1])
draft = sentinel.save_draft({
    "schema_version": 1, "id": "fixture-human-escalation-wake",
    "scope": {"type": "project", "id": "fixture-project"},
    "operation": "supervision.wake",
    "rules": [{"id": "allow-local-wake", "effect": "ALLOW", "reason": "Allow the isolated escalation wake.",
        "when": {"field": "resource_id", "op": "exists"}}],
}, expected_generation=0)
sentinel.publish("fixture-human-escalation-wake", expected_generation=draft["draft_generation"])
`,
        join(directory, "sentinel.sqlite3"),
      ]);
      const expected = await lines[Symbol.asyncIterator]().next();
      if (expected.done)
        throw new Error("Carrier exited before becoming ready.");
      const carrierURL = expected.value;
      const credentials = async (name: string) =>
        JSON.parse(await readFile(join(directory, `${name}.json`), "utf8")) as {
          address: string;
          token: string;
        };
      const source = await credentials("incident-source");
      const primary = await credentials("incident-operator");
      const backup = await credentials("incident-backup");
      const file = join(directory, "human-escalation.json");
      await writeFile(
        file,
        JSON.stringify({
          url: carrierURL,
          sender: source.address,
          token: source.token,
          recipients: [primary.address, backup.address],
        }),
        { mode: 0o600 },
      );
      const configured = openCarrierHumanEscalation(file);
      if (!configured?.owner.acknowledgment)
        throw new Error("Expected exact Carrier acknowledgment support.");
      await configured.check();
      const [humanEscalation, fallback] = configured.targets;
      if (!humanEscalation || !fallback)
        throw new Error("Expected both escalation targets.");
      const plan = {
        ...mandate,
        watches: [],
        evaluateOnCreate: false,
        humanEscalation,
        humanEscalationFallback: { target: fallback, acknowledgmentSeconds: 1 },
      };
      const supervision = (
        policy: SentinelPolicy,
        humanOwner = configured.owner,
      ) => {
        const runtime = new SupervisionService({
          directory,
          scope: "work:human-escalation",
          now: () => now,
          conversations: fixture.conversations,
          humanEscalation: humanOwner,
          policy,
        });
        open.push(runtime);
        return runtime;
      };
      let dropPrimary = true;
      const publishPrimary = vi.fn<typeof configured.owner.publish>(
        async (delivery, admit) => {
          const receipt = await configured.owner.publish(delivery, admit);
          if (delivery.reason === "Private primary evidence" && dropPrimary) {
            dropPrimary = false;
            throw new SupervisionError(
              "connection_lost",
              "The Carrier reply was lost after storing the primary delivery.",
            );
          }
          return receipt;
        },
      );
      let runtime = supervision(new SentinelPolicy(policyConfig), {
        ...configured.owner,
        publish: publishPrimary,
      });
      const noAck = await runtime.create({
        key: "needs-fallback",
        mandate: plan,
      });
      const confirmed = await runtime.create({
        key: "already-acknowledged",
        mandate: {
          ...plan,
          supervisor: { conversationId: "new-supervisor" },
        },
      });
      const watch = (monitor: typeof noAck.monitor) => ({
        kind: "supervision",
        reference: monitor.id,
        input: { expectedRevision: monitor.revision },
      });
      const openScheduler = (
        service: SupervisionService,
        operations?: OperationManagement,
      ) =>
        new AutomationService({
          directory,
          scope: "automation:human-escalation",
          now: () => now,
          pollMs: 1,
          targets: {
            supervision: scheduledSupervision(service, "fixture:monitor"),
          },
          sources: operations
            ? { "conductor-operation": operationEventSource(operations) }
            : {},
        });
      const initialScheduler = openScheduler(runtime);
      const fallbackSchedule = initialScheduler.create({
        key: "schedule-fallback",
        target: watch(noAck.monitor),
        timing: { at: now },
      });
      const ackSchedule = initialScheduler.create({
        key: "schedule-acknowledgment",
        target: watch(confirmed.monitor),
        timing: { at: now },
      });
      try {
        await initialScheduler.tick();
        for (const schedule of [fallbackSchedule, ackSchedule])
          expect(
            initialScheduler.inspect(schedule.id)?.occurrences[0],
          ).toMatchObject({ state: "admitted" });
      } finally {
        initialScheduler.close();
      }
      await runtime.tick();
      const escalate = (monitorId: string, reason: string) =>
        runtime.escalateHuman(actorOf(runtime, monitorId), {
          key: "human-approval",
          reason,
          kind: "human_escalation",
        });
      const acknowledged = await escalate(
        confirmed.monitor.id,
        "Reviewed by primary reviewer",
      );
      await expect(
        escalate(noAck.monitor.id, "Private primary evidence"),
      ).rejects.toMatchObject({ code: "connection_lost" });
      open.splice(open.indexOf(runtime), 1);
      runtime.close();
      runtime = supervision(new SentinelPolicy(policyConfig));
      const waiting = await escalate(
        noAck.monitor.id,
        "Private primary evidence",
      );
      expect(publishPrimary).toHaveBeenCalledTimes(2);
      if (
        acknowledged.receipt?.kind !== "human_escalation" ||
        waiting.receipt?.kind !== "human_escalation"
      )
        throw new Error("Expected retained human escalation receipts.");
      const requestCarrier = (path: string, token: string, body?: object) =>
        fetch(`${carrierURL}${path}`, {
          method: body ? "POST" : "GET",
          headers: {
            authorization: `Bearer ${token}`,
            ...(body ? { "content-type": "application/json" } : {}),
          },
          body: body ? JSON.stringify(body) : undefined,
        });
      const capabilities = await requestCarrier("/capabilities", source.token);
      expect(await capabilities.json()).toMatchObject({
        features: expect.arrayContaining(["sentinel_mailbox_read_access"]),
      });
      const sentHistory = await requestCarrier("/sent", source.token);
      expect(sentHistory.status).toBe(403);
      expect(await sentHistory.json()).toMatchObject({
        detail: {
          code: "policy_denied",
          operation: "carrier.message.read_sent",
        },
      });
      expect(
        (
          await requestCarrier("/ack", primary.token, {
            message_id: acknowledged.receipt.messageId,
          })
        ).status,
      ).toBe(200);
      now = Math.max(now, Date.now()) + 5_100;
      await runtime.tick();
      expect(
        await runtime.readAction(confirmed.monitor.id, acknowledged.id),
      ).toMatchObject({
        acknowledgment: {
          status: "acknowledged",
          acknowledgedAt: expect.any(Number),
          fallbackMessageId: null,
        },
      });
      const pending = await runtime.readAction(noAck.monitor.id, waiting.id);
      expect(pending).toMatchObject({
        acknowledgment: { status: "waiting", approvalId: expect.any(String) },
      });
      const review =
        "acknowledgment" in pending ? pending.acknowledgment : null;
      if (
        !review ||
        typeof review !== "object" ||
        !("approvalId" in review) ||
        typeof review.approvalId !== "string" ||
        !review.approvalId ||
        !("deadlineAt" in review) ||
        typeof review.deadlineAt !== "number" ||
        !review.deadlineAt
      )
        throw new Error(
          "Expected the distinct fallback review and its deadline.",
        );
      const { deadlineAt } = review;
      const headers = { authorization: `Bearer ${sentinel.operator}` };
      const url = `${sentinel.url}/v1/approvals/${review.approvalId}`;
      const approval = await (await fetch(url, { headers })).json();
      expect(approval.request).toMatchObject({
        operation: "supervision.human_escalation_fallback",
        parameters: {
          primary_message_id: waiting.receipt.messageId,
          fallback_recipient: backup.address,
          acknowledgment_deadline: review.deadlineAt,
        },
      });
      expect(
        await (await requestCarrier("/receive", backup.token)).json(),
      ).toMatchObject({ messages: [] });
      expect(
        (
          await fetch(`${url}/review`, {
            method: "POST",
            headers: { ...headers, "content-type": "application/json" },
            body: JSON.stringify({ resolution: "approved" }),
          })
        ).status,
      ).toBe(200);
      await vi.waitFor(
        () => expect(Date.now()).toBeGreaterThanOrEqual(deadlineAt),
        { timeout: 2_000 },
      );
      const acknowledgment = configured.owner.acknowledgment;
      const publishFallback = vi.fn<typeof acknowledgment.publishFallback>(
        async (delivery, admit) => {
          await acknowledgment.publishFallback(delivery, admit);
          throw new Error(
            "The Carrier reply was lost after storing the fallback",
          );
        },
      );
      const loss = supervision(new SentinelPolicy(policyConfig), {
        ...configured.owner,
        acknowledgment: { ...acknowledgment, publishFallback },
      });
      now += 5_100;
      await loss.tick();
      expect(publishFallback).toHaveBeenCalledOnce();
      open.splice(open.indexOf(loss), 1);
      loss.close();
      const recovered = supervision(new SentinelPolicy(policyConfig));
      await recovered.applyOperatorControl({
        name: "pause",
        key: "pause-ack",
        monitorId: noAck.monitor.id,
      });
      now += 5_100;
      await recovered.tick();
      const inbox = await (
        await requestCarrier("/receive", backup.token)
      ).json();
      expect(inbox.messages).toHaveLength(1);
      expect(inbox.messages[0].content).not.toContain(
        "Private primary evidence",
      );
      expect(
        await recovered.readAction(noAck.monitor.id, waiting.id),
      ).toMatchObject({
        acknowledgment: {
          status: "fallback_sent",
          fallbackMessageId: inbox.messages[0].id,
          policyDecisionId: expect.any(String),
          approvalId: null,
        },
      });
      now += 5_100;
      await recovered.tick();
      expect(
        (await (await requestCarrier("/receive", backup.token)).json())
          .messages,
      ).toHaveLength(1);
      const operations = new OperationManagement({
        directory,
        scope: "operations:human-escalation",
        sources: [supervisionOperations(recovered)],
      });
      cleanups.push(() => operations.close());
      const view = operations
        .list({ kind: "supervision" })
        .operations.find(
          (item) => item.key === `human-delivery:${waiting.id}:fallback`,
        );
      if (!view) throw new Error("Expected the exact fallback operation.");
      expect(await operations.inspect(view.id)).toMatchObject({
        phase: "completed",
        ownerState: "stored",
        canCancel: false,
        externalId: String(inbox.messages[0].id),
        eventLineage: [fallbackSchedule.id],
      });
      const ack = operations
        .list({ kind: "supervision" })
        .operations.find(
          (item) => item.key === `human-delivery:${acknowledged.id}`,
        );
      if (!ack) throw new Error("Expected the acknowledged operation.");
      expect(await operations.inspect(ack.id)).toMatchObject({
        ownerState: "acknowledged",
        eventLineage: [ackSchedule.id],
      });
      const primaryView = operations
        .list({ kind: "supervision" })
        .operations.find((item) => item.key === `human-delivery:${waiting.id}`);
      expect(primaryView).toMatchObject({
        ownerState: "stored",
        externalId: String(waiting.receipt.messageId),
        eventLineage: [fallbackSchedule.id],
      });
      expect(
        JSON.stringify(operations.list({ kind: "supervision" })),
      ).not.toContain("Private primary evidence");
      const scheduler = openScheduler(recovered, operations);
      cleanups.push(() => scheduler.close());
      const event = {
        source: { kind: "conductor-operation", reference: view.id },
      };
      scheduler.revise({
        id: fallbackSchedule.id,
        expectedRevision: fallbackSchedule.revision,
        timing: null,
        event,
      });
      const independent = scheduler.create({
        key: "independent-review",
        target: watch(confirmed.monitor),
        event,
      });
      await scheduler.tick();
      expect(
        scheduler
          .inspect(fallbackSchedule.id)
          ?.occurrences.find(({ event }) => event),
      ).toMatchObject({
        state: "skipped",
        receipt: { reason: "event_feedback_loop" },
        event: { lineage: [fallbackSchedule.id] },
      });
      expect(scheduler.inspect(independent.id)?.occurrences[0]).toMatchObject({
        state: "admitted",
      });
      const legacy = openPrivateDatabase(directory, "supervision.sqlite3");
      try {
        legacy.exec(
          "DROP TABLE human_deliveries; DELETE FROM operation_feed WHERE kind = 'human-delivery';",
        );
      } finally {
        legacy.close();
      }
      const upgraded = supervision(new SentinelPolicy(policyConfig));
      expect(upgraded.humanDeliveryStatus(view.key).delivery).toMatchObject({
        primaryId: primaryView?.key,
        messageId: inbox.messages[0].id,
        automationOrigin: { lineage: [fallbackSchedule.id] },
      });
      expect(upgraded.humanDeliveryStatus(ack.key).delivery).toMatchObject({
        acknowledgedAt: expect.any(Number),
        automationOrigin: { lineage: [ackSchedule.id] },
      });
    } finally {
      for (const cleanup of cleanups.reverse()) cleanup();
      lines.close();
      carrier.stdin.end();
      await closed;
      await sentinel.close();
    }
  },
  process.platform === "win32" ? 145_000 : 55_000,
);

it.each(["current", "migrated"] as const)(
  "retains the %s workflow watch through an externally resumed Runner job",
  async (version) => {
    const fixture = owner();
    const watch = {
      kind: "workflow_job",
      jobId: "JOB-retained",
      key: "workflow",
    } as const;
    let state = "queued";
    let sequence = 9;
    const owners = {
      workflows: {
        status: async () => ({ reference: { jobId: watch.jobId } }),
        result: async () => ({
          id: watch.jobId,
          state,
          status_sequence: sequence,
        }),
      },
    };
    const supervisor = service(fixture, undefined, owners);
    const { monitor } = await supervisor.create({
      key: "follow-runner-outcome",
      mandate: { ...mandate, watches: [watch, { ...watch, afterSequence: 3 }] },
    });
    const { monitor: removed } = await supervisor.create({
      key: "removed-runner-watch",
      mandate: {
        ...mandate,
        supervisor: { conversationId: "new-supervisor" },
        watches: [watch],
      },
    });
    const observations = (runtime: SupervisionService, id: string) =>
      runtime.activity(id).items.filter(({ kind }) => kind === "observed");
    await supervisor.tick();
    expect(supervisor.inspect(monitor.id).evaluation).toBeNull();
    state = "uncertain";
    sequence = 10;
    await supervisor.tick();
    expect(observations(supervisor, monitor.id)).toHaveLength(1);
    expect(
      supervisor.inspect(monitor.id).watches.every(({ active }) => active),
    ).toBe(true);
    const actor = actorOf(supervisor, monitor.id);
    const removedActor = actorOf(supervisor, removed.id);
    supervisor.checkpoint(actor, {
      state: "waiting",
      progress: "Waiting for Runner reconciliation.",
      memory: "",
    });
    supervisor.unwatch(
      removedActor,
      supervisor.inspect(removed.id).watches.map(({ id }) => id),
    );
    supervisor.checkpoint(removedActor, {
      state: "needs_input",
      progress: "Watch removed.",
      memory: "",
    });
    fixture.settle(actor.conversationId, actor.turnId, "Waiting.");
    fixture.settle(
      removedActor.conversationId,
      removedActor.turnId,
      "Watch removed.",
    );
    await supervisor.tick();
    expect(supervisor.inspect(monitor.id).monitor.state).toBe("waiting");

    open.pop()?.close();
    if (version === "migrated") {
      const db = openPrivateDatabase(directory, "supervision.sqlite3");
      db.exec(
        `${removeMonitorOrigins} UPDATE watches SET active = 0, cursor = NULL; UPDATE observations SET source_key = 'once'; DROP INDEX observations_by_monitor_source; PRAGMA user_version = 7;`,
      );
      db.close();
    }
    const reopened = service(fixture, undefined, owners);
    expect(reopened.inspect(monitor.id).watches).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          active: true,
          cursor: { dataset: watch.jobId, position: 10 },
        }),
      ]),
    );
    expect(reopened.inspect(removed.id).watches[0]?.active).toBe(false);
    await reopened.tick();
    expect(observations(reopened, monitor.id)).toHaveLength(1);
    const uncertainty = observations(reopened, monitor.id)[0];
    expect(
      reopened.evidence(monitor.id, String(uncertainty?.data.evidenceId))
        .sourceKey,
    ).toBe(JSON.stringify(["workflow_job", watch.key, watch.jobId, 10]));
    state = "queued";
    sequence = 11;
    await reopened.tick();
    expect(reopened.inspect(monitor.id).evaluation).toBeNull();
    state = "completed";
    sequence = 12;
    const peer = service(fixture, undefined, owners);
    await Promise.all([reopened.tick(), peer.tick()]);
    const evidence = observations(reopened, monitor.id);
    expect(evidence.map(({ data }) => data.status)).toEqual([
      "uncertain",
      "completed",
    ]);
    expect(observations(reopened, removed.id)).toHaveLength(1);
    expect(reopened.inspect(monitor.id).monitor.evaluations).toBe(2);
    expect(
      reopened.inspect(monitor.id).watches.every(({ active }) => !active),
    ).toBe(true);
    expect(
      reopened.evidence(monitor.id, String(evidence[1]?.data.evidenceId)).data,
    ).toMatchObject({
      id: watch.jobId,
      status_sequence: 12,
      state: "completed",
    });
  },
);

it.skipIf(!sentinelPython)(
  "shares workflow intervention limits across monitors and preserves the original position on retry",
  async () => {
    const fixture = owner();
    const sentinel = await startSentinel(directory);
    try {
      const watch = {
        kind: "workflow_job",
        jobId: "JOB-exact",
        key: "workflow",
      } as const;
      let available = false;
      const dispatch = vi.fn<WorkflowInterventionOwner["dispatch"]>(
        async (input) => {
          if (!available)
            throw new SupervisionError(
              "unavailable",
              "The owner did not accept the request.",
            );
          return {
            control: {
              operation_id: input.operationId,
              job_id: input.jobId,
              submission_key: "owner-key",
              action: input.action,
              expected_attempt_id: input.expectedAttemptId ?? null,
            },
            state: "running",
            attempt_id: "active-attempt",
            held: true,
            cancel_requested: false,
            status_sequence: 2,
            error: null,
          };
        },
      );
      const options = {
        directory,
        scope: "governed-project",
        conversations: fixture.conversations,
        workflowIntervention: { dispatch, lookup: async () => null },
        observationOwners: {
          workflows: {
            status: async () => ({ reference: { jobId: watch.jobId } }),
            result: async () => ({
              id: watch.jobId,
              state: "running",
              status_sequence: 1,
            }),
          },
        },
        policy: new SentinelPolicy({
          url: sentinel.url,
          token: sentinel.client,
          project: "fixture-project",
          actor: "fixture-actor",
        }),
      };
      const runtime = new SupervisionService(options);
      const peer = new SupervisionService(options);
      const separate = new SupervisionService({
        ...options,
        scope: "another-project",
      });
      open.push(runtime, peer, separate);
      async function createActor(
        service: SupervisionService,
        key: string,
        conversationId = "supervisor",
      ) {
        const { monitor } = await service.create({
          key,
          mandate: {
            ...mandate,
            supervisor: { conversationId },
            evaluateOnCreate: true,
            watches: [watch],
            workflowActions: ["hold", "release"],
            limits: { maxActionsPerEvaluation: 4 },
          },
        });
        await service.tick();
        return actorOf(service, monitor.id);
      }
      const actor = await createActor(runtime, "limit-workflow-interventions");
      const peerActor = await createActor(
        peer,
        "same-target",
        "new-supervisor",
      );
      const otherActor = await createActor(separate, "same-target");
      const hold = {
        kind: "workflow_intervention",
        key: "hold-job",
        workflowKey: watch.key,
        jobId: watch.jobId,
        action: "hold",
        expectedAttemptId: "active-attempt",
      } as const;
      const release = {
        ...hold,
        key: "release-job",
        action: "release" as const,
      };
      const competing = await Promise.allSettled([
        runtime.interveneWorkflow(actor, hold),
        peer.interveneWorkflow(peerActor, release),
      ]);
      expect(competing).toMatchObject([
        { status: "rejected", reason: { code: "unavailable" } },
        { status: "rejected", reason: { code: "policy_denied" } },
      ]);
      const original = dispatch.mock.calls[0]?.[0];
      await expect(
        runtime.interveneWorkflow(actor, release),
      ).rejects.toMatchObject({
        code: "policy_denied",
      });
      expect(dispatch).toHaveBeenCalledOnce();

      runtime.close();
      open.splice(open.indexOf(runtime), 1);
      available = true;
      const reopened = new SupervisionService(options);
      open.push(reopened);
      await expect(
        reopened.interveneWorkflow(actor, hold),
      ).resolves.toMatchObject({
        receipt: { status: "completed", operationId: original?.operationId },
      });
      await expect(
        reopened.interveneWorkflow(actor, release),
      ).rejects.toMatchObject({
        code: "policy_denied",
      });
      expect(dispatch.mock.calls.map(([request]) => request)).toEqual([
        original,
        original,
      ]);
      await expect(
        reopened.interveneWorkflow(peerActor, release),
      ).rejects.toMatchObject({ code: "policy_denied" });
      await expect(
        separate.interveneWorkflow(otherActor, hold),
      ).resolves.toMatchObject({
        receipt: { status: "completed" },
      });
    } finally {
      await sentinel.close();
    }
  },
);

it.skipIf(!sentinelPython)(
  "reviews a repeated intervention across hosts and blocks further attempts after restart",
  async () => {
    const fixture = owner();
    const sentinel = await startSentinel(directory, undefined, {
      supervisionTargetLimit: 10,
      interventionReview: true,
    });
    try {
      const create = (scope: string, sharedInterventions = true) => {
        const runtime = new SupervisionService({
          directory: join(directory, scope),
          scope,
          conversations: fixture.conversations,
          policy: new SentinelPolicy({
            url: sentinel.url,
            token: sentinel.client,
            actor: "fixture-actor",
            project: "fixture-project",
            sharedInterventions,
          }),
        });
        open.push(runtime);
        return runtime;
      };
      const start = async (runtime: SupervisionService) => {
        const { monitor } = await runtime.create({
          key: "observe",
          mandate: {
            ...mandate,
            watches: [],
            limits: { maxActionsPerEvaluation: 4 },
          },
        });
        await runtime.tick();
        return actorOf(runtime, monitor.id);
      };
      const first = create("first");
      const next = create("next");
      const local = create("local", false);
      const a = await start(first);
      const b = await start(next);
      const localActor = await start(local);
      const request = {
        key: "review",
        conversationId: "target",
        text: "Check again.",
      };
      const sent = () =>
        vi
          .mocked(fixture.conversations.send)
          .mock.calls.filter(([input]) => input.conversationId === "target");
      await expect(local.followUp(localActor, request)).rejects.toMatchObject({
        code: "policy_denied",
      });
      expect(sent()).toHaveLength(0);
      await first.followUp(a, request);
      const pending = await next
        .followUp(b, request)
        .catch((error: unknown) => error);
      if (
        !(pending instanceof SentinelPolicyError) ||
        !pending.decision?.approval_id
      )
        throw new Error("Missing repeat review.");
      const approval = pending.decision.approval_id;
      next.close();
      open.splice(open.indexOf(next), 1);
      const reopened = create("next");
      await expect(reopened.followUp(b, request)).rejects.toMatchObject({
        code: "policy_approval_required",
        decision: { approval_id: approval },
      });
      await expect(
        reopened.followUp(b, { ...request, text: "Changed." }),
      ).rejects.toMatchObject({ code: "conflict" });
      await expect(
        first.followUp(a, { ...request, key: "third" }),
      ).rejects.toMatchObject({ code: "policy_denied" });
      expect(sent()).toHaveLength(1);
      const reviewed = await fetch(
        `${sentinel.url}/v1/approvals/${approval}/review`,
        {
          method: "POST",
          headers: {
            authorization: `Bearer ${sentinel.operator}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({ resolution: "approved" }),
        },
      );
      expect(reviewed.status).toBe(200);
      const accepted = await reopened.followUp(b, request);
      expect(accepted.receipt).toMatchObject({ status: "accepted" });
      expect(await reopened.followUp(b, request)).toEqual(accepted);
      expect(sent()).toHaveLength(2);
    } finally {
      await sentinel.close();
    }
  },
);

it.skipIf(!sentinelPython)(
  "shares a Sentinel intervention cap across independent supervision databases",
  async () => {
    const fixture = owner();
    const sentinel = await startSentinel(directory, undefined, {
      supervisionTargetLimit: 1,
    });
    try {
      const settings = {
        url: sentinel.url,
        token: sentinel.client,
        project: "fixture-project",
        actor: "fixture-actor",
        sharedInterventions: true,
      };
      const onPreview = vi.fn();
      const preview = new SentinelPolicy({
        ...settings,
        mode: "observe",
        onPreview,
      });
      await preview.authorize({
        operation: "supervision.steer",
        scope: "preview-host",
        route: "preview-host",
        target: "target",
        operationKey: "preview-action",
        intentDigest: "preview-intent",
        context: {
          target_kind: "conversation",
          target_intervention_number: 700,
        },
      });
      expect(onPreview).toHaveBeenCalledWith(
        expect.any(Object),
        expect.objectContaining({
          target_intervention_number: 1,
          effect: "ALLOW",
        }),
      );
      const first = new SupervisionService({
        conversations: fixture.conversations,
        policy: new SentinelPolicy(settings),
        directory,
        scope: "first-host",
      });
      const second = new SupervisionService({
        conversations: fixture.conversations,
        policy: new SentinelPolicy(settings),
        directory: join(directory, "peer-state"),
        scope: "second-host",
      });
      open.push(first, second);
      const create = async (
        runtime: SupervisionService,
        conversationId: string,
      ) => {
        const { monitor } = await runtime.create({
          key: "shared-conversation",
          mandate: {
            ...mandate,
            supervisor: { conversationId },
            evaluateOnCreate: true,
            allowSteering: true,
          },
        });
        await runtime.tick();
        return actorOf(runtime, monitor.id);
      };
      const firstActor = await create(first, "supervisor");
      const secondActor = await create(second, "new-supervisor");
      const followUp = {
        key: "send",
        conversationId: "target",
        text: "Check the result.",
      };
      const accepted = await first.followUp(firstActor, followUp);
      expect(accepted.receipt).toMatchObject({
        kind: "send",
        status: "accepted",
      });
      const blocked = await second
        .steer(secondActor, {
          ...followUp,
          key: "steer",
          kind: "steer",
          turnId: "target-turn",
        })
        .catch((error) => error);
      expect(blocked).toMatchObject({
        code: "policy_denied",
      });
      expect(fixture.conversations.control).not.toHaveBeenCalled();
      expect(await first.followUp(firstActor, followUp)).toEqual(accepted);
      expect(
        vi
          .mocked(fixture.conversations.send)
          .mock.calls.filter(
            ([request]) => request.conversationId === "target",
          ),
      ).toHaveLength(1);
    } finally {
      await sentinel.close();
    }
  },
);

it.skipIf(!sentinelPython)(
  "shares the target budget between sending, steering, and queueing",
  async () => {
    const fixture = owner();
    const sentinel = await startSentinel(directory, undefined, {
      supervisionTargetLimit: 1,
    });
    try {
      const policy = new SentinelPolicy({
        url: sentinel.url,
        token: sentinel.client,
        project: "fixture-project",
        actor: "fixture-actor",
      });
      const runtime = new SupervisionService({
        directory,
        scope: "conversation-interventions",
        conversations: fixture.conversations,
        policy,
      });
      open.push(runtime);
      const { monitor } = await runtime.create({
        key: "interventions",
        mandate: {
          ...mandate,
          evaluateOnCreate: true,
          allowSteering: true,
          limits: { maxActionsPerEvaluation: 3 },
        },
      });
      await runtime.tick();
      const actor = actorOf(runtime, monitor.id);
      const target = { conversationId: "target", text: "Check the result." };
      const first = await runtime.followUp(actor, { ...target, key: "send" });
      expect(first.receipt).toMatchObject({ kind: "send", status: "accepted" });
      await expect(
        runtime.steer(actor, {
          ...target,
          key: "steer",
          kind: "steer",
          turnId: "active-turn",
        }),
      ).rejects.toMatchObject({ code: "policy_denied" });
      await expect(
        runtime.queueFollowUp(actor, {
          ...target,
          key: "queue",
          kind: "queue",
          turnId: "active-turn",
          mode: "after_turn",
        }),
      ).rejects.toMatchObject({ code: "policy_denied" });
      expect(fixture.conversations.control).not.toHaveBeenCalled();
      await expect(
        runtime.followUp(actor, { ...target, key: "send" }),
      ).resolves.toEqual(first);
    } finally {
      await sentinel.close();
    }
  },
);

it.skipIf(!sentinelPython || !workPython)(
  "reviews standalone Work Manager reassignments and recovers the exact replacement",
  async () => {
    if (!sentinelPython || !workPython)
      throw new Error("Configure the Sentinel and Work Manager fixtures.");
    const sentinel = await startSentinel(directory);
    const cleanups: Array<() => void> = [];
    try {
      const fixture = owner();
      const database = join(directory, "work-manager.sqlite3");
      const fixturePath = fileURLToPath(
        new URL("./fixtures/work-manager.py", import.meta.url),
      );
      const runOwner = (...args: string[]) =>
        execFileSync(workPython, ["-B", fixturePath, database, ...args], {
          encoding: "utf8",
        });
      const seed = JSON.parse(runOwner("seed"));
      const manager = localWorkManager({
        python: workPython,
        database,
        workspaceId: seed.workspace,
        actorId: seed.actor,
      });
      execFileSync(sentinelPython, [
        "-c",
        `
import sys
from sentinel import Sentinel
sentinel = Sentinel(sys.argv[1])
draft = sentinel.save_draft({
    "schema_version": 1, "id": "allow-work-reassignment-wake",
    "scope": {"type": "project", "id": "fixture-project"},
    "operation": "supervision.wake",
    "rules": [{"id": "allow-fixture-wake", "effect": "ALLOW", "reason": "Allow the isolated monitor wake.",
        "when": {"field": "resource_id", "op": "exists"}}],
}, expected_generation=0)
sentinel.publish("allow-work-reassignment-wake", expected_generation=draft["draft_generation"])
draft = sentinel.save_draft({
    "schema_version": 1, "id": "review-work-reassignment",
    "scope": {"type": "project", "id": "fixture-project"},
    "operation": "supervision.work_reassignment",
    "rules": [{"id": "review-exact-replacement", "effect": "REQUIRE_APPROVAL", "independent_reviewer": True,
        "reason": "Review the replacement in this Work Manager workspace.",
        "when": {"field": "context.target_replacement_actor_id", "op": "eq", "value": sys.argv[2]}}],
}, expected_generation=0)
sentinel.publish("review-work-reassignment", expected_generation=draft["draft_generation"])
`,
        join(directory, "sentinel.sqlite3"),
        seed.actor,
      ]);
      let calls = 0;
      let lost = true;
      let editBeforeWrite = false;
      const policy = new SentinelPolicy({
        url: sentinel.url,
        token: sentinel.client,
        project: "fixture-project",
        actor: "fixture-actor",
      });
      const managerWithLostReply = {
        ...manager,
        reassign: async (request: Parameters<typeof manager.reassign>[0]) => {
          calls++;
          if (editBeforeWrite)
            runOwner("edit", request.workspaceId, request.workItemId);
          const saved = await manager.reassign(request);
          if (lost) {
            lost = false;
            throw new SupervisionError(
              "connection_lost",
              "Drop the accepted native reply.",
            );
          }
          return saved;
        },
      };
      const newRuntime = () => {
        const reassignments = localWorkReassignment(
          managerWithLostReply,
          directory,
        );
        cleanups.push(reassignments.close);
        const runtime = new SupervisionService({
          directory,
          scope: "supervision:standalone-work-reassignment",
          conversations: fixture.conversations,
          policy,
          workReassignment: reassignments.owner,
        });
        open.push(runtime);
        return { runtime, reassignments };
      };
      let { runtime, reassignments } = newRuntime();
      const select = (item: typeof seed.agent) => ({
        workspaceId: seed.workspace,
        workItemId: item.id,
        assignmentId: item.assignment.id,
        replacementActorIds: [seed.actor],
      });
      const first = await runtime.captureWorkAssignment(select(seed.agent));
      const second = await runtime.captureWorkAssignment(
        select(seed.supervisor),
      );
      expect(first.assignment).toMatchObject({
        actorId: seed.assignedActor,
        active: true,
        workVersion: seed.agent.version,
      });
      await expect(
        runtime.captureWorkAssignment({
          ...select(seed.agent),
          workItemId: seed.supervisor.id,
        }),
      ).rejects.toMatchObject({ code: "assignment_scope" });
      const { monitor } = await runtime.create({
        key: "standalone-work-review",
        mandate: {
          ...mandate,
          watches: [],
          evaluateOnCreate: false,
          workAssignments: [first.grant, second.grant],
          limits: { maxActionsPerEvaluation: 5 },
        },
      });
      const target = {
        kind: "supervision",
        reference: monitor.id,
        input: { expectedRevision: monitor.revision },
      };
      let now = 1_000;
      const openScheduler = (operations?: OperationManagement) =>
        new AutomationService({
          directory,
          scope: "automation:standalone-work-reassignment",
          now: () => now,
          pollMs: 1,
          targets: {
            supervision: scheduledSupervision(runtime, "fixture:monitor"),
          },
          sources: operations
            ? { "conductor-operation": operationEventSource(operations) }
            : {},
        });
      const original = openScheduler();
      const schedule = original.create({
        key: "review-work",
        target,
        timing: { at: now },
      });
      try {
        await original.tick();
        expect(original.inspect(schedule.id)?.occurrences[0]).toMatchObject({
          state: "admitted",
        });
      } finally {
        original.close();
      }
      await runtime.tick();
      const actor = actorOf(runtime, monitor.id);
      const request = (id: string, assignment: typeof first.assignment) => ({
        kind: "work_reassignment" as const,
        key: id,
        workspaceId: assignment.workspaceId,
        workItemId: assignment.workItemId,
        assignmentId: assignment.id,
        expectedVersion: assignment.version,
        newActorId: seed.actor,
        reason: "The assigned worker is unavailable.",
      });
      const command = request("replace-unavailable-worker", first.assignment);
      await expect(
        runtime.reassignWork(actor, {
          ...command,
          key: "ungranted",
          newActorId: randomUUID(),
        }),
      ).rejects.toMatchObject({ code: "scope" });
      const approve = async (intent: typeof command) => {
        const pending = await runtime
          .reassignWork(actor, intent)
          .catch((error) => error);
        expect(pending).toMatchObject({
          code: "policy_approval_required",
          decision: { approval_id: expect.any(String) },
        });
        const url = `${sentinel.url}/v1/approvals/${pending.decision.approval_id}`;
        const headers = { authorization: `Bearer ${sentinel.operator}` };
        expect(await (await fetch(url, { headers })).json()).toMatchObject({
          request: {
            parameters: {
              work_manager_route: manager.route,
              target_assignment_id: intent.assignmentId,
              target_expected_version: intent.expectedVersion,
              target_work_version:
                intent.workItemId === seed.agent.id
                  ? seed.agent.version
                  : seed.supervisor.version,
              target_replacement_actor_id: intent.newActorId,
            },
          },
        });
        expect(
          (
            await fetch(`${url}/review`, {
              method: "POST",
              headers: { ...headers, "content-type": "application/json" },
              body: JSON.stringify({ resolution: "approved" }),
            })
          ).status,
        ).toBe(200);
      };
      const reopen = () => {
        open.splice(open.indexOf(runtime), 1);
        runtime.close();
        cleanups.pop()?.();
        ({ runtime, reassignments } = newRuntime());
      };
      await approve(command);
      expect(calls).toBe(0);
      reopen();
      await expect(runtime.reassignWork(actor, command)).rejects.toMatchObject({
        code: "connection_lost",
      });
      expect(calls).toBe(1);
      reopen();
      const { kind: _, key: _key, ...nativeCommand } = command;
      const action = runtime
        .details(monitor.id)
        .actions.find(({ tool }) => tool === "reassign_monitored_work");
      if (!action)
        throw new Error("Expected the retained reassignment intent.");
      const ownerReceipt = await manager.inspectReassignment({
        ...nativeCommand,
        operationId: action.id,
        expectedWorkVersion: seed.agent.version,
      });
      const replacementId = ownerReceipt?.replacementAssignmentId;
      if (!replacementId)
        throw new Error("Expected native acceptance before reconciliation.");
      const assignment = await manager.assignment(replacementId);
      const work = new WorkService({
        directory,
        scope: "work:standalone-reassignment",
        workManager: manager,
        assignmentOrigin: reassignments.assignmentOrigin,
        supervisor: { id: "fixture-work-monitor", service: runtime },
      });
      cleanups.push(() => work.close());
      const workItem = await manager.capture(assignment.workItemId);
      const attempt = await work.run({
        key: "run-the-replacement-assignment",
        workspaceId: assignment.workspaceId,
        workItemId: assignment.workItemId,
        expectedVersion: workItem.version,
        assignment: { id: assignment.id, expectedVersion: assignment.version },
        target: {
          kind: "supervisor",
          actorId: assignment.actorId,
          mandate: {
            ...mandate,
            supervisor: { conversationId: "new-supervisor" },
            watches: [],
          },
        },
      });
      expect(work.operationOrigin(attempt.key)?.lineage).toEqual([schedule.id]);
      expect(
        runtime.lookup(attempt.workflowKey)?.monitor.automationOrigin?.lineage,
      ).toEqual([schedule.id]);
      const recovered = await runtime.reassignWork(actor, command);
      expect(recovered.receipt).toMatchObject({
        status: "completed",
        replacementAssignmentId: expect.any(String),
      });
      const replacement =
        recovered.receipt?.kind === "work_reassignment" &&
        recovered.receipt.replacementAssignmentId;
      if (!replacement)
        throw new Error("Expected the exact replacement assignment.");
      expect(replacement).not.toBe(first.assignment.id);
      expect(await manager.assignment(replacement)).toMatchObject({
        active: true,
        actorId: seed.actor,
        workItemId: first.assignment.workItemId,
      });
      expect(await manager.assignment(first.assignment.id)).toMatchObject({
        active: false,
      });
      expect(await runtime.reassignWork(actor, command)).toEqual(recovered);
      expect(calls).toBe(1);
      const operations = new OperationManagement({
        directory,
        scope: "operations:work-reassignment",
        sources: [workOperations(work)],
      });
      cleanups.push(() => operations.close());
      const view = operations
        .list({ kind: "work" })
        .operations.find(({ key }) => key === attempt.key);
      if (!view) throw new Error("Expected the replacement work operation.");
      const scheduler = openScheduler(operations);
      cleanups.push(() => scheduler.close());
      const event = {
        source: { kind: "conductor-operation", reference: view.id },
        where: [{ op: "equals" as const, path: ["phase"], value: "accepted" }],
      };
      scheduler.revise({
        id: schedule.id,
        expectedRevision: schedule.revision,
        timing: null,
        event,
      });
      const independent = scheduler.create({
        key: "independent-replacement-review",
        target,
        event,
      });
      now++;
      await scheduler.tick();
      expect(
        scheduler
          .inspect(schedule.id)
          ?.occurrences.find(
            ({ eventDecision }) =>
              eventDecision?.state === "skipped" &&
              eventDecision.reason === "event_feedback_loop",
          ),
      ).toMatchObject({ state: "skipped", event: { lineage: [schedule.id] } });
      expect(
        scheduler
          .inspect(independent.id)
          ?.occurrences.find(({ state }) => state === "admitted"),
      ).toMatchObject({ event: { lineage: [schedule.id] } });

      const stale = request("changed-before-handoff", second.assignment);
      await approve(stale);
      editBeforeWrite = true;
      await expect(runtime.reassignWork(actor, stale)).resolves.toMatchObject({
        receipt: {
          status: "failed",
          replacementAssignmentId: null,
          error: { code: "VERSION_CONFLICT" },
        },
      });
      expect(await manager.assignment(second.assignment.id)).toMatchObject({
        active: true,
        actorId: seed.assignedActor,
        version: second.assignment.version,
      });
      expect(await manager.capture(seed.supervisor.id)).toMatchObject({
        version: seed.supervisor.version + 1,
      });
      expect(calls).toBe(2);
    } finally {
      for (const close of cleanups.reverse()) close();
      await sentinel.close();
    }
  },
  // Each inspection starts a separate Work Manager interpreter. Let the
  // final journal reconciliation close its handles before fixture removal.
  process.platform === "win32" ? 540_000 : 90_000,
);

function suiteWorkOwner(
  database: string,
  workspace: string,
  actor: string,
  sentinel: { url: string; client: string },
) {
  const python = suiteWorkPython;
  const suite = suiteRoot;
  if (!python || !suite) throw new Error("Configure the Suite Work fixture.");
  const entry = fileURLToPath(
    new URL("./fixtures/suite-embedded-work-owner.py", import.meta.url),
  );
  const cli = fileURLToPath(
    new URL(
      "../packages/orchestration/conversation/dist/cli.js",
      import.meta.url,
    ),
  );
  return (request: object) =>
    JSON.parse(
      execFileSync(python, ["-B", entry, directory, suite], {
        encoding: "utf8",
        input: JSON.stringify(request),
        timeout: 90_000,
        env: {
          ...process.env,
          SUITE_WORK_MANAGER_DATABASE: database,
          SUITE_WORK_MANAGER_WORKSPACE: workspace,
          SUITE_WORK_MANAGER_ACTOR: actor,
          SUITE_CONDUCTOR_CLI: cli,
          SUITE_CONDUCTOR_NODE: process.execPath,
          CONDUCTOR_STATE_DIR: directory,
          CONDUCTOR_SENTINEL_URL: sentinel.url,
          CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
          CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
          CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
        },
      }),
    );
}

it.skipIf(!suiteWorkPython || !suiteRoot || !sentinelPython)(
  "completes an embedded Suite monitor with the independently verified Work outcome",
  async () => {
    if (!suiteWorkPython) throw new Error("Configure the Suite Work fixture.");
    const sentinel = await startSentinel(directory);
    const database = join(directory, "suite-verification.sqlite3");
    const workFixture = fileURLToPath(
      new URL("./fixtures/work-manager.py", import.meta.url),
    );
    const invokeWork = (...args: string[]) =>
      JSON.parse(
        execFileSync(suiteWorkPython, ["-B", workFixture, database, ...args], {
          encoding: "utf8",
        }),
      );
    try {
      const seed = invokeWork("seed-work-verification");
      const invokeSuite = suiteWorkOwner(
        database,
        seed.workspace,
        seed.actor,
        sentinel,
      );
      const captured = invokeSuite({
        verificationSelection: {
          workspaceId: seed.workspace,
          workItemId: seed.workItemId,
          definitionRevision: seed.definitionRevision,
          reviewerId: seed.reviewerId,
        },
      });
      const accepted = invokeWork(
        "accept-independent",
        seed.workspace,
        seed.workItemId,
        seed.reviewerId,
      );
      const conversation = "supervisor";
      const created = invokeSuite({
        conversation,
        command: {
          name: "create",
          key: "suite-work-verified",
          mandate: {
            ...mandate,
            supervisor: { conversationId: conversation },
            followUpTargets: [],
            workVerification: captured.target,
            watches: [{ kind: "work_verification", ...captured.target }],
          },
        },
      });
      expect(created.error).toBeUndefined();
      expect(created.calls).toContain("supervision-work-verification");
      const monitorId = created.value.monitor.id;
      const runtime = new SupervisionService({
        directory,
        scope: `suite-supervision:${captured.owner}`,
        conversations: owner().conversations,
        observationOwners: {
          workVerification: (target) =>
            Promise.resolve(invokeSuite({ verificationProof: target }).proof),
        },
      });
      open.push(runtime);
      await runtime.tick();
      const { turnId } = actorOf(runtime, monitorId);
      const status = runtime.inspect(monitorId);
      const prompt = status.evaluation?.prompt?.split("\n", 2)[1];
      if (!prompt) throw new Error("Expected an authorized Suite evaluation");
      const { authority } = JSON.parse(prompt);
      const evidence = runtime
        .activity(monitorId)
        .items.find(({ kind }) => kind === "observed")?.data.evidenceId;
      if (typeof evidence !== "string")
        throw new Error("Expected Work evidence retained by Conductor");
      expect(runtime.evidence(monitorId, evidence).data).toMatchObject(
        accepted,
      );

      const checkpoint = invokeSuite({
        command: {
          name: "checkpoint",
          monitorId,
          conversationId: conversation,
          turnId,
          authority,
          checkpoint: {
            state: "completed",
            progress: "The named reviewer verified the Work result.",
            memory: "",
            evidence: [evidence],
          },
        },
      });
      expect(checkpoint.value).toMatchObject({ state: "completed" });
      const settled = invokeSuite({
        conversation,
        settledTurn: turnId,
        command: { name: "tick", after: 0 },
      });
      expect(settled.error).toBeUndefined();
      expect(settled.calls).toContain("supervision-work-verification");
      expect(runtime.inspect(monitorId).monitor.state).toBe("completed");
    } finally {
      await sentinel.close();
    }
  },
  process.platform === "win32" ? 180_000 : 90_000,
);

it.skipIf(!suiteWorkPython || !suiteRoot || !sentinelPython)(
  "fences Suite embedded Work reassignment and recovers the exact owner receipt",
  async () => {
    if (!suiteWorkPython || !suiteRoot || !sentinelPython)
      throw new Error("Configure the Suite and Work Manager test interpreter.");
    const fixture = owner();
    const sentinel = await startSentinel(directory);
    try {
      const database = join(directory, "work-manager.sqlite3");
      const workFixture = fileURLToPath(
        new URL("./fixtures/work-manager.py", import.meta.url),
      );
      const seed = JSON.parse(
        execFileSync(suiteWorkPython, ["-B", workFixture, database, "seed"], {
          encoding: "utf8",
        }),
      );
      execFileSync(sentinelPython, [
        "-c",
        `import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
policy = {"schema_version": 1, "id": "suite-work-reassignment", "operation": "supervision.work_reassignment",
          "scope": {"type": "project", "id": "fixture-project"},
          "rules": [{"id": "review-versioned-reassignment", "effect": "REQUIRE_APPROVAL",
                     "independent_reviewer": True, "reason": "Review the Suite Work assignment transfer.",
                     "when": {"field": "context.target_work_version", "op": "exists"}}]}
draft = s.save_draft(policy)
s.publish(policy["id"], expected_generation=draft["draft_generation"])`,
        join(directory, "sentinel.sqlite3"),
      ]);
      const invokeSuite = suiteWorkOwner(
        database,
        seed.workspace,
        seed.actor,
        sentinel,
      );
      const manager = localWorkManager({
        python: suiteWorkPython,
        database,
        workspaceId: seed.workspace,
        actorId: seed.actor,
      });
      const selection = {
        workspaceId: seed.workspace,
        workItemId: seed.agent.id,
        assignmentId: seed.agent.assignment.id,
        replacementActorIds: [seed.actor],
      };
      const configuration = invokeSuite({ selections: [selection] });
      const runtime = service(
        fixture,
        `suite-supervision:${configuration.owner}`,
      );
      const { monitor } = await runtime.create({
        key: "suite-work-replacement",
        mandate: {
          ...mandate,
          watches: [],
          workAssignments: configuration.grants,
          limits: { maxActionsPerEvaluation: 4 },
        },
      });
      const target = {
        kind: "supervision",
        reference: monitor.id,
        input: { expectedRevision: monitor.revision },
      };
      const schedulerOptions = {
        directory,
        scope: "automation:suite-reassignment",
        targets: {
          supervision: scheduledSupervision(runtime, "fixture:suite-monitor"),
        },
      };
      const scheduler = new AutomationService(schedulerOptions);
      const schedule = scheduler.create({
        key: "wake-suite",
        timing: { at: 1 },
        target,
      });
      try {
        await scheduler.tick();
        expect(scheduler.inspect(schedule.id)?.occurrences[0]?.state).toBe(
          "admitted",
        );
      } finally {
        scheduler.close();
      }
      await runtime.tick();
      const { conversationId, turnId } = actorOf(runtime, monitor.id);
      const prompt = runtime
        .inspect(monitor.id)
        .evaluation?.prompt?.split("\n", 2)[1];
      if (!prompt)
        throw new Error("Expected a retained supervisor evaluation.");
      const { authority } = JSON.parse(prompt);
      const request = {
        kind: "work_reassignment",
        key: "review-original-work-item",
        workspaceId: selection.workspaceId,
        workItemId: selection.workItemId,
        assignmentId: selection.assignmentId,
        newActorId: seed.actor,
        expectedVersion: seed.agent.assignment.expectedVersion,
        reason: "Assign the currently reviewed work to the replacement.",
      };
      const reassign = (
        intent: typeof request & { expectedWorkVersion?: number },
        fault?: string,
      ) =>
        invokeSuite({
          command: {
            name: "work-reassignment",
            monitorId: monitor.id,
            conversationId,
            turnId,
            authority,
            request: intent,
          },
          fault,
        });
      const approve = async (intent: typeof request, version: number) => {
        const pending = reassign(intent);
        expect(pending).toMatchObject({
          error: { code: "policy_approval_required" },
        });
        expect(pending.calls).toContain("supervision-work-reassignment-target");
        expect(pending.calls).not.toContain("supervision-work-reassignment");
        const id = pending.error.recovery.sentinel.approvalId;
        const url = `${sentinel.url}/v1/approvals/${id}`;
        const headers = {
          authorization: `Bearer ${sentinel.operator}`,
          "content-type": "application/json",
        };
        expect(await (await fetch(url, { headers })).json()).toMatchObject({
          request: {
            parameters: {
              work_manager_route: configuration.grants[0].owner,
              target_assignment_id: selection.assignmentId,
              target_expected_version: intent.expectedVersion,
              target_work_version: version,
              target_assignment_actor_id: seed.assignedActor,
              target_replacement_actor_id: seed.actor,
            },
          },
        });
        expect(
          (
            await fetch(`${url}/review`, {
              method: "POST",
              headers,
              body: JSON.stringify({ resolution: "approved" }),
            })
          ).status,
        ).toBe(200);
      };
      const denied = reassign({
        ...request,
        key: "ungranted-replacement",
        newActorId: randomUUID(),
      });
      expect(denied).toMatchObject({ error: { code: "scope" }, calls: [] });

      await approve(request, seed.agent.version);
      const stale = reassign(request, "edit-before-write");
      expect(stale.value.receipt).toMatchObject({
        status: "failed",
        expectedWorkVersion: seed.agent.version,
        replacementAssignmentId: null,
        error: { code: "VERSION_CONFLICT" },
      });
      expect(await manager.assignment(selection.assignmentId)).toMatchObject({
        active: true,
        actorId: seed.assignedActor,
      });

      const version = seed.agent.version + 1;
      const fresh = {
        ...request,
        key: "review-edited-work-item",
        expectedWorkVersion: version,
      };
      await approve(fresh, version);
      const uncertain = reassign(fresh, "lose-reply");
      expect(uncertain).toMatchObject({ error: { code: "connection_lost" } });
      expect(uncertain.calls).toContain("supervision-work-reassignment");
      expect(invokeSuite({ editWorkItem: selection.workItemId })).toEqual({
        version: version + 1,
      });

      // A standalone Work poll may arrive before Suite has recovered its lost reply.
      const { kind: _kind, key: _key, ...intent } = fresh;
      const action = runtime
        .details(monitor.id)
        .actions.find(
          (row) =>
            row.tool === "reassign_monitored_work" && row.status === "pending",
        );
      if (!action) throw new Error("Expected the retained Suite action.");
      const replacementId = (
        await manager.inspectReassignment({ ...intent, operationId: action.id })
      )?.replacementAssignmentId;
      if (!replacementId)
        throw new Error("Expected a committed Suite replacement.");
      const lineage = localWorkReassignment(manager, directory);
      const work = new WorkService({
        directory,
        scope: "work:suite-reassignment",
        workManager: manager,
        assignmentOrigin: lineage.assignmentOrigin,
        supervisor: { id: "suite-replacement-monitor", service: runtime },
      });
      const operations = new OperationManagement({
        directory,
        scope: "operations:suite-reassignment",
        sources: [workOperations(work)],
      });
      const feedback = new AutomationService({
        ...schedulerOptions,
        sources: {
          "conductor-operation": operationEventSource(operations),
        },
      });
      try {
        const assignment = await manager.assignment(replacementId);
        const item = await manager.capture(selection.workItemId);
        const attempt = await work.run({
          key: "suite-replacement",
          workspaceId: selection.workspaceId,
          workItemId: selection.workItemId,
          expectedVersion: item.version,
          assignment: {
            id: replacementId,
            expectedVersion: assignment.version,
          },
          target: {
            kind: "supervisor",
            actorId: assignment.actorId,
            mandate: {
              ...mandate,
              supervisor: { conversationId: "new-supervisor" },
              watches: [],
            },
          },
        });
        expect(work.operationOrigin(attempt.key)?.lineage).toEqual([
          schedule.id,
        ]);
        const view = operations
          .list({ kind: "work" })
          .operations.find((row) => row.key === attempt.key);
        if (!view) throw new Error("Expected a replacement Work operation.");
        const event = {
          source: { kind: "conductor-operation", reference: view.id },
        };
        feedback.revise({
          id: schedule.id,
          expectedRevision: schedule.revision,
          timing: null,
          event,
        });
        const sibling = feedback.create({
          key: "independent-suite-wake",
          target,
          event,
        });
        await feedback.tick();
        expect(feedback.inspect(schedule.id)?.occurrences).toContainEqual(
          expect.objectContaining({
            state: "skipped",
            eventDecision: { state: "skipped", reason: "event_feedback_loop" },
          }),
        );
        expect(
          feedback
            .inspect(sibling.id)
            ?.occurrences.some((row) => row.state === "admitted"),
        ).toBe(true);
      } finally {
        feedback.close();
        operations.close();
        work.close();
        lineage.close();
      }
      const replay = reassign(fresh);
      expect(replay.calls).toEqual(["supervision-work-reassignment-status"]);
      expect(replay.value.receipt).toMatchObject({
        status: "completed",
        expectedWorkVersion: version,
        replacementAssignmentId: expect.any(String),
      });
      const replacement = replay.value.receipt.replacementAssignmentId;
      expect(await manager.assignment(replacement)).toMatchObject({
        active: true,
        actorId: seed.actor,
        workItemId: selection.workItemId,
      });
      expect(reassign(fresh).value.receipt).toEqual(replay.value.receipt);
      expect(await manager.assignment(selection.assignmentId)).toMatchObject({
        active: false,
      });
    } finally {
      await sentinel.close();
    }
  },
  process.platform === "win32" ? 420_000 : 90_000,
);

it.skipIf(!sentinelPython)(
  "counts work reassignments across assignments and delegation controls across action types",
  async () => {
    const fixture = owner();
    const sentinel = await startSentinel(directory, undefined, {
      supervisionTargetLimit: 1,
    });
    try {
      const target = {
        workspaceId: randomUUID(),
        workItemId: randomUUID(),
        assignmentId: randomUUID(),
      };
      const replacement = randomUUID();
      const newActorId = randomUUID();
      const delegated = {
        kind: "delegated_report",
        assignmentId: "assigned-review",
        attemptId: "attempt-review",
      } as const;
      const reassign = vi.fn<WorkReassignmentOwner["dispatch"]>(
        async (request) => ({
          ...request,
          status: "completed",
          replacementAssignmentId: replacement,
        }),
      );
      const dispatch = vi.fn<DelegationActionOwner["dispatch"]>(
        async (operation) => ({
          kind: operation.request.kind,
          status: "completed",
          operationId: operation.operationId,
          ownerConversationId: operation.ownerConversationId,
          assignmentId: delegated.assignmentId,
          attemptId: delegated.attemptId,
        }),
      );
      const runtime = new SupervisionService({
        directory,
        scope: "assignment-interventions",
        conversations: fixture.conversations,
        delegation: { lookup: async () => null, dispatch },
        workReassignment: { lookup: async () => null, dispatch: reassign },
        observationOwners: {
          delegations: {
            inspect: async () => ({
              assignmentId: delegated.assignmentId,
              attemptId: delegated.attemptId,
              parentConversationId: null,
              childConversationId: "worker",
              turnId: "work-turn",
              status: "awaiting_report",
              executionOutcome: null,
              reportAccepted: false,
              carrierMessageId: null,
              reportAcknowledged: null,
            }),
            result: async () => ({
              assignmentId: delegated.assignmentId,
              attemptId: delegated.attemptId,
              status: "awaiting_report",
              result: null,
            }),
          },
        },
        policy: new SentinelPolicy({
          url: sentinel.url,
          token: sentinel.client,
          project: "fixture-project",
          actor: "fixture-actor",
        }),
      });
      open.push(runtime);
      const { monitor } = await runtime.create({
        key: "assignment-controls",
        mandate: {
          ...mandate,
          evaluateOnCreate: true,
          watches: [delegated],
          delegationActions: ["cancel", "reassign"],
          workAssignments: [target.assignmentId, replacement].map(
            (assignmentId) => ({
              ...target,
              assignmentId,
              replacementActorIds: [newActorId],
              owner: "work-manager",
            }),
          ),
          limits: { maxActionsPerEvaluation: 4 },
        },
      });
      await runtime.tick();
      const actor = actorOf(runtime, monitor.id);
      const work = {
        kind: "work_reassignment",
        key: "reassign",
        ...target,
        newActorId,
        expectedVersion: 1,
        reason: "The previous worker has stopped.",
      } as const;
      await expect(
        runtime.reassignWork(actor, {
          ...work,
          key: "version-without-owner-support",
          expectedWorkVersion: 1,
        }),
      ).rejects.toMatchObject({ code: "configuration" });
      expect(reassign).not.toHaveBeenCalled();
      await expect(runtime.reassignWork(actor, work)).resolves.toMatchObject({
        receipt: { status: "completed", replacementAssignmentId: replacement },
      });
      await expect(
        runtime.reassignWork(actor, {
          ...work,
          key: "second-reassignment",
          assignmentId: replacement,
          expectedVersion: 2,
        }),
      ).rejects.toMatchObject({ code: "policy_denied" });
      const identity = {
        assignmentId: delegated.assignmentId,
        attemptId: delegated.attemptId,
      };
      await expect(
        runtime.delegate(actor, {
          ...identity,
          kind: "cancel_delegation",
          key: "cancel",
        }),
      ).resolves.toMatchObject({ receipt: { status: "completed" } });
      await expect(
        runtime.delegate(actor, {
          ...identity,
          kind: "reassign_delegation",
          key: "replace",
          objective: "Review the new report.",
        }),
      ).rejects.toMatchObject({ code: "policy_denied" });
      expect(reassign).toHaveBeenCalledOnce();
      expect(dispatch).toHaveBeenCalledOnce();
    } finally {
      await sentinel.close();
    }
  },
);

it.skipIf(!sentinelPython).each([false, true])(
  "counts a replacement against the original delegation (shared accounting: %s)",
  async (sharedInterventions) => {
    const fixture = owner();
    const sentinel = await startSentinel(directory, undefined, {
      supervisionTargetLimit: 1,
    });
    try {
      const original = { assignmentId: "original", attemptId: "first-attempt" };
      const replacement = {
        assignmentId: "replacement",
        attemptId: "next-attempt",
      };
      const assignmentIds: [string, string] = [
        original.assignmentId,
        replacement.assignmentId,
      ];
      const delegation = {
        lookup: async () => null,
        interventionLineage: vi.fn<
          NonNullable<DelegationActionOwner["interventionLineage"]>
        >(async ({ assignmentId, attemptId }) => ({
          assignmentId,
          attemptId,
          assignmentIds,
        })),
        dispatch: vi.fn<DelegationActionOwner["dispatch"]>(
          async (operation) => ({
            kind: operation.request.kind,
            status: "completed",
            operationId: operation.operationId,
            ownerConversationId: operation.ownerConversationId,
            ...replacement,
          }),
        ),
      };
      const openRuntime = (stateDirectory: string, scope: string) => {
        const runtime = new SupervisionService({
          directory: stateDirectory,
          scope,
          conversations: fixture.conversations,
          delegation,
          observationOwners: {
            delegations: {
              inspect: async (id) => ({
                ...(id === original.assignmentId ? original : replacement),
                parentConversationId: null,
                childConversationId: "worker",
                turnId: "work-turn",
                status: "awaiting_report",
                executionOutcome: null,
                reportAccepted: false,
                carrierMessageId: null,
                reportAcknowledged: null,
              }),
              result: async (id) => ({
                ...(id === original.assignmentId ? original : replacement),
                status: "awaiting_report",
                result: null,
              }),
            },
          },
          policy: new SentinelPolicy({
            url: sentinel.url,
            token: sentinel.client,
            project: "fixture-project",
            actor: "fixture-actor",
            sharedInterventions,
          }),
        });
        open.push(runtime);
        return runtime;
      };
      const first = openRuntime(directory, "first");
      const second = sharedInterventions
        ? openRuntime(join(directory, "other-host"), "second")
        : first;
      const supervise = async (
        runtime: SupervisionService,
        assignment: typeof original,
        conversationId: string,
      ) => {
        const { monitor } = await runtime.create({
          key: assignment.assignmentId,
          mandate: {
            ...mandate,
            supervisor: { conversationId },
            evaluateOnCreate: true,
            watches: [{ kind: "delegated_report", ...assignment }],
            delegationActions: ["cancel", "reassign"],
          },
        });
        await runtime.tick();
        return actorOf(runtime, monitor.id);
      };
      const firstActor = await supervise(first, original, "supervisor");
      await expect(
        first.delegate(firstActor, {
          ...original,
          kind: "reassign_delegation",
          key: "reassign",
          objective: "Complete the replacement.",
        }),
      ).resolves.toMatchObject({
        receipt: { ...replacement, status: "completed" },
      });

      const secondActor = await supervise(
        second,
        replacement,
        "new-supervisor",
      );
      await expect(
        second.delegate(secondActor, {
          ...replacement,
          kind: "cancel_delegation",
          key: "cancel",
        }),
      ).rejects.toMatchObject({ code: "policy_denied" });
      expect(
        delegation.interventionLineage.mock.calls.map(
          ([target]) => target.assignmentId,
        ),
      ).toEqual(assignmentIds);
      expect(delegation.dispatch).toHaveBeenCalledOnce();
      expect(delegation.dispatch).toHaveBeenCalledWith(
        expect.objectContaining({
          request: expect.objectContaining(original),
        }),
        expect.any(Function),
      );
    } finally {
      await sentinel.close();
    }
  },
);

it("replays a lost Runner intervention and observes only the later workflow outcome", async () => {
  const fixture = owner();
  let saved: Awaited<ReturnType<WorkflowInterventionOwner["lookup"]>> = null;
  let state = "uncertain";
  let sequence = 10;
  const dispatch = vi.fn<WorkflowInterventionOwner["dispatch"]>(
    async (input) => {
      state = "queued";
      sequence = 11;
      saved = {
        control: {
          operation_id: input.operationId,
          job_id: input.jobId,
          submission_key: "owner-key",
          action: input.action,
          expected_attempt_id: input.expectedAttemptId ?? null,
        },
        state: "queued",
        attempt_id: "old-attempt",
        held: false,
        cancel_requested: false,
        status_sequence: sequence,
        error: null,
      };
      throw new SupervisionError(
        "connection_lost",
        "Dropped the committed Runner receipt",
      );
    },
  );
  const options = {
    directory,
    scope: "suite:project",
    conversations: fixture.conversations,
    workflowIntervention: { dispatch, lookup: async () => saved },
    observationOwners: {
      workflows: {
        status: async () => ({ reference: { jobId: "JOB-exact" } }),
        result: async () => ({
          id: "JOB-exact",
          state,
          status_sequence: sequence,
        }),
      },
    },
  };
  const runtime = new SupervisionService(options);
  open.push(runtime);
  const { monitor } = await runtime.create({
    key: "review-job",
    mandate: {
      ...mandate,
      watches: [
        { kind: "workflow_job", jobId: "JOB-exact", key: "application-key" },
      ],
      workflowActions: ["resume"],
    },
  });
  await runtime.tick();
  const actor = actorOf(runtime, monitor.id);
  const [originalWatch] = runtime.inspect(monitor.id).watches;
  const intent = {
    kind: "workflow_intervention",
    key: "reconcile-job",
    workflowKey: "application-key",
    jobId: "JOB-exact",
    action: "resume",
    expectedAttemptId: "old-attempt",
  } as const;
  await expect(
    runtime.interveneWorkflow(actor, { ...intent, jobId: "JOB-other" }),
  ).rejects.toMatchObject({ code: "scope" });
  await expect(runtime.interveneWorkflow(actor, intent)).rejects.toMatchObject({
    code: "connection_lost",
  });
  const reopened = new SupervisionService(options);
  open.push(reopened);
  await reopened.tick();
  expect(
    (await reopened.interveneWorkflow(actor, intent)).receipt,
  ).toMatchObject({
    status: "completed",
    result: { status_sequence: 11 },
  });
  expect(dispatch).toHaveBeenCalledOnce();
  expect(reopened.inspect(monitor.id).watches).toMatchObject([
    {
      id: originalWatch?.id,
      active: true,
      cursor: { dataset: "JOB-exact", position: 11 },
    },
  ]);
  state = "uncertain";
  await reopened.tick();
  expect(
    reopened
      .activity(monitor.id)
      .items.filter(({ kind }) => kind === "observed"),
  ).toHaveLength(1);
  state = "completed";
  sequence = 12;
  await reopened.tick();
  expect(
    reopened
      .activity(monitor.id)
      .items.filter(({ kind }) => kind === "observed"),
  ).toHaveLength(2);
});

it("observes only the pinned Runner job and delegation attempt, even across concurrent ticks", async () => {
  const fixture = owner();
  const reference = {
    schema: "aixand.workflow-job-ref/v1",
    key: "workflow",
    route: "runner",
    jobId: "JOB-original",
    operationId: "op",
  } as const;
  let jobState: "queued" | "completed" = "queued";
  let reportAccepted = false;
  const owners: NonNullable<
    ConstructorParameters<typeof SupervisionService>[0]["observationOwners"]
  > = {
    workflows: {
      status: async () => ({
        reference,
        state: jobState,
        settled: jobState === "completed",
        cancellationRequested: false,
      }),
      result: async () => ({
        id: "JOB-original",
        state: jobState,
        result: jobState === "completed" ? { answer: true } : null,
        error: null,
      }),
    },
    delegations: {
      inspect: async () => ({
        assignmentId: "assignment",
        attemptId: "attempt",
        parentConversationId: null,
        childConversationId: "independent",
        turnId: "assignment-turn",
        status: "awaiting_report",
        executionOutcome: null,
        reportAccepted: false,
        carrierMessageId: null,
        reportAcknowledged: null,
      }),
      result: async () => ({
        assignmentId: "assignment",
        attemptId: "attempt",
        status: reportAccepted ? "completed" : "awaiting_report",
        result: reportAccepted
          ? {
              outcome: "completed",
              report: "Retained report",
              artifacts: [],
              carrierMessageId: 17,
              acknowledged: false,
            }
          : null,
      }),
    },
  };
  const monitorService = new SupervisionService({
    directory,
    scope: "suite:project",
    conversations: fixture.conversations,
    observationOwners: owners,
  });
  const otherProcess = new SupervisionService({
    directory,
    scope: "suite:project",
    conversations: fixture.conversations,
    observationOwners: owners,
  });
  open.push(monitorService, otherProcess);
  const watch = {
    kind: "workflow_job",
    key: "workflow",
    jobId: "JOB-original",
  } as const;
  await expect(
    monitorService.create({
      key: "wrong-id",
      mandate: { ...mandate, watches: [{ ...watch, jobId: "JOB-wrong" }] },
    }),
  ).rejects.toMatchObject({ code: "watch_identity" });
  await expect(
    monitorService.create({
      key: "wrong-attempt",
      mandate: {
        ...mandate,
        watches: [
          {
            kind: "delegated_report",
            assignmentId: "assignment",
            attemptId: "another-attempt",
          },
        ],
      },
    }),
  ).rejects.toMatchObject({ code: "watch_identity" });
  const { monitor } = await monitorService.create({
    key: "exact-owner-observations",
    mandate: {
      ...mandate,
      watches: [
        watch,
        {
          kind: "delegated_report",
          assignmentId: "assignment",
          attemptId: "attempt",
        },
      ],
    },
  });
  await monitorService.tick();
  expect(fixture.conversations.send).not.toHaveBeenCalled();
  jobState = "completed";
  reportAccepted = true;
  await Promise.all([monitorService.tick(), otherProcess.tick()]);
  const events = monitorService
    .activity(monitor.id)
    .items.filter((event) => event.kind === "observed");
  expect(events.map((event) => event.data)).toEqual(
    expect.arrayContaining([
      expect.objectContaining({ target: watch, status: "completed" }),
      expect.objectContaining({
        target: {
          kind: "delegated_report",
          assignmentId: "assignment",
          attemptId: "attempt",
        },
        status: "completed",
      }),
    ]),
  );
  expect(events).toHaveLength(2);
  expect(monitorService.inspect(monitor.id).monitor.evaluations).toBe(1);
  expect(fixture.operations.size).toBe(1);
});

it("binds supervision retries to the returned view and withholds changed pages", async () => {
  const fixture = owner();
  const original = service(fixture);
  const request = { key: "retained-monitor", mandate };
  const { monitor } = await original.create(request);
  const authorize = vi.fn(async (_operation: GovernedOperation) => "allowed");
  const reader = new SupervisionService({
    directory,
    scope: "suite:project",
    conversations: fixture.conversations,
    accessPolicy: { authorize },
  });
  open.push(reader);
  authorize.mockRejectedValueOnce(
    new SentinelPolicyError("policy_denied", "No monitor access."),
  );
  await expect(reader.create(request)).rejects.toMatchObject({
    code: "policy_denied",
  });
  expect(authorize).toHaveBeenLastCalledWith(
    expect.objectContaining({
      operation: "supervision.inspect",
      target: monitor.id,
      context: expect.objectContaining({
        view: "operator_snapshot",
        replay_command: "create",
        snapshot_digest: hash(original.operatorSnapshot(monitor.id)),
      }),
    }),
  );
  expect(await reader.createSummary(request)).toEqual(
    original.details(monitor.id),
  );
  expect(authorize).toHaveBeenLastCalledWith(
    expect.objectContaining({
      operation: "supervision.inspect",
      context: expect.objectContaining({
        view: "summary",
        replay_command: "create",
        snapshot_digest: hash(original.details(monitor.id)),
      }),
    }),
  );
  expect(JSON.stringify(authorize.mock.calls)).not.toContain(
    mandate.instruction,
  );
  authorize.mockImplementationOnce(async () => {
    await original.create({
      key: "another",
      mandate: {
        ...mandate,
        title: "Added during review",
        supervisor: { conversationId: "new-supervisor" },
      },
    });
    return "allowed";
  });
  await expect(reader.readRecent({ limit: 1 })).rejects.toMatchObject({
    code: "state_changed",
  });
  expect(await reader.readList({ limit: 1 })).toEqual(
    original.list({ limit: 1 }),
  );
  expect(await reader.readActivity(monitor.id, { limit: 1 })).toEqual(
    original.activity(monitor.id, { limit: 1 }),
  );
  authorize.mockImplementationOnce(async () => {
    original.pause(monitor.id);
    return "allowed";
  });
  await expect(reader.readDetails(monitor.id)).rejects.toMatchObject({
    code: "state_changed",
  });
});
