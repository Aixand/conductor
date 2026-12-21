import { execFileSync, spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { Client } from "@modelcontextprotocol/client";
import { StdioClientTransport } from "@modelcontextprotocol/client/stdio";
import { expect, it, vi } from "vitest";
import {
  OperationJournal,
  openPrivateDatabase,
} from "../packages/core/operations/dist/index.js";
import { SentinelPolicy } from "../packages/core/operations/dist/sentinel.js";
import { localWorkManager } from "../packages/integrations/manager-suite/dist/work-manager.js";
import {
  localRunnerTransport,
  RunnerTransportError,
} from "../packages/integrations/runner/dist/index.js";
import {
  changeWorkAssignmentSchema,
  overrideWorkSchema,
  WorkService,
} from "../packages/orchestration/work/dist/index.js";
import { WorkflowControl } from "../packages/orchestration/workflows/dist/index.js";
import { openLocalWorkflowDefinitions } from "../packages/workflow/definitions/dist/local.js";
import { sentinelPython, startSentinel } from "./fixtures/sentinel.js";

const python = process.env.CONDUCTOR_WORK_MANAGER_TEST_PYTHON;
const runner = process.env.CONDUCTOR_RUNNER_BINARY;
const irCliPath = process.env.CONDUCTOR_IR_CLI;
// These workflows start fresh Python owners repeatedly across recovery steps.
const recoveryTimeout = (linux: number, windows: number) =>
  process.platform === "win32"
    ? windows
    : process.platform === "darwin"
      ? linux * 2
      : linux;
const fixture = fileURLToPath(
  new URL("./fixtures/work-manager.py", import.meta.url),
);

it
  .skipIf(!python || !sentinelPython)
  .each([
    "blocker",
    "disposition",
    "assignment",
    "assign",
    "reassign",
  ] as const)(
  "governs an exact %s Work change across CLI, MCP, and owner receipt recovery",
  async (kind) => {
    if (!python || !sentinelPython)
      throw new Error("Configure Work Manager and Sentinel.");
    const root = await mkdtemp(join(tmpdir(), "work-override-"));
    const state = join(root, "conductor");
    const database = join(root, "manager.sqlite3");
    const scope = "work:reviewed-override";
    const sentinel = await startSentinel(root);
    const clients: Client[] = [];
    const services: WorkService[] = [];
    try {
      const operation = {
        blocker: "work.waive_blocker",
        disposition: "work.override_disposition",
        assignment: "work.override_assignment",
        assign: "work.assign",
        reassign: "work.reassign",
      }[kind];
      const ordinaryAssignment = kind === "assign" || kind === "reassign";
      const publish = (
        effect: string,
        independent: boolean,
        generation: number,
      ) =>
        execFileSync(sentinelPython, [
          "-c",
          `import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
op, effect, independent, generation = sys.argv[2:]
doc = {"schema_version": 1, "id": op.replace(".", "-"), "operation": op,
    "scope": {"type": "project", "id": "fixture-project"},
    "rules": [{"id": "review-exact-override", "effect": effect,
        **({"independent_reviewer": True} if independent == "true" else {}),
        "reason": "Govern the exact Work override.",
        "when": {"field": "context.expected_version", "op": "exists"}}]}
draft = s.save_draft(doc, expected_generation=int(generation))
s.publish(doc["id"], expected_generation=draft["draft_generation"])`,
          join(root, "sentinel.sqlite3"),
          operation,
          effect,
          String(independent),
          String(generation),
        ]);
      publish(
        kind === "assignment" ? "ALLOW" : "REQUIRE_APPROVAL",
        kind !== "assignment",
        0,
      );
      const invokeOwner = (...args: string[]) => {
        const output = execFileSync(
          python,
          ["-B", fixture, database, ...args],
          {
            encoding: "utf8",
          },
        ).trim();
        return output ? JSON.parse(output) : undefined;
      };
      const seed = invokeOwner("seed");
      const item =
        kind === "assignment" || kind === "reassign" ? seed.agent : seed.ready;
      const blocker =
        kind === "blocker"
          ? invokeOwner("block", seed.workspace, item.id)
          : null;
      const sibling = blocker
        ? invokeOwner("block", seed.workspace, item.id)
        : null;
      const owner = localWorkManager({
        python,
        database,
        workspaceId: seed.workspace,
        actorId: seed.actor,
      });
      const apply = owner.applyChange;
      if (!apply || !owner.inspectChange)
        throw new Error("Configure the exact Work override owner.");
      const credentials = {
        url: sentinel.url,
        token: sentinel.client,
        project: "fixture-project",
        actor: "fixture-actor",
      };
      const policy = new SentinelPolicy(credentials);
      const open = (
        workManager = owner,
        enforcement: SentinelPolicy | undefined = policy,
      ) => {
        const service = new WorkService({
          directory: state,
          scope,
          workManager,
          policy: enforcement,
        });
        services.push(service);
        return service;
      };
      const governed = open();
      const env = {
        ...process.env,
        CONDUCTOR_STATE_DIR: state,
        CONDUCTOR_WORK_SCOPE: scope,
        CONDUCTOR_WORK_MANAGER_PYTHON: python,
        CONDUCTOR_WORK_MANAGER_DATABASE: database,
        CONDUCTOR_WORK_MANAGER_WORKSPACE: seed.workspace,
        CONDUCTOR_WORK_MANAGER_ACTOR: seed.actor,
        CONDUCTOR_SENTINEL_URL: sentinel.url,
        CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
        CONDUCTOR_SENTINEL_PROJECT: credentials.project,
        CONDUCTOR_SENTINEL_ACTOR: credentials.actor,
        CONDUCTOR_MCP_GROUPS: "work",
      };
      const cli = fileURLToPath(
        new URL("../packages/orchestration/work/dist/cli.js", import.meta.url),
      );
      const mcp = new Client({ name: "work-override-fixture", version: "1" });
      await mcp.connect(
        new StdioClientTransport({
          command: process.execPath,
          args: [
            fileURLToPath(
              new URL(
                "../packages/mcps/dist/orchestration.js",
                import.meta.url,
              ),
            ),
          ],
          env,
        }),
      );
      clients.push(mcp);
      const change =
        kind === "assign"
          ? {
              kind,
              workItemId: item.id,
              expectedVersion: item.version,
              toActorId: seed.assignedActor,
            }
          : kind === "assignment" || kind === "reassign"
            ? {
                kind,
                workItemId: item.id,
                expectedVersion: item.version,
                assignmentId: item.assignment.id,
                expectedAssignmentVersion: item.assignment.expectedVersion,
                fromActorId: seed.assignedActor,
                toActorId: seed.actor,
              }
            : blocker
              ? {
                  kind: "blocker" as const,
                  workItemId: item.id,
                  expectedVersion: item.version,
                  blockerId: blocker.id,
                  expectedBlockerVersion: blocker.version,
                }
              : {
                  kind: "disposition" as const,
                  workItemId: item.id,
                  expectedVersion: item.version,
                  fromDisposition: "selected" as const,
                  toDisposition: "backlog" as const,
                };
      const old = {
        key: "before-edit",
        change,
        reason: "Approved a documented exception",
      };
      const submit = (service: WorkService, input: typeof old) =>
        ordinaryAssignment
          ? service.changeAssignment(changeWorkAssignmentSchema.parse(input))
          : service.overrideWork(overrideWorkSchema.parse(input));
      const noPolicy = new WorkService({
        directory: state,
        scope,
        workManager: owner,
      });
      services.push(noPolicy);
      await expect(submit(noPolicy, old)).rejects.toMatchObject({
        code: "policy_required",
      });
      const headers = {
        authorization: `Bearer ${sentinel.operator}`,
        "content-type": "application/json",
      };
      const approve = async (id: unknown, expected: typeof old) => {
        expect(id).toEqual(expect.any(String));
        const url = `${sentinel.url}/v1/approvals/${id}`;
        const saved = await fetch(url, { headers });
        expect(saved.status).toBe(200);
        expect(await saved.json()).toMatchObject({
          request: {
            operation,
            parameters: {
              work_item_id: item.id,
              work_manager_actor_id: seed.actor,
              expected_version: expected.change.expectedVersion,
              reason: expected.reason,
              ...(expected.change.kind === "blocker"
                ? {
                    blocker_id: blocker.id,
                    blocker_version: expected.change.expectedBlockerVersion,
                  }
                : expected.change.kind === "assignment" ||
                    expected.change.kind === "reassign"
                  ? {
                      assignment_id: item.assignment.id,
                      assignment_version:
                        expected.change.expectedAssignmentVersion,
                      from_actor_id: seed.assignedActor,
                      to_actor_id: seed.actor,
                    }
                  : expected.change.kind === "assign"
                    ? {
                        to_actor_id: seed.assignedActor,
                        assignment_role: "assignee",
                      }
                    : {
                        from_disposition: "selected",
                        to_disposition: "backlog",
                      }),
            },
          },
        });
        const response = await fetch(`${url}/review`, {
          method: "POST",
          headers,
          body: JSON.stringify({ resolution: "approved" }),
        });
        expect(response.status).toBe(200);
      };
      const request = (arguments_: typeof old) =>
        mcp.callTool({
          name: ordinaryAssignment
            ? "change_work_assignment"
            : "override_work_item",
          arguments: arguments_,
        });
      if (change.kind === "assignment") {
        const unreviewed = { ...old, key: "unreviewed" };
        await expect(submit(governed, unreviewed)).rejects.toMatchObject({
          code: "exception_review_required",
        });
        publish("REQUIRE_APPROVAL", false, 1);
        const self = { ...old, key: "self-reviewed" };
        const pendingSelf = await request(self);
        expect(pendingSelf.structuredContent).toMatchObject({
          code: "policy_approval_required",
          approvalId: expect.any(String),
        });
        const token = execFileSync(
          sentinelPython,
          [
            "-c",
            `import sys
from sentinel import Sentinel
print(Sentinel(sys.argv[1]).issue_credential("fixture-project", "fixture-actor", "operator")["token"])`,
            join(root, "sentinel.sqlite3"),
          ],
          { encoding: "utf8" },
        ).trim();
        const review = await fetch(
          `${sentinel.url}/v1/approvals/${pendingSelf.structuredContent?.approvalId}/review`,
          {
            method: "POST",
            headers: { ...headers, authorization: `Bearer ${token}` },
            body: JSON.stringify({ resolution: "approved" }),
          },
        );
        expect(review.status).toBe(200);
        await expect(submit(governed, self)).rejects.toMatchObject({
          code: "exception_review_required",
        });
        expect(await owner.assignment(change.assignmentId)).toMatchObject({
          active: true,
          actorId: change.fromActorId,
          version: change.expectedAssignmentVersion,
        });
        publish("REQUIRE_APPROVAL", true, 2);
      }
      const pending = await request(old);
      expect(pending).toMatchObject({
        isError: true,
        structuredContent: { code: "policy_approval_required" },
      });
      await approve(pending.structuredContent?.approvalId, old);

      const raced = open({
        ...owner,
        async applyChange(intent) {
          if (blocker)
            invokeOwner("edit-block", seed.workspace, item.id, blocker.id);
          else if (change.kind === "assignment")
            invokeOwner(
              "edit-assignment",
              seed.workspace,
              item.id,
              change.assignmentId,
            );
          else invokeOwner("edit", seed.workspace, item.id);
          return apply(intent);
        },
      });
      await expect(submit(raced, old)).rejects.toMatchObject({
        code: "VERSION_CONFLICT",
      });
      const current = {
        ...old,
        key: "after-edit",
        change:
          change.kind === "blocker"
            ? {
                ...change,
                expectedBlockerVersion: change.expectedBlockerVersion + 1,
              }
            : change.kind === "assignment"
              ? {
                  ...change,
                  expectedAssignmentVersion:
                    change.expectedAssignmentVersion + 1,
                }
              : { ...change, expectedVersion: change.expectedVersion + 1 },
      };
      if (blocker)
        expect(await owner.blocker(blocker.id)).toMatchObject({ active: true });
      else if (change.kind === "assignment" || change.kind === "reassign")
        expect(await owner.assignment(change.assignmentId)).toMatchObject({
          active: true,
          actorId: change.fromActorId,
        });
      else if (change.kind === "assign")
        expect(invokeOwner("list-assignees", seed.workspace, item.id)).toEqual(
          [],
        );
      else
        expect(
          (await owner.review(item.id, { limit: 1, offset: 0 })).work_item,
        ).toMatchObject({ disposition: "selected" });

      const pendingAgain = await submit(governed, current).catch(
        (error) => error,
      );
      expect(pendingAgain).toMatchObject({ code: "policy_approval_required" });
      await approve(pendingAgain.decision.approval_id, current);
      const loseReply = open({
        ...owner,
        async applyChange(intent) {
          await apply(intent);
          throw Object.assign(
            new Error("Lost the committed override receipt."),
            {
              code: "work_manager_unavailable",
            },
          );
        },
      });
      await expect(submit(loseReply, current)).rejects.toMatchObject({
        code: "work_manager_unavailable",
      });
      if (kind === "blocker") {
        const previous = openPrivateDatabase(state, "work.sqlite3");
        try {
          previous.exec(
            "ALTER TABLE work_change_requests RENAME TO work_override_requests; PRAGMA user_version = 13",
          );
        } finally {
          previous.close();
        }
      }
      const receipt = JSON.parse(
        execFileSync(
          process.execPath,
          [cli, ordinaryAssignment ? "change-assignment" : "override-work"],
          {
            env,
            input: JSON.stringify(current),
            encoding: "utf8",
            timeout: 20_000,
          },
        ),
      );
      expect(receipt).toMatchObject({
        change: current.change,
        activityId: expect.any(String),
        resultingVersion:
          current.change.kind === "blocker"
            ? current.change.expectedBlockerVersion + 1
            : current.change.kind === "assignment" ||
                current.change.kind === "reassign"
              ? current.change.expectedAssignmentVersion + 1
              : current.change.kind === "assign"
                ? 1
                : current.change.expectedVersion + 1,
      });
      expect(await request(current)).toMatchObject({
        structuredContent: receipt,
      });
      await expect(
        submit(governed, { ...current, reason: "Use a different reason" }),
      ).rejects.toMatchObject({ code: "conflict" });
      if (blocker && sibling) {
        expect(await owner.blocker(blocker.id)).toMatchObject({
          active: false,
        });
        expect(await owner.blocker(sibling.id)).toMatchObject({ active: true });
      } else if (change.kind === "assign") {
        expect(receipt.createdAssignment).toMatchObject({
          id: expect.any(String),
          version: 1,
        });
        expect(invokeOwner("list-assignees", seed.workspace, item.id)).toEqual([
          receipt.createdAssignment.id,
        ]);
        expect(
          await owner.assignment(receipt.createdAssignment.id),
        ).toMatchObject({
          workItemId: change.workItemId,
          active: true,
          role: "assignee",
          actorId: change.toActorId,
        });
      } else if (change.kind === "assignment" || change.kind === "reassign") {
        expect(receipt.replacementAssignment).toMatchObject({
          id: expect.any(String),
          version: 1,
        });
        expect(await owner.assignment(change.assignmentId)).toMatchObject({
          active: false,
          version: receipt.resultingVersion,
        });
        expect(
          await owner.assignment(receipt.replacementAssignment.id),
        ).toMatchObject({
          workItemId: change.workItemId,
          active: true,
          role: "assignee",
          actorId: change.toActorId,
        });
        expect(
          await owner.assignment(seed.supervisor.assignment.id),
        ).toMatchObject({
          active: true,
          actorId: change.fromActorId,
        });
      } else
        expect(
          (await owner.review(item.id, { limit: 1, offset: 0 })).work_item,
        ).toMatchObject({
          disposition: "backlog",
          version: receipt.resultingVersion,
        });
    } finally {
      await Promise.all(clients.map((client) => client.close()));
      for (const service of services.reverse()) service.close();
      await sentinel.close();
      await rm(root, { recursive: true, force: true });
    }
  },
  process.platform === "win32" ? 220_000 : 110_000,
);

it.skipIf(!python || !sentinelPython)(
  "fences reviewed acceptance exceptions at the exact owner version and verification digest",
  async () => {
    if (!python) throw new Error("Configure a Work Manager interpreter.");
    const root = await mkdtemp(join(tmpdir(), "work-acceptance-exception-"));
    const directory = join(root, "conductor");
    const database = join(root, "manager.sqlite3");
    const scope = "work:acceptance-exception";
    const runOwner = (...args: string[]) =>
      execFileSync(python, ["-B", fixture, database, ...args], {
        encoding: "utf8",
      });
    const seed = JSON.parse(runOwner("seed-acceptance-exception")) as {
      workspace: string;
      actor: string;
      workItemId: string;
    };
    const owner = localWorkManager({
      python,
      database,
      workspaceId: seed.workspace,
      actorId: seed.actor,
    });
    if (!owner.acceptWithException)
      throw new Error("Expected a review-aware Work Manager owner.");
    const mutate = owner.acceptWithException;
    const sentinel = await startSentinel(root);
    const policy = new SentinelPolicy({
      url: sentinel.url,
      token: sentinel.client,
      project: "fixture-project",
      actor: "fixture-actor",
    });
    const services: WorkService[] = [];
    const open = (workManager = owner) => {
      const service = new WorkService({
        directory,
        scope,
        workManager,
        policy,
      });
      services.push(service);
      return service;
    };
    const primary = open();
    const createRequest = async (key: string) => {
      const {
        workspaceId: _,
        actorId: _actor,
        outcomeResult,
        verificationStatus,
        ...binding
      } = await primary.reviewAcceptanceException({
        workItemId: seed.workItemId,
      });
      expect(outcomeResult).toBe("not_achieved");
      expect(verificationStatus).toBe("failed");
      return {
        key,
        ...binding,
        reason: "Independently reviewed an incomplete result",
      };
    };
    async function approve(request: Awaited<ReturnType<typeof createRequest>>) {
      const pending = await primary
        .acceptWithException(request)
        .catch((error) => error);
      expect(pending).toMatchObject({
        code: "policy_approval_required",
        decision: { approval_id: expect.any(String) },
      });
      const headers = { authorization: `Bearer ${sentinel.operator}` };
      const url = `${sentinel.url}/v1/approvals/${pending.decision.approval_id}`;
      expect(await (await fetch(url, { headers })).json()).toMatchObject({
        request: {
          parameters: {
            work_item_id: request.workItemId,
            expected_version: request.expectedVersion,
            definition_revision: request.definitionRevision,
            outcome_assessment_id: request.outcomeAssessmentId,
            work_result_id: request.resultId,
            verification_digest: request.verificationDigest,
            work_manager_actor_id: seed.actor,
            reason: request.reason,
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
    }
    try {
      const old = await createRequest("old-item-version");
      await approve(old);
      const changedItem = open({
        ...owner,
        acceptWithException: async (request) => {
          runOwner("priority", seed.workspace, seed.workItemId, "high");
          return mutate(request);
        },
      });
      await expect(changedItem.acceptWithException(old)).rejects.toMatchObject({
        code: "VERSION_CONFLICT",
      });
      const oldVerification = await createRequest("old-verification");
      expect(oldVerification.expectedVersion).toBeGreaterThan(
        old.expectedVersion,
      );
      expect(oldVerification.definitionRevision).toBe(old.definitionRevision);
      await approve(oldVerification);
      const changedEvidence = open({
        ...owner,
        acceptWithException: async (request) => {
          runOwner(
            "change-exception-verification",
            seed.workspace,
            seed.workItemId,
          );
          return mutate(request);
        },
      });
      await expect(
        changedEvidence.acceptWithException(oldVerification),
      ).rejects.toMatchObject({ code: "ACCEPTANCE_CONFLICT" });
      const reviewed = await createRequest("exact-exception");
      expect(reviewed.expectedVersion).toBe(oldVerification.expectedVersion);
      expect(reviewed.outcomeAssessmentId).toBe(
        oldVerification.outcomeAssessmentId,
      );
      expect(reviewed.verificationDigest).not.toBe(
        oldVerification.verificationDigest,
      );
      expect(reviewed.expectedAcceptanceId).toBeNull();
      await approve(reviewed);
      const loseReply = open({
        ...owner,
        acceptWithException: async (request) => {
          await mutate(request);
          throw Object.assign(
            new Error("The exact acceptance exception reply was lost"),
            { code: "work_manager_unavailable" },
          );
        },
      });
      await expect(
        loseReply.acceptWithException(reviewed),
      ).rejects.toMatchObject({ code: "work_manager_unavailable" });
      runOwner("withdraw-exception", seed.workspace, seed.workItemId);
      const recovered = await open().acceptWithException(reviewed);
      expect(recovered).toMatchObject({
        state: "accepted_with_exception",
        actorId: seed.actor,
        outcomeAssessmentId: reviewed.outcomeAssessmentId,
        resultId: reviewed.resultId,
        verificationDigest: reviewed.verificationDigest,
        acceptanceId: expect.any(String),
        activityId: expect.any(String),
      });
      expect(await owner.lifecycle(seed.workItemId)).toMatchObject({
        state: "pending",
        version: reviewed.expectedVersion,
      });
      expect(
        (await owner.review(seed.workItemId, { limit: 1, offset: 0 }))
          .acceptance.state,
      ).toBe("stale");
      await expect(
        primary.acceptWithException({
          ...reviewed,
          reason: "Different reason",
        }),
      ).rejects.toMatchObject({ code: "conflict" });
      const env = {
        ...process.env,
        CONDUCTOR_STATE_DIR: directory,
        CONDUCTOR_WORK_SCOPE: scope,
        CONDUCTOR_WORK_MANAGER_PYTHON: python,
        CONDUCTOR_WORK_MANAGER_DATABASE: database,
        CONDUCTOR_WORK_MANAGER_WORKSPACE: seed.workspace,
        CONDUCTOR_WORK_MANAGER_ACTOR: seed.actor,
        CONDUCTOR_SENTINEL_URL: sentinel.url,
        CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
        CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
        CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
        CONDUCTOR_MCP_GROUPS: "work",
      };
      const cli = fileURLToPath(
        new URL("../packages/orchestration/work/dist/cli.js", import.meta.url),
      );
      expect(
        JSON.parse(
          execFileSync(process.execPath, [cli, "accept-with-exception"], {
            env,
            input: JSON.stringify(reviewed),
            encoding: "utf8",
            timeout: 10_000,
          }),
        ),
      ).toEqual(recovered);
      const mcp = new Client({
        name: "acceptance-exception-fixture",
        version: "1",
      });
      try {
        await mcp.connect(
          new StdioClientTransport({
            command: process.execPath,
            args: [
              fileURLToPath(
                new URL(
                  "../packages/mcps/dist/orchestration.js",
                  import.meta.url,
                ),
              ),
            ],
            env,
          }),
        );
        expect(
          await mcp.callTool({
            name: "accept_work_outcome_with_exception",
            arguments: reviewed,
          }),
        ).toMatchObject({ structuredContent: recovered });
      } finally {
        await mcp.close();
      }
    } finally {
      for (const service of services.reverse()) service.close();
      await sentinel.close();
      await rm(root, { recursive: true, force: true });
    }
  },
  recoveryTimeout(60_000, 240_000),
);

it.skipIf(!python || !sentinelPython)(
  "governs accepted reopen through CLI and MCP and recovers the exact owner receipt",
  async () => {
    if (!python) throw new Error("Configure a Work Manager interpreter.");
    const root = await mkdtemp(join(tmpdir(), "work-reopen-"));
    const state = join(root, "conductor");
    const database = join(root, "manager.sqlite3");
    const scope = "work:reopen-fixture";
    const invokeOwner = (...args: string[]) =>
      execFileSync(python, ["-B", fixture, database, ...args], {
        encoding: "utf8",
      });
    const seed = JSON.parse(invokeOwner("seed-reopen")) as {
      workspace: string;
      actor: string;
      workItemId: string;
      acceptanceId: string;
      expectedVersion: number;
    };
    const owner = localWorkManager({
      python,
      database,
      workspaceId: seed.workspace,
      actorId: seed.actor,
    });
    if (!owner.reopen) throw new Error("Expected a governed reopen owner.");
    const actualReopen = owner.reopen;
    const sentinel = await startSentinel(root);
    const policy = {
      url: sentinel.url,
      token: sentinel.client,
      project: "fixture-project",
      actor: "fixture-actor",
    };
    const service = (workManager = owner, enforcement?: SentinelPolicy) =>
      new WorkService({
        directory: state,
        scope,
        workManager,
        policy: enforcement,
      });
    const command = {
      key: "old-acceptance",
      workItemId: seed.workItemId,
      acceptanceId: seed.acceptanceId,
      expectedVersion: seed.expectedVersion,
      reason: "Reevaluate the reported regression",
    };
    const unconfigured = service();
    const governed = service(owner, new SentinelPolicy(policy));
    async function approve(request: typeof command) {
      const pending = await governed.reopen(request).catch((error) => error);
      expect(pending).toMatchObject({ code: "policy_approval_required" });
      const headers = { authorization: `Bearer ${sentinel.operator}` };
      const url = `${sentinel.url}/v1/approvals/${pending.decision.approval_id}`;
      const approval = await (await fetch(url, { headers })).json();
      expect(approval.request.parameters).toMatchObject({
        acceptance_id: request.acceptanceId,
        work_item_id: request.workItemId,
        expected_version: request.expectedVersion,
        reason: request.reason,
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
      return new SentinelPolicy({
        ...policy,
        approval: {
          operationKey: approval.request.parameters.operation_key,
          approvalId: approval.approval_id,
        },
      });
    }
    try {
      await expect(unconfigured.reopen(command)).rejects.toMatchObject({
        code: "policy_required",
      });
      await expect(
        governed.reopen({ ...command, reason: "  " }),
      ).rejects.toThrow();
      const oldApproval = await approve(command);
      let replacement = "";
      const raced = service(
        {
          ...owner,
          reopen: async (input) => {
            const newer = JSON.parse(
              invokeOwner(
                "replace-acceptance",
                seed.workspace,
                seed.workItemId,
                seed.acceptanceId,
              ),
            );
            expect(newer.expectedVersion).toBe(seed.expectedVersion);
            replacement = newer.acceptanceId;
            return actualReopen(input);
          },
        },
        oldApproval,
      );
      try {
        await expect(raced.reopen(command)).rejects.toMatchObject({
          code: "ACCEPTANCE_CONFLICT",
        });
        const unchanged = await owner.lifecycle(seed.workItemId);
        expect(unchanged).toMatchObject({
          version: seed.expectedVersion,
          state: "completed",
        });
      } finally {
        raced.close();
      }
      const current = {
        ...command,
        key: "approved-reopen",
        acceptanceId: replacement,
      };
      const allow = await approve(current);
      const loseReply = service(
        {
          ...owner,
          reopen: async (input) => {
            await actualReopen(input);
            throw Object.assign(new Error("Lost the committed owner reply"), {
              code: "work_manager_unavailable",
            });
          },
        },
        allow,
      );
      try {
        await expect(loseReply.reopen(current)).rejects.toMatchObject({
          code: "work_manager_unavailable",
        });
      } finally {
        loseReply.close();
      }
      invokeOwner("complete", seed.workspace, seed.workItemId);
      const recoveredService = service(owner, new SentinelPolicy(policy));
      const reopened = await recoveredService
        .reopen(current)
        .finally(() => recoveredService.close());
      expect(reopened).toMatchObject({
        workItemId: seed.workItemId,
        acceptanceId: replacement,
        expectedVersion: seed.expectedVersion,
        version: seed.expectedVersion + 1,
        state: "pending",
        activityId: expect.any(String),
      });
      const env = {
        ...process.env,
        CONDUCTOR_STATE_DIR: state,
        CONDUCTOR_WORK_SCOPE: scope,
        CONDUCTOR_WORK_MANAGER_PYTHON: python,
        CONDUCTOR_WORK_MANAGER_DATABASE: database,
        CONDUCTOR_WORK_MANAGER_WORKSPACE: seed.workspace,
        CONDUCTOR_WORK_MANAGER_ACTOR: seed.actor,
        CONDUCTOR_SENTINEL_URL: sentinel.url,
        CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
        CONDUCTOR_SENTINEL_PROJECT: policy.project,
        CONDUCTOR_SENTINEL_ACTOR: policy.actor,
        CONDUCTOR_MCP_GROUPS: "work",
      };
      const cli = fileURLToPath(
        new URL("../packages/orchestration/work/dist/cli.js", import.meta.url),
      );
      expect(
        JSON.parse(
          execFileSync(process.execPath, [cli, "reopen"], {
            env,
            input: JSON.stringify(current),
            encoding: "utf8",
            timeout: 10_000,
          }),
        ),
      ).toEqual(reopened);
      const client = new Client({ name: "work-reopen-fixture", version: "1" });
      try {
        await client.connect(
          new StdioClientTransport({
            command: process.execPath,
            args: [
              fileURLToPath(
                new URL(
                  "../packages/mcps/dist/orchestration.js",
                  import.meta.url,
                ),
              ),
            ],
            env,
          }),
        );
        expect(
          await client.callTool({
            name: "reopen_work_item",
            arguments: current,
          }),
        ).toMatchObject({ structuredContent: reopened });
      } finally {
        await client.close();
      }
      expect(await owner.lifecycle(seed.workItemId)).toMatchObject({
        version: seed.expectedVersion + 2,
        state: "completed",
      });
      await expect(
        governed.reopen({
          ...current,
          reason: "Another reason for the same key",
        }),
      ).rejects.toMatchObject({ code: "conflict" });
    } finally {
      unconfigured.close();
      governed.close();
      await sentinel.close();
      await rm(root, { recursive: true, force: true });
    }
  },
  recoveryTimeout(45_000, 240_000),
);

it.skipIf(!python || !runner || !irCliPath)(
  "recovers an accepted execution and reconciles its result through the original Work Manager item",
  async () => {
    if (!python || !runner || !irCliPath)
      throw new Error("Configure the Work Manager, Runner and IR fixtures");
    const root = await mkdtemp(join(tmpdir(), "wk-"));
    const database = join(root, "manager.sqlite3");
    const runnerHome = join(root, "runner");
    const state = join(root, "conductor");
    const scope = "work:fixture";
    const runnerRoute = "fixture-runner";
    const owner = spawn(runner, ["--home", runnerHome, "serve"], {
      stdio: "ignore",
    });
    const exited = once(owner, "exit");
    const resources: (() => void)[] = [];
    const close = () => {
      while (resources.length) resources.pop()?.();
    };
    try {
      const seed = JSON.parse(
        execFileSync(python, ["-B", fixture, database, "seed-project"], {
          encoding: "utf8",
        }),
      );
      const workManager = localWorkManager({
        python,
        database,
        workspaceId: seed.workspace,
        actorId: seed.actor,
      });
      const request = localRunnerTransport(join(runnerHome, "runner.sock"));
      await vi.waitFor(
        async () =>
          expect(await request({ op: "health" })).toMatchObject({
            protocol: 1,
          }),
        { timeout: 5_000 },
      );
      const definitions = openLocalWorkflowDefinitions({
        directory: join(root, "definitions"),
        scope,
        irCliPath,
      });
      const { reference } = await definitions.publish({
        definitionId: "report",
        source: JSON.stringify({
          ir_version: "0.1",
          name: "work_report",
          inputs: { note: { type: { kind: "string" } } },
          body: { kind: "sequence", steps: [] },
          outputs: {
            report: {
              type: { kind: "string" },
              value: { kind: "ref", source: "input", name: "note" },
            },
          },
        }),
      });
      resources.push(() => definitions.close());
      let lost = false;
      const transport = vi.fn<typeof request>(async (value) => {
        if (lost)
          throw new RunnerTransportError(
            "Lost fixture connection",
            "runner_connection",
          );
        const reply = await request(value);
        if (value.op === "submit") {
          lost = true;
          throw new RunnerTransportError(
            "Lost the accepted Runner reply",
            "runner_connection",
          );
        }
        return reply;
      });
      const open = (
        send: typeof request,
        manager = workManager,
        policy?: SentinelPolicy,
      ) => {
        const journal = new OperationJournal(state);
        resources.push(() => journal.close());
        const workflows = new WorkflowControl({
          scope,
          journal,
          route: { id: runnerRoute, request: send },
          definitions,
        });
        const work = new WorkService({
          directory: state,
          scope,
          workManager: manager,
          runnerRoute,
          workflows,
          policy,
        });
        resources.push(() => work.close());
        return work;
      };
      const work = open(transport);
      expect(await workManager.capture(seed.blocked.id)).toMatchObject({
        actionable: false,
        readiness: { unsatisfied: 1 },
        prerequisites: [{ workItemId: seed.prerequisite }],
      });
      const command = {
        key: "review-report",
        workspaceId: seed.workspace,
        workItemId: seed.ready.id,
        expectedVersion: seed.ready.version,
        target: {
          kind: "workflow" as const,
          reference,
          inputs: { note: "Work result" },
        },
      };
      await expect(
        work.run({
          ...command,
          key: "blocked",
          workItemId: seed.blocked.id,
          expectedVersion: seed.blocked.version,
        }),
      ).rejects.toMatchObject({ code: "not_actionable" });
      await expect(
        work.run({
          ...command,
          key: "stale",
          expectedVersion: command.expectedVersion + 1,
        }),
      ).rejects.toMatchObject({ code: "version_conflict" });
      let captures = 0;
      const raced = open(transport, {
        ...workManager,
        async capture(id) {
          if (++captures === 2)
            execFileSync(python, [
              "-B",
              fixture,
              database,
              "block",
              seed.workspace,
              id,
            ]);
          return workManager.capture(id);
        },
      });
      try {
        await expect(
          raced.run({
            ...command,
            key: "race",
            workItemId: seed.race.id,
            expectedVersion: seed.race.version,
          }),
        ).rejects.toMatchObject({
          code: expect.stringMatching(/^(not_actionable|version_conflict)$/),
        });
      } finally {
        resources.pop()?.();
        resources.pop()?.();
      }
      expect(captures).toBe(2);
      expect(transport).not.toHaveBeenCalled();
      execFileSync(python, [
        "-B",
        fixture,
        database,
        "complete",
        seed.workspace,
        seed.prerequisite,
      ]);
      expect(await workManager.capture(seed.blocked.id)).toMatchObject({
        actionable: true,
        readiness: { ready: true },
      });
      await expect(work.run(command)).rejects.toMatchObject({
        code: "runner_connection",
      });
      expect(transport.mock.calls.map(([value]) => value.op)).toEqual([
        "submit",
        "lookup",
      ]);

      // Keep the registry open while reopening both Conductor journals.
      resources.pop()?.();
      resources.pop()?.();
      const resumedTransport = vi.fn(request);
      const reopened = open(resumedTransport);
      await expect(
        reopened.run({ ...command, key: "already-reserved" }),
      ).rejects.toMatchObject({ code: "already_reserved" });
      execFileSync(python, [
        "-B",
        fixture,
        database,
        "edit",
        seed.workspace,
        seed.ready.id,
      ]);
      const recovered = await reopened.run(command);
      expect(recovered).toMatchObject({
        context: {
          criteria: [{ title: "Report exists", required: true }],
          ancestors: [
            {
              workItemId: seed.project,
              title: "Report project",
              typeKey: "project",
              expectedOutcome: "Publish the reviewed report",
            },
          ],
          version: seed.ready.version,
        },
        reference: {
          jobId: expect.stringMatching(/^JOB-/),
          route: runnerRoute,
        },
      });
      expect((await reopened.run(command)).reference).toEqual(
        recovered.reference,
      );
      expect(
        resumedTransport.mock.calls.every(([value]) => value.op !== "submit"),
      ).toBe(true);
      await vi.waitFor(async () =>
        expect(await reopened.inspect(command.key)).toMatchObject({
          attempt: { reference: recovered.reference },
          state: "completed",
          result: { result: { report: "Work result" } },
        }),
      );
      const actual = await workManager.capture(seed.ready.id);
      expect(actual).toMatchObject({
        description: "Operator edited the work",
        actionable: true,
      });
      expect(actual.version).toBeGreaterThan(seed.ready.version);
      expect(actual.definitionRevision).toBeGreaterThan(
        recovered.context.definitionRevision,
      );
      await expect(reopened.sync({ key: command.key })).resolves.toMatchObject({
        writeback: { state: "conflict", code: "VERSION_CONFLICT" },
      });
      await expect(
        reopened.sync({ key: command.key, expectedVersion: actual.version }),
      ).resolves.toMatchObject({
        writeback: { state: "conflict", code: "DEFINITION_REVISION_MISMATCH" },
        result: { id: recovered.reference?.jobId },
      });

      const cli = fileURLToPath(
        new URL("../packages/orchestration/work/dist/cli.js", import.meta.url),
      );
      const env = {
        ...process.env,
        CONDUCTOR_WORK_MANAGER_PYTHON: python,
        CONDUCTOR_WORK_MANAGER_DATABASE: database,
        CONDUCTOR_WORK_MANAGER_WORKSPACE: seed.workspace,
        CONDUCTOR_WORK_MANAGER_ACTOR: seed.actor,
        CONDUCTOR_WORKFLOW_SCOPE: scope,
        CONDUCTOR_STATE_DIR: state,
        WORKFLOW_RUNNER_HOME: runnerHome,
        CONDUCTOR_WORKFLOW_ROUTE: runnerRoute,
        CONDUCTOR_WORKFLOW_DEFINITIONS_HOME: join(root, "definitions"),
        CONDUCTOR_IR_CLI: irCliPath,
      };
      const invoke = (name: string, args: object) =>
        JSON.parse(
          execFileSync(process.execPath, [cli, name], {
            input: JSON.stringify(args),
            encoding: "utf8",
            env,
            timeout: process.platform === "win32" ? 60_000 : 15_000,
          }),
        );
      const client = new Client({ name: "work-mcp-fixture", version: "1.0.0" });
      try {
        await client.connect(
          new StdioClientTransport({
            command: process.execPath,
            args: [
              fileURLToPath(
                new URL(
                  "../packages/mcps/dist/orchestration.js",
                  import.meta.url,
                ),
              ),
            ],
            env: {
              ...env,
              CONDUCTOR_MCP_GROUPS: "work,operations",
              CONDUCTOR_OPERATIONS_SCOPE: scope,
              CONDUCTOR_WORK_SCOPE: scope,
            },
          }),
        );
        const tools = (await client.listTools()).tools;
        const run = tools.find(({ name }) => name === "run_work_item");
        expect(run?.inputSchema.properties).not.toHaveProperty("workspaceId");
        expect(
          await client.callTool({
            name: "inspect_work_attempt",
            arguments: { key: command.key },
          }),
        ).toMatchObject({
          structuredContent: {
            attempt: { reference: recovered.reference },
            state: "completed",
          },
        });
        const { workspaceId: _, ...inputs } = command;
        const workflows = await client.callTool({
          name: "list_operations",
          arguments: { kind: "workflow" },
        });
        const views = workflows.structuredContent?.operations as
          | { id: string; externalId?: string; owner: { route: string } }[]
          | undefined;
        const job = views?.find(
          (view) => view.externalId === recovered.reference?.jobId,
        );
        if (!job)
          throw new Error(
            "Expected a durable view of the recovered Runner job.",
          );
        expect(
          await client.callTool({
            name: "inspect_operation",
            arguments: { id: job.id },
          }),
        ).toMatchObject({ structuredContent: { phase: "completed" } });
        expect(
          await client.callTool({
            name: "list_operations",
            arguments: {
              kind: "work",
              related: {
                kind: "runner_job",
                route: job.owner.route,
                id: job.externalId,
              },
            },
          }),
        ).toMatchObject({
          structuredContent: { operations: [{ key: command.key }] },
        });
        expect(
          await client.callTool({ name: "run_work_item", arguments: inputs }),
        ).toMatchObject({
          structuredContent: { reference: recovered.reference },
        });
      } finally {
        await client.close();
      }
      const ready = invoke("inspect-item", { workItemId: seed.blocked.id });
      expect(ready).toMatchObject({
        actionable: true,
        prerequisites: [{ workItemId: seed.prerequisite, reason: null }],
      });
      expect(
        invoke("inspect-assignment", { assignmentId: seed.assignment.id }),
      ).toMatchObject({
        ...seed.assignment,
        active: true,
        workItemId: seed.blocked.id,
      });
      const assignment = {
        id: seed.assignment.id,
        expectedVersion: seed.assignment.version,
      };
      await expect(
        reopened.run({ ...command, key: "wrong-assignment-item", assignment }),
      ).rejects.toMatchObject({ code: "assignment_scope" });
      await expect(
        reopened.run({
          ...command,
          key: "stale-assignment",
          workItemId: seed.blocked.id,
          expectedVersion: ready.version,
          assignment: {
            ...assignment,
            expectedVersion: assignment.expectedVersion + 1,
          },
        }),
      ).rejects.toMatchObject({ code: "assignment_conflict" });
      let assignmentReads = 0;
      const changedBeforeLaunch = open(resumedTransport, {
        ...workManager,
        async assignment(id) {
          if (++assignmentReads === 2) {
            execFileSync(python, [
              "-B",
              fixture,
              database,
              "edit-assignment",
              seed.workspace,
              seed.blocked.id,
              id,
            ]);
          }
          return workManager.assignment(id);
        },
      });
      const outdated = {
        ...command,
        key: "assignment-changed",
        workItemId: seed.blocked.id,
        expectedVersion: ready.version,
        assignment,
      };
      await expect(changedBeforeLaunch.run(outdated)).rejects.toMatchObject({
        code: "assignment_conflict",
      });
      expect(assignmentReads).toBe(2);
      expect(await changedBeforeLaunch.inspect(outdated.key)).toMatchObject({
        attempt: { admissionState: "rejected" },
        state: null,
      });
      expect(
        resumedTransport.mock.calls.every(([value]) => value.op !== "submit"),
      ).toBe(true);
      resources.pop()?.();
      resources.pop()?.();
      const updatedAssignment = await workManager.assignment(assignment.id);
      const admitted = invoke("run", {
        ...command,
        key: "after-prerequisite",
        workItemId: seed.blocked.id,
        expectedVersion: ready.version,
        assignment: {
          ...assignment,
          expectedVersion: updatedAssignment.version,
        },
      });
      expect(admitted.context.assignment).toMatchObject({
        id: seed.assignment.id,
        version: updatedAssignment.version,
        workItemId: seed.blocked.id,
        role: "assignee",
      });
      expect(admitted.reference.jobId).not.toBe(recovered.reference?.jobId);
      expect(invoke("inspect", { key: "after-prerequisite" })).toMatchObject({
        attempt: { reference: admitted.reference },
      });
      const key = "after-prerequisite";
      await vi.waitFor(async () =>
        expect(await reopened.inspect(key)).toMatchObject({
          state: "completed",
          writeback: { state: "pending" },
        }),
      );
      const edit = (operation: string, ...args: string[]) =>
        JSON.parse(
          execFileSync(
            python,
            [
              "-B",
              fixture,
              database,
              operation,
              seed.workspace,
              seed.blocked.id,
              ...args,
            ],
            { encoding: "utf8" },
          ),
        );
      const operator = edit("priority", "high");
      expect(operator.definitionRevision).toBe(ready.definitionRevision);
      expect(invoke("sync", { key })).toMatchObject({
        writeback: { state: "conflict", code: "VERSION_CONFLICT" },
        result: { id: admitted.reference.jobId },
      });
      const edited = edit("results");
      expect(edited).toMatchObject({
        completed: false,
        priority: "high",
        results: [],
      });
      const offline = vi
        .fn<typeof request>()
        .mockRejectedValue(
          new RunnerTransportError("Runner is offline", "runner_connection"),
        );
      const lostWriteback = open(offline, {
        ...workManager,
        async recordResult(input) {
          await workManager.recordResult(input);
          throw Object.assign(new Error("Lost the Work Manager reply"), {
            code: "work_manager_unavailable",
          });
        },
      });
      expect(
        await lostWriteback.sync({ key, expectedVersion: operator.version }),
      ).toMatchObject({ writeback: { state: "unavailable" } });
      expect(offline).not.toHaveBeenCalled();
      resources.pop()?.();
      resources.pop()?.();
      const acceptedResult = edit("results");
      expect(acceptedResult).toEqual({
        ...edited,
        results: [
          {
            id: expect.any(String),
            references: [
              {
                uri: `urn:aixand:conductor:work-attempt:${admitted.id}`,
                anchor: admitted.reference.jobId,
              },
            ],
          },
        ],
      });
      const laterEdit = edit("priority", "critical");
      expect(invoke("sync", { key })).toMatchObject({
        writeback: {
          state: "recorded",
          receipt: { resultId: acceptedResult.results[0].id },
        },
        result: { id: admitted.reference.jobId },
      });
      expect(edit("results")).toEqual({
        ...acceptedResult,
        version: laterEdit.version,
        priority: "critical",
      });
      expect(
        resumedTransport.mock.calls.every(([value]) => value.op !== "submit"),
      ).toBe(true);
      const dispatchKey = "workflow-from-events";
      expect(
        invoke("schedule-dispatch", {
          key: dispatchKey,
          onWorkChange: true,
          concurrency: 1,
          routes: [{ workItemId: seed.supervisor.id, target: command.target }],
        }),
      ).toMatchObject({ schedule: { nextDue: null, enabled: true } });
      const ticked = invoke("tick-dispatch", { key: dispatchKey });
      expect(ticked).toMatchObject({
        occurrences: [
          {
            eventKey: "work-manager-rescan:initial:initial",
            state: "admitted",
          },
        ],
        active: [{ workItemId: seed.supervisor.id }],
      });
      expect(invoke("inspect", { key: ticked.active[0].key })).toMatchObject({
        attempt: { reference: { jobId: expect.stringMatching(/^JOB-/) } },
      });
      expect(
        invoke("inspect-dispatch", {
          key: dispatchKey,
          after: ticked.occurrences[0].sequence,
        }),
      ).toMatchObject({ occurrences: [] });
      if (sentinelPython) {
        const sentinel = await startSentinel(root);
        try {
          const governedDatabase = join(root, "governed-work.sqlite3");
          const runOwner = (action: string, ...args: string[]) =>
            JSON.parse(
              execFileSync(
                python,
                ["-B", fixture, governedDatabase, action, ...args],
                { encoding: "utf8" },
              ),
            );
          const governedSeed = runOwner("seed");
          const manager = localWorkManager({
            python,
            database: governedDatabase,
            workspaceId: governedSeed.workspace,
            actorId: governedSeed.actor,
          });
          const policyOptions = {
            url: sentinel.url,
            token: sentinel.client,
            project: "fixture-project",
            actor: "fixture-actor",
          };
          const send = vi.fn(request);
          const governed = open(
            send,
            manager,
            new SentinelPolicy(policyOptions),
          );
          const run = {
            ...command,
            key: "governed-work",
            workspaceId: governedSeed.workspace,
            workItemId: governedSeed.ready.id,
            expectedVersion: governedSeed.ready.version,
          };
          await expect(
            governed.run({
              ...run,
              key: "denied-work",
              target: {
                ...run.target,
                reference: {
                  ...run.target.reference,
                  definitionId: "forbidden",
                },
              },
            }),
          ).rejects.toMatchObject({ code: "policy_denied" });
          expect(
            send.mock.calls.filter(([message]) => message.op === "submit"),
          ).toHaveLength(0);
          const started = await governed.run(run);
          expect(
            send.mock.calls.filter(([message]) => message.op === "submit"),
          ).toHaveLength(1);
          expect((await governed.run(run)).reference).toEqual(
            started.reference,
          );
          await expect
            .poll(() => governed.inspect(run.key))
            .toMatchObject({ state: "completed" });
          expect(await governed.sync({ key: run.key })).toMatchObject({
            writeback: { state: "recorded" },
          });
          const ownerFacts = (action: string) =>
            runOwner(action, run.workspaceId, run.workItemId);
          const before = ownerFacts("results");
          const progress = {
            key: run.key,
            expectedVersion: before.version,
            reportKey: "approved-progress",
            percent: 60,
          };
          await expect(
            governed.syncProgress({
              ...progress,
              reportKey: "denied-progress",
              percent: 80,
            }),
          ).rejects.toMatchObject({ code: "policy_denied" });
          expect(ownerFacts("results").percent).toBe(before.percent);
          expect(await governed.syncProgress(progress)).toMatchObject({
            writeback: { state: "recorded", receipt: { percent: 60 } },
          });
          const { acceptanceId } = ownerFacts("verify");
          expect(await governed.review({ key: run.key })).toMatchObject({
            outcome: { verification: { status: "verified" } },
          });
          const decision = {
            key: run.key,
            decisionKey: "approved-completion",
            expectedVersion: ownerFacts("results").version,
            acceptanceId,
            reason: "Complete the verified workflow report.",
          };
          const pending = await governed
            .complete(decision)
            .catch((error) => error);
          expect(pending).toMatchObject({
            code: "policy_approval_required",
            decision: { approval_id: expect.any(String) },
          });
          expect(ownerFacts("results").completed).toBe(false);
          const operatorHeaders = {
            authorization: `Bearer ${sentinel.operator}`,
          };
          const approvalUrl = `${sentinel.url}/v1/approvals/${pending.decision.approval_id}`;
          const approval = await (
            await fetch(approvalUrl, { headers: operatorHeaders })
          ).json();
          expect(
            (
              await fetch(`${approvalUrl}/review`, {
                method: "POST",
                headers: {
                  ...operatorHeaders,
                  "content-type": "application/json",
                },
                body: JSON.stringify({ resolution: "approved" }),
              })
            ).status,
          ).toBe(200);
          const approver = open(
            send,
            manager,
            new SentinelPolicy({
              ...policyOptions,
              approval: {
                operationKey: approval.request.parameters.operation_key,
                approvalId: approval.approval_id,
              },
            }),
          );
          await expect(
            approver.complete({
              ...decision,
              reason: "Different completion reason.",
            }),
          ).rejects.toMatchObject({ code: "policy_denied" });
          const completed = await approver.complete(decision);
          expect(completed).toMatchObject({ completed: true, acceptanceId });
          expect(await governed.complete(decision)).toEqual(completed);
          expect(governed.operationReceipts(run.key)?.policyDecisions).toEqual(
            expect.arrayContaining([
              expect.objectContaining({
                operation: "work.run",
                effect: "ALLOW",
              }),
              expect.objectContaining({
                operation: "work.report_progress",
                effect: "DENY",
              }),
              expect.objectContaining({
                operation: "work.complete",
                effect: "ALLOW",
              }),
            ]),
          );
          await definitions.retire({
            reference,
            reason: "Prevent new Work dispatches of this revision.",
          });
          const retired = {
            ...run,
            key: "retired-work",
            workItemId: governedSeed.race.id,
            expectedVersion: governedSeed.race.version,
          };
          await expect(governed.run(retired)).rejects.toMatchObject({
            code: "definition_retired",
            details: { sealed: true },
          });
          expect(await governed.inspect(retired.key)).toMatchObject({
            attempt: {
              admissionState: "rejected",
              reference: null,
              admissionError: { code: "definition_retired" },
            },
          });
          await expect(governed.run(retired)).rejects.toMatchObject({
            code: "definition_retired",
          });
          expect(
            send.mock.calls.filter(([message]) => message.op === "submit"),
          ).toHaveLength(1);
        } finally {
          await sentinel.close();
        }
      }
    } finally {
      close();
      if (owner.exitCode === null && owner.signalCode === null)
        owner.kill("SIGTERM");
      await exited;
      await rm(root, { recursive: true, force: true });
    }
  },
  recoveryTimeout(180_000, 1_080_000),
);
