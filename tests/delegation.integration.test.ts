import { execFileSync, spawn } from "node:child_process";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { Client } from "@modelcontextprotocol/client";
import { StdioClientTransport } from "@modelcontextprotocol/client/stdio";
import { expect, it, vi } from "vitest";
import {
  SentinelPolicy,
  SentinelPolicyError,
} from "../packages/core/operations/dist/sentinel.js";
import {
  ManagerHost,
  ManagerHostError,
} from "../packages/integrations/manager-suite/dist/index.js";
import { AutomationService } from "../packages/orchestration/automation/dist/index.js";
import {
  delegationReportSource,
  scheduledConversation,
} from "../packages/orchestration/automation-host/dist/targets.js";
import { ConversationService } from "../packages/orchestration/conversation/dist/index.js";
import { DelegationService } from "../packages/orchestration/delegation/dist/index.js";
import { OperationManagement } from "../packages/orchestration/operation-management/dist/index.js";
import { delegationOperations } from "../packages/orchestration/operation-management/dist/sources.js";
import { sentinelPython, startSentinel } from "./fixtures/sentinel.js";

const python = process.env.CONDUCTOR_FIXTURE_PYTHON;
const suite = process.env.CONDUCTOR_SUITE_ROOT;

it.skipIf(!python || !suite || !sentinelPython)(
  "holds project delegation capacity until an exact owner turn settles and counts replacements",
  async () => {
    if (!python || !suite || !sentinelPython)
      throw new Error("Configure the delegation and Sentinel fixtures.");
    const root = await mkdtemp(join(tmpdir(), "delegation-capacity-"));
    const sentinel = await startSentinel(root);
    const fixture = fileURLToPath(
      new URL("./fixtures/manager-host.py", import.meta.url),
    );
    const child = spawn(python, ["-B", fixture, suite, "--delegation"], {
      stdio: ["pipe", "pipe", "inherit"],
    });
    const closed = new Promise((resolve, reject) => {
      child.once("close", resolve);
      child.once("error", reject);
    });
    const lines = createInterface({ input: child.stdout })[
      Symbol.asyncIterator
    ]();
    let service: DelegationService | undefined;
    try {
      const line = await lines.next();
      if (line.done)
        throw new Error("The delegation host exited during startup.");
      const { descriptor, workspace } = JSON.parse(line.value);
      execFileSync(sentinelPython, [
        "-c",
        `
from pathlib import Path
import sys
from sentinel import Sentinel

sentinel = Sentinel(Path(sys.argv[1]) / "sentinel.sqlite3")
project = "fixture-project"
sentinel.set_delegation_capacity(project, project_active=1, group_active=1, members=2, attempts=3, reason="One live turn across groups.")
for action in ("assign_group", "assign", "reassign", "cancel"):
    document = {"schema_version": 1, "id": "verify-capacity-" + action, "scope": {"type":"project", "id":project},
        "operation": "delegation." + action, "rules": [{"id":"allow-delegation", "effect":"ALLOW",
            "reason":"Allow this scoped delegation.", "when":{"field":"resource_id", "op":"exists"}}]}
    draft = sentinel.save_draft(document)
    sentinel.publish(document["id"], expected_generation=draft["draft_generation"])
`,
        root,
      ]);
      const owner = await ManagerHost.connect(descriptor, 5000);
      const policy = new SentinelPolicy({
        url: sentinel.url,
        token: sentinel.client,
        project: "fixture-project",
        actor: "fixture-actor",
      });
      const options = { owner, stateDirectory: root, workspace, policy };
      const member = {
        provider: "codex",
        environmentId: "fixture-env",
        cwd: ".",
        objective: "hold",
      } as const;
      const group = {
        operationId: "limited-group",
        concurrency: 1,
        assignments: [member, member],
      };
      const other = {
        operationId: "other-group",
        concurrency: 1,
        assignments: [member],
      };
      service = await DelegationService.open(options);
      child.stdin.write("drop-assignment-receipt\n");
      const dropping = await lines.next();
      if (dropping.done)
        throw new Error("The owner could not drop its first reply.");
      expect(JSON.parse(dropping.value)).toMatchObject({
        command: "drop-assignment-receipt",
        launches: 0,
      });
      const initial = await service.assignGroup(group);
      expect(initial.members.map(({ status }) => status)).toEqual([
        "uncertain",
        "queued",
      ]);
      expect((await service.assignGroup(other)).members[0]?.status).toBe(
        "queued",
      );
      service.close();
      for (const [actor, token, code] of [
        ["another-actor", sentinel.client, "authority_changed"],
        ["fixture-actor", sentinel.operator, "policy_unavailable"],
      ] as const) {
        const otherCaller = await DelegationService.open({
          ...options,
          policy: new SentinelPolicy({
            url: sentinel.url,
            project: "fixture-project",
            actor,
            token,
          }),
        });
        try {
          await expect(otherCaller.assignGroup(group)).rejects.toMatchObject({
            code,
          });
          const queued = initial.members[1];
          if (!queued) throw new Error("Missing queued assignment");
          await expect(
            otherCaller.assign({ ...member, operationId: queued.operationId }),
          ).rejects.toMatchObject({ code });
        } finally {
          otherCaller.close();
        }
      }
      service = await DelegationService.open(options);
      const recovered = await service.assignGroup(group);
      expect(recovered.members.map(({ status }) => status)).toEqual([
        "completed",
        "queued",
      ]);
      const first = recovered.members[0];
      if (!first?.assignmentId || !first.attemptId)
        throw new Error("Missing owner attempt.");

      async function cancel(member: typeof first, operationId: string) {
        if (!service || !member?.assignmentId || !member.attemptId)
          throw new Error("Missing owner attempt to cancel.");
        const assignmentId = member.assignmentId;
        const input = {
          assignmentId,
          attemptId: member.attemptId,
          operationId,
        };
        try {
          await service.cancelAssignment(input);
        } catch (error) {
          if (
            !(error instanceof SentinelPolicyError) ||
            error.code !== "policy_approval_required" ||
            !error.decision?.approval_id
          )
            throw error;
          const approvalId = error.decision.approval_id;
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
          expect(reviewed.status, await reviewed.text()).toBe(200);
          const approved = await DelegationService.open({
            ...options,
            policy: new SentinelPolicy({
              url: sentinel.url,
              actor: "fixture-actor",
              project: "fixture-project",
              token: sentinel.client,
              approval: { operationKey: operationId, approvalId },
            }),
          });
          try {
            await approved.cancelAssignment(input);
          } finally {
            approved.close();
          }
        }
        await vi.waitFor(async () =>
          expect(await owner.inspectDelegation(assignmentId)).toMatchObject({
            execution_outcome: "cancelled",
          }),
        );
      }
      await cancel(first, "cancel-first");
      await service.cancelAssignment({
        assignmentId: first.assignmentId,
        attemptId: first.attemptId,
        operationId: "cancel-first",
      });
      const resumed = await service.assignGroup(group);
      expect(resumed.members.map(({ status }) => status)).toEqual([
        "completed",
        "completed",
      ]);
      expect((await service.assignGroup(other)).members[0]?.status).toBe(
        "queued",
      );
      const replace = {
        ...member,
        operationId: "replace-first",
        assignmentId: first.assignmentId,
        attemptId: first.attemptId,
      };
      await expect(service.reassign(replace)).rejects.toMatchObject({
        code: "delegation_capacity_waiting",
      });
      const second = resumed.members[1];
      if (!second) throw new Error("Missing second assignment.");
      await cancel(second, "cancel-second");
      const replacement = await service.reassign(replace);
      expect(replacement).toMatchObject({
        status: "completed",
        previousAssignmentId: first.assignmentId,
      });
      expect((await service.assignGroup(other)).members[0]?.status).toBe(
        "queued",
      );
      expect(await service.reassign(replace)).toMatchObject({
        status: "completed",
        assignmentId: replacement.assignmentId,
        attemptId: replacement.attemptId,
      });
      await cancel(replacement, "cancel-replacement");
      const admittedOther = (await service.assignGroup(other)).members[0];
      expect(admittedOther?.status).toBe("completed");
      await cancel(admittedOther, "cancel-other");
      child.stdin.write("disconnect-before-delegation\n");
      const disconnected = await lines.next();
      if (disconnected.done)
        throw new Error("The owner could not interrupt admission.");
      expect(JSON.parse(disconnected.value)).toMatchObject({
        command: "disconnect-before-delegation",
        launches: 4,
      });
      const missing = { ...other, operationId: "missing-owner-receipt" };
      expect((await service.assignGroup(missing)).members[0]?.status).toBe(
        "uncertain",
      );
      service.close();
      service = await DelegationService.open(options);
      expect((await service.assignGroup(missing)).members[0]?.status).toBe(
        "completed",
      );
      child.stdin.write("launch-count\n");
      const launches = await lines.next();
      if (launches.done) throw new Error("Missing owner launch count.");
      expect(JSON.parse(launches.value)).toMatchObject({ launches: 5 });
    } finally {
      service?.close();
      child.stdin.end();
      await closed;
      await sentinel.close();
      await rm(root, { force: true, recursive: true });
    }
  },
  process.platform === "win32" ? 120_000 : 35_000,
);

it.skipIf(!python || !suite || !sentinelPython)(
  "rechecks the Carrier report grant for the exact delegation attempt before dispatch",
  async () => {
    if (!python || !suite || !sentinelPython)
      throw new Error("Configure the delegation and Sentinel fixtures.");
    const interpreter = sentinelPython;
    const root = await mkdtemp(join(tmpdir(), "dr-"));
    const sentinel = await startSentinel(root);
    const fixture = fileURLToPath(
      new URL("./fixtures/manager-host.py", import.meta.url),
    );
    const child = spawn(python, ["-B", fixture, suite, "--delegation"], {
      stdio: ["pipe", "pipe", "inherit"],
    });
    const exited = new Promise<number | null>((resolve, reject) => {
      child.once("close", resolve);
      child.once("error", reject);
    });
    const lines = createInterface({ input: child.stdout });
    const output = lines[Symbol.asyncIterator]();
    const next = async () => {
      const line = await output.next();
      if (line.done) throw new Error("The delegation owner stopped early.");
      return JSON.parse(line.value);
    };
    const launches = async () => {
      child.stdin.write("launch-count\n");
      return (await next()).launches;
    };
    let conversation: ConversationService | undefined;
    let delegation: DelegationService | undefined;
    let scheduler: AutomationService | undefined;
    try {
      const { descriptor, workspace } = await next();
      const owner = await ManagerHost.connect(descriptor, 5_000);
      const policy = new SentinelPolicy({
        url: sentinel.url,
        token: sentinel.client,
        actor: "fixture-actor",
        project: "fixture-project",
      });
      const launch = {
        provider: "codex",
        environmentId: "fixture-env",
        cwd: ".",
      } as const;
      const options = { owner, workspace, stateDirectory: root };
      conversation = await ConversationService.open(options);
      const parent = await conversation.start({
        operationId: "report-parent",
        ...launch,
      });
      if (!parent.conversationId) throw new Error("The parent did not start.");
      const reporter = await DelegationService.open(options);
      let assignmentId: string;
      let attemptId: string;
      let carrierMessageId: number;
      try {
        const assignment = await reporter.assign({
          ...launch,
          operationId: "report-for-automation",
          parentConversationId: parent.conversationId,
          objective: "Produce a brief report for the local scheduler.",
        });
        if (!assignment.assignmentId || !assignment.attemptId)
          throw new Error("The owner did not retain the assigned attempt.");
        assignmentId = assignment.assignmentId;
        attemptId = assignment.attemptId;
        carrierMessageId = await vi.waitFor(
          async () => {
            const report = await reporter.result(assignmentId);
            if (!report.result)
              throw new Error("Waiting for the Carrier report.");
            return report.result.carrierMessageId;
          },
          { timeout: 10_000 },
        );
      } finally {
        reporter.close();
      }
      const configure = (effect: "DENY" | "ALLOW", generation: number) => {
        execFileSync(interpreter, [
          "-c",
          `
import sys
from sentinel import Sentinel
sentinel = Sentinel(sys.argv[1])
def publish(policy_id, operation, effect, expected_generation, field, value):
    policy = {
        "schema_version": 1, "id": policy_id, "operation": operation,
        "scope": {"type": "project", "id": "fixture-project"},
        "rules": [{"id": "fixture-grant", "effect": effect, "reason": "Set the scheduler fixture grant.",
                   "when": {"field": field, "op": "eq", "value": value}}],
    }
    draft = sentinel.save_draft(policy, expected_generation=expected_generation)
    sentinel.publish(policy_id, expected_generation=draft["draft_generation"])
generation = int(sys.argv[3])
publish("delegation-report-access", "delegation.read_report", sys.argv[2], generation, "context.attempt_id", sys.argv[4])
if generation == 1:
    publish("fixture-report-dispatch", "automation.dispatch", "ALLOW", 0, "resource_id", "fixture-env")
`,
          join(root, "sentinel.sqlite3"),
          effect,
          String(generation),
          attemptId,
        ]);
      };
      configure("DENY", 1);
      delegation = await DelegationService.open({
        ...options,
        accessPolicy: policy,
      });
      const source = delegationReportSource(delegation);
      let revoke = true;
      let now = 1_000;
      const dispatch = new AutomationService({
        directory: root,
        scope: "automation:delegation-reports",
        now: () => now,
        pollMs: 1,
        sources: { "delegation-report": source },
        targets: { conversation: scheduledConversation(conversation) },
        policy: {
          async authorize(request) {
            const decision = await policy.authorize(request);
            if (revoke && request.operation === "automation.dispatch") {
              revoke = false;
              configure("DENY", 3);
            }
            return decision;
          },
        },
      });
      scheduler = dispatch;
      const eventSource = {
        kind: "delegation-report",
        reference: assignmentId,
        input: { attemptId },
      };
      const schedule = (key: string) =>
        dispatch.createAuthorized({
          key,
          event: { source: eventSource },
          target: {
            kind: "conversation",
            reference: launch.environmentId,
            input: launch,
          },
        });
      const initial = await schedule("from-delegated-report");
      expect(await dispatch.tick()).toBe(0);
      expect(dispatch.inspect(initial.id)).toMatchObject({
        sourceDetail: "policy_denied",
        occurrences: [],
      });
      expect(await launches()).toBe(2);

      configure("ALLOW", 2);
      const inspectAssignment = vi.spyOn(owner, "inspectDelegation");
      try {
        await expect(
          source.observe(
            source.validate({
              ...eventSource,
              input: { attemptId: "foreign-attempt" },
            }),
            null,
          ),
        ).rejects.toMatchObject({ code: "owner_receipt" });
        expect(inspectAssignment).not.toHaveBeenCalled();
      } finally {
        inspectAssignment.mockRestore();
      }
      expect(
        await source.authorizeDispatch?.(
          source.validate(eventSource),
          String(carrierMessageId + 1),
        ),
      ).toBe(false);
      now++;
      await dispatch.tick();
      const skipped = {
        state: "skipped",
        detail: "event_source_revoked",
        event: {
          id: String(carrierMessageId),
          data: { assignmentId, attemptId },
        },
      };
      expect(dispatch.inspect(initial.id)?.occurrences).toMatchObject([
        skipped,
      ]);
      expect(await launches()).toBe(2);

      configure("ALLOW", 4);
      const restored = await schedule("from-restored-report");
      now++;
      await dispatch.tick();
      expect(dispatch.inspect(restored.id)?.occurrences).toMatchObject([
        {
          state: "admitted",
          ownerState: "settled",
          receipt: { conversationId: expect.any(String) },
        },
      ]);
      expect(dispatch.inspect(initial.id)?.occurrences).toMatchObject([
        skipped,
      ]);
      expect(await launches()).toBe(3);
    } finally {
      scheduler?.close();
      delegation?.close();
      conversation?.close();
      lines.close();
      child.stdin.end();
      try {
        expect(await exited).toBe(0);
      } finally {
        await sentinel.close();
        await rm(root, { recursive: true, force: true });
      }
    }
  },
  90_000,
);

it.skipIf(!python || !suite)(
  "recovers delegated Carrier reports and delivers one notification to the recorded parent",
  async () => {
    if (!python || !suite) throw new Error("Configure the Suite fixture.");
    const cliTimeout = process.platform === "win32" ? 45_000 : 5_000;
    const stateDirectory = await mkdtemp(join(tmpdir(), "conductor-task-"));
    const fixture = fileURLToPath(
      new URL("./fixtures/manager-host.py", import.meta.url),
    );
    const child = spawn(python, ["-B", fixture, suite, "--delegation"], {
      stdio: ["pipe", "pipe", "inherit"],
    });
    const closed = new Promise<number | null>((resolve, reject) => {
      child.once("close", resolve);
      child.once("error", reject);
    });
    const lines = createInterface({ input: child.stdout })[
      Symbol.asyncIterator
    ]();
    async function next() {
      const line = await lines.next();
      if (line.done)
        throw new Error("The delegation host exited unexpectedly.");
      return JSON.parse(line.value);
    }
    async function signal(command: string) {
      child.stdin.write(`${command}\n`);
      const observed = await next();
      expect(observed.command).toBe(command);
      return observed.launches;
    }
    async function agentTool(
      assignmentId: string,
      taskTool: string,
      args: Record<string, unknown> = {},
    ) {
      child.stdin.write(
        `${JSON.stringify({ assignmentId, taskTool, args })}\n`,
      );
      return next();
    }

    try {
      const { descriptor, workspace } = await next();
      const owner = await ManagerHost.connect(descriptor, 5000);
      const options = { owner, stateDirectory, workspace };
      const env = {
        CONDUCTOR_MANAGER_DESCRIPTOR: descriptor,
        CONDUCTOR_WORKSPACE: workspace,
        CONDUCTOR_STATE_DIR: stateDirectory,
      };
      const parent = await ConversationService.open(options);
      const launch = {
        operationId: "start-parent",
        provider: "codex",
        environmentId: "fixture-env",
        cwd: ".",
      } as const;
      let parentConversationId: string;
      try {
        const started = await parent.start(launch);
        expect(started.status).toBe("completed");
        if (!started.conversationId)
          throw new Error("Parent conversation was unavailable.");
        parentConversationId = started.conversationId;
      } finally {
        parent.close();
      }

      const { operationId: _, ...target } = launch;
      const assignment = {
        ...target,
        operationId: "assign-once",
        parentConversationId,
        objective: "Produce a short status report.",
      };
      const first = await DelegationService.open(options);
      let assignmentId: string;
      let attemptId: string;
      try {
        await expect(
          first.assign({ ...assignment, cwd: ".." }),
        ).rejects.toMatchObject({ code: "workspace_scope" });
        await expect(
          first.assign({
            ...assignment,
            parentConversationId: "unknown-parent",
          }),
        ).rejects.toMatchObject({ code: "not_found" });
        expect(await signal("drop-assignment-receipt")).toBe(1);
        expect(await first.assign(assignment)).toMatchObject({
          status: "uncertain",
          assignmentId: null,
        });
        const recovered = await first.inspectOperation(assignment.operationId);
        expect(recovered).toMatchObject({
          status: "completed",
          parentConversationId,
          childConversationId: expect.any(String),
          turnId: expect.any(String),
        });
        if (!recovered.assignmentId || !recovered.attemptId)
          throw new Error("The assignment binding was unavailable.");
        ({ assignmentId, attemptId } = recovered);
        expect(await first.assign(assignment)).toEqual(recovered);
        await expect(
          first.assign({ ...assignment, objective: "Changed instructions" }),
        ).rejects.toMatchObject({ code: "conflict" });
      } finally {
        first.close();
      }

      const cli = fileURLToPath(
        new URL(
          "../packages/orchestration/delegation/dist/cli.js",
          import.meta.url,
        ),
      );
      const readCli = () =>
        JSON.parse(
          execFileSync(process.execPath, [cli, "result"], {
            env: { ...process.env, ...env },
            input: JSON.stringify({ assignmentId }),
            encoding: "utf8",
            timeout: cliTimeout,
          }),
        );
      await expect.poll(readCli, { timeout: cliTimeout }).toMatchObject({
        assignmentId,
        attemptId,
        status: "completed",
        result: {
          outcome: "completed",
          report: expect.stringContaining("Produce a short status report."),
          carrierMessageId: expect.any(Number),
          acknowledged: false,
        },
      });
      const accepted = readCli();
      expect(await signal("restart")).toBe(2);
      expect(await signal("resume-acknowledgments")).toBe(2);
      const service = await DelegationService.open(options);
      try {
        await expect
          .poll(() => service.result(assignmentId), { timeout: 5000 })
          .toEqual({
            ...accepted,
            result: { ...accepted.result, acknowledged: true },
          });
        if (sentinelPython) {
          const accessState = await mkdtemp(
            join(stateDirectory, "report-access-"),
          );
          const sentinel = await startSentinel(accessState);
          const policyConfig = {
            url: sentinel.url,
            token: sentinel.client,
            project: "fixture-project",
            actor: "fixture-actor",
          };
          const governed = await DelegationService.open({
            ...options,
            accessPolicy: new SentinelPolicy(policyConfig),
          });
          const ownerRead = vi.spyOn(owner, "inspectDelegation");
          const protectedEnv = {
            ...env,
            CONDUCTOR_SENTINEL_DELEGATION_ACCESS: "1",
            CONDUCTOR_SENTINEL_URL: policyConfig.url,
            CONDUCTOR_SENTINEL_TOKEN: policyConfig.token,
            CONDUCTOR_SENTINEL_PROJECT: policyConfig.project,
            CONDUCTOR_SENTINEL_ACTOR: policyConfig.actor,
          };
          const reader = new Client({
            name: "delegation-report-access",
            version: "1.0.0",
          });
          try {
            const pending = await governed
              .result(assignmentId)
              .catch((error) => error);
            expect(pending).toMatchObject({ code: "policy_approval_required" });
            expect(ownerRead).not.toHaveBeenCalled();
            const approvalId = pending.decision?.approval_id;
            if (typeof approvalId !== "string")
              throw new Error("Expected the assignment report review ID");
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
            await reader.connect(
              new StdioClientTransport({
                command: process.execPath,
                args: [
                  fileURLToPath(
                    new URL("../packages/mcps/dist/index.js", import.meta.url),
                  ),
                ],
                env: {
                  ...protectedEnv,
                  CONDUCTOR_SENTINEL_APPROVAL_OPERATION: `read_report:${assignmentId}`,
                  CONDUCTOR_SENTINEL_APPROVAL_ID: approvalId,
                },
              }),
            );
            const status = await reader.callTool({
              name: "get_delegated_task",
              arguments: { assignmentId },
            });
            expect(status).toMatchObject({
              structuredContent: {
                assignmentId,
                attemptId,
                status: "completed",
              },
            });
            expect(JSON.stringify(status)).not.toContain(
              "Produce a short status report.",
            );
            expect(
              await reader.callTool({
                name: "wait_for_delegated_task",
                arguments: { assignmentId, timeoutMs: 100 },
              }),
            ).toMatchObject({
              isError: true,
              structuredContent: {
                code: "policy_denied",
                message: expect.stringContaining("approval_request_mismatch"),
              },
            });
            expect(
              await reader.callTool({
                name: "get_delegated_task_result",
                arguments: { assignmentId },
              }),
            ).toMatchObject({
              structuredContent: {
                assignmentId,
                attemptId,
                result: {
                  carrierMessageId: accepted.result.carrierMessageId,
                  report: accepted.result.report,
                },
              },
            });
          } finally {
            ownerRead.mockRestore();
            governed.close();
            await reader.close();
            await sentinel.close();
          }
        }
        const page = await service.events({ assignmentId });
        const operations = new OperationManagement({
          directory: stateDirectory,
          scope: "activity:delegation",
          sources: [delegationOperations(service)],
        });
        try {
          const assignment = operations
            .list({ kind: "delegation" })
            .operations.find((entry) =>
              entry.links.some(({ target }) => target.id === assignmentId),
            );
          if (!assignment)
            throw new Error("Expected the recorded assignment attempt.");
          expect(await operations.result({ id: assignment.id })).toMatchObject({
            operation: { phase: "completed", settled: true },
            result: {
              result: {
                carrierMessageId: accepted.result.carrierMessageId,
                acknowledged: true,
              },
            },
          });
        } finally {
          operations.close();
        }
        expect(page.events).toEqual([
          {
            type: "task.result.accepted",
            sequence: page.nextAfter,
            attemptId,
            carrierMessageId: accepted.result.carrierMessageId,
            outcome: "completed",
          },
        ]);
        expect(
          await service.events({ assignmentId, afterSequence: page.nextAfter }),
        ).toMatchObject({ events: [], nextAfter: page.nextAfter });
        const source = delegationReportSource(service);
        const binding = source.validate({
          kind: "delegation-report",
          reference: assignmentId,
          input: { attemptId },
        });
        const report = await source.observe(binding, null);
        expect(report).toEqual({
          checkpoint: String(accepted.result.carrierMessageId),
          events: [
            {
              id: String(accepted.result.carrierMessageId),
              lineage: [],
              data: {
                assignmentId,
                attemptId,
                outcome: "completed",
                report: accepted.result.report,
                carrierMessageId: accepted.result.carrierMessageId,
              },
            },
          ],
        });
        expect(await source.observe(binding, report.checkpoint)).toEqual({
          checkpoint: report.checkpoint,
          events: [],
        });
        await expect(
          source.observe(
            { ...binding, input: { attemptId: "unrelated" } },
            null,
          ),
        ).rejects.toMatchObject({ code: "owner_receipt" });
        const outsider = await DelegationService.open({
          ...options,
          authority: "other-project",
        });
        try {
          await expect(outsider.inspect(assignmentId)).rejects.toMatchObject({
            code: "not_found",
          });
          await expect(outsider.result(assignmentId)).rejects.toMatchObject({
            code: "not_found",
          });
          await expect(
            outsider.notifyParent(assignmentId),
          ).rejects.toMatchObject({
            code: "not_found",
          });
          await expect(outsider.events({ assignmentId })).rejects.toMatchObject(
            { code: "not_found" },
          );
          await expect(
            outsider.inspectOperation(assignment.operationId),
          ).rejects.toMatchObject({ code: "not_found" });
        } finally {
          outsider.close();
        }
        await signal("reject-report-channel");
        expect(
          await service.assign({
            ...assignment,
            operationId: "blocked-channel",
          }),
        ).toMatchObject({
          status: "failed",
          error: { code: "carrier_unavailable" },
        });
        expect(await signal("resume-acknowledgments")).toBe(2);

        const unreported = await service.assign({
          ...assignment,
          operationId: "no-report",
          objective: "no-report",
        });
        const unreportedId = unreported.assignmentId;
        if (!unreportedId)
          throw new Error("The second assignment binding was unavailable.");
        await expect
          .poll(() => service.inspect(unreportedId), { timeout: 5000 })
          .toMatchObject({
            status: "awaiting_report",
            executionOutcome: "completed",
            reportAccepted: false,
          });
        expect(await service.result(unreportedId)).toMatchObject({
          result: null,
        });

        const group = {
          operationId: "parallel-reports",
          parentConversationId,
          peerMessaging: true,
          concurrency: 2,
          assignments: [
            { ...target, objective: "Report from the first group member." },
            { ...target, objective: "Report from the second group member." },
            { ...target, objective: "Out-of-scope launch", cwd: ".." },
          ],
        };
        const admitted = await service.assignGroup(group);
        expect(admitted.admissionStatus).toBe("completed");
        expect(admitted.members.map(({ status }) => status)).toEqual([
          "completed",
          "completed",
          "failed",
        ]);
        expect(await signal("startup-peak")).toBe(2);
        expect(await service.assignGroup(group)).toEqual(admitted);
        expect(
          await service.waitGroup({
            groupId: group.operationId,
            timeoutMs: 7000,
          }),
        ).toMatchObject({ timedOut: false });
        const collected = await service.collectGroup({
          groupId: group.operationId,
        });
        expect(collected.members).toMatchObject([
          { result: { report: expect.stringContaining("first group member") } },
          {
            result: { report: expect.stringContaining("second group member") },
          },
          {
            admission: { status: "failed", error: { code: "workspace_scope" } },
            result: null,
          },
        ]);

        const [sender, recipient] = admitted.members;
        if (
          !sender?.assignmentId ||
          !sender.attemptId ||
          !recipient?.assignmentId ||
          !recipient.attemptId ||
          !recipient.childConversationId
        ) {
          throw new Error("The peer assignment bindings were unavailable.");
        }
        const peerKey = {
          groupId: group.operationId,
          operationId: "peer-handoff",
        };
        expect(await agentTool(sender.assignmentId, "list_task_peers")).toEqual(
          {
            result: {
              peers: [
                {
                  task_id: recipient.assignmentId,
                  attempt_id: recipient.attemptId,
                },
              ],
            },
          },
        );
        const published = await agentTool(
          sender.assignmentId,
          "send_task_peer_message",
          {
            recipient_task_id: recipient.assignmentId,
            recipient_attempt_id: recipient.attemptId,
            operation_id: "carrier-review",
            text: "The report is ready to review in Carrier.",
          },
        );
        expect(published).toMatchObject({
          result: {
            status: "published",
            carrier_message_id: expect.any(Number),
          },
        });
        expect(await agentTool(unreportedId, "list_task_peers")).toMatchObject({
          error: { code: "unauthorized" },
        });
        const peer = {
          ...peerKey,
          senderAssignmentId: sender.assignmentId,
          senderAttemptId: sender.attemptId,
          recipientAssignmentId: recipient.assignmentId,
          recipientAttemptId: recipient.attemptId,
          text: "The first draft is ready to review.",
        };
        await expect(
          service.sendPeerMessage({
            ...peer,
            recipientAttemptId: "wrong-attempt",
          }),
        ).rejects.toMatchObject({ code: "conflict" });
        await expect(
          service.sendPeerMessage({
            ...peer,
            recipientAssignmentId: unreportedId,
          }),
        ).rejects.toMatchObject({ code: "not_found" });
        const otherScope = await DelegationService.open({
          ...options,
          authority: "other-project",
        });
        try {
          await expect(otherScope.sendPeerMessage(peer)).rejects.toMatchObject({
            code: "not_found",
          });
          await expect(
            otherScope.inspectPeerMessage(peerKey),
          ).rejects.toMatchObject({ code: "not_found" });
        } finally {
          otherScope.close();
        }
        const recipientConversationId = recipient.childConversationId;
        const recipientTurn = recipient.turnId;
        if (!recipientTurn)
          throw new Error("The recipient has no assigned turn.");
        await expect
          .poll(() => owner.result(recipientConversationId, recipientTurn))
          .toMatchObject({ status: "completed" });
        const busyRecipient = await owner.send({
          conversationId: recipient.childConversationId,
          operationId: "busy-peer",
          text: "Fixture: wait for queue receipt",
        });
        expect(busyRecipient).toMatchObject({ status: "completed" });
        await signal("drop-followup-reply");
        const lostPeer = await service.sendPeerMessage(peer);
        expect(lostPeer).toMatchObject({ status: "uncertain" });
        const queuedPeer = await service.inspectPeerMessage(peerKey);
        expect(queuedPeer).toMatchObject({
          status: "accepted",
          queueState: "queued",
          recipientTurnId: null,
          queueId: expect.any(String),
        });
        await signal("restart");
        await signal("release-queued-turn");
        expect(
          await agentTool(recipient.assignmentId, "read_task_peer_messages"),
        ).toMatchObject({
          result: {
            messages: [
              {
                sender_task_id: sender.assignmentId,
                sender_attempt_id: sender.attemptId,
                carrier_message_id: published.result.carrier_message_id,
                text: "The report is ready to review in Carrier.",
              },
            ],
          },
        });
        await expect
          .poll(() => service.inspectPeerMessage(peerKey), { timeout: 6000 })
          .toMatchObject({
            status: "completed",
            recipientTurnId: expect.any(String),
          });
        const deliveredPeer = await service.sendPeerMessage(peer);
        expect(deliveredPeer).toMatchObject({
          status: "completed",
          queueId: queuedPeer.queueId,
          senderAssignmentId: sender.assignmentId,
          senderAttemptId: sender.attemptId,
          recipientAssignmentId: recipient.assignmentId,
          recipientAttemptId: recipient.attemptId,
          recipientConversationId: recipient.childConversationId,
        });
        expect(
          JSON.parse(
            execFileSync(process.execPath, [cli, "peer-message"], {
              env: { ...process.env, ...env },
              input: JSON.stringify(peerKey),
              encoding: "utf8",
              timeout: cliTimeout,
            }),
          ),
        ).toEqual(deliveredPeer);
        expect(deliveredPeer.recipientTurnId).not.toBe(
          (busyRecipient.result as { result: { turn_id: string } }).result
            .turn_id,
        );
        await expect(
          service.sendPeerMessage({
            ...peer,
            text: "Changed body",
          }),
        ).rejects.toMatchObject({ code: "conflict" });
        await expect(
          service.sendPeerMessage({
            ...peer,
            operationId: "wrong-reply-direction",
            replyToOperationId: peer.operationId,
          }),
        ).rejects.toMatchObject({ code: "conflict" });
        const reversed = await service.sendPeerMessage({
          ...peer,
          operationId: "peer-reply",
          replyToOperationId: peer.operationId,
          senderAssignmentId: peer.recipientAssignmentId,
          senderAttemptId: peer.recipientAttemptId,
          recipientAssignmentId: peer.senderAssignmentId,
          recipientAttemptId: peer.senderAttemptId,
          text: "I will review the first draft.",
        });
        expect(reversed).toMatchObject({
          replyToOperationId: peer.operationId,
          recipientConversationId: sender.childConversationId,
        });
        await expect
          .poll(() =>
            service.inspectPeerMessage({
              groupId: peer.groupId,
              operationId: reversed.operationId,
            }),
          )
          .toMatchObject({
            status: "completed",
            recipientTurnId: expect.any(String),
          });
        const peerEvents = (await owner.events(
          recipient.childConversationId,
          0,
        )) as {
          events: Array<{
            kind: string;
            turn_id: string;
            payload?: { text?: string };
          }>;
        };
        expect(
          peerEvents.events.filter(
            ({ kind, payload }) =>
              kind === "message.input" && payload?.text?.includes(peer.text),
          ),
        ).toMatchObject([{ turn_id: deliveredPeer.recipientTurnId }]);
        await expect(
          service.result(peer.recipientAssignmentId),
        ).resolves.toMatchObject({
          result: collected.members[1]?.result,
        });

        const parent = await ConversationService.open(options);
        try {
          await expect(
            service.notifyParent(unreportedId),
          ).rejects.toMatchObject({ code: "report_not_ready" });
          const busy = await parent.send({
            conversationId: parentConversationId,
            operationId: "busy-parent",
            text: "Fixture: wait for queue receipt",
          });
          expect(busy).toMatchObject({
            status: "accepted",
            turnId: expect.any(String),
          });
          await signal("drop-followup-reply");
          const interrupted = await service.notifyParent(assignmentId);
          expect(interrupted).toMatchObject({
            status: "uncertain",
            parentConversationId,
            attemptId,
            carrierMessageId: accepted.result.carrierMessageId,
          });
          const queued = await service.parentNotification(assignmentId);
          expect(queued).toMatchObject({
            notificationId: interrupted.notificationId,
            status: "accepted",
            queueState: "queued",
            queueId: expect.any(String),
            parentTurnId: null,
          });
          await signal("restart");
          await signal("release-queued-turn");
          await expect
            .poll(() => service.parentNotification(assignmentId), {
              timeout: 6000,
            })
            .toMatchObject({
              status: "completed",
              parentTurnId: expect.any(String),
            });
          const delivered = await service.notifyParent(assignmentId);
          expect(delivered).toMatchObject({
            status: "completed",
            queueId: queued?.queueId,
          });
          expect(delivered.parentTurnId).not.toBe(busy.turnId);
          if (!delivered.parentTurnId)
            throw new Error("The parent turn receipt was unavailable.");
          await expect
            .poll(
              () =>
                parent.result(
                  parentConversationId,
                  delivered.parentTurnId ?? "",
                ),
              { timeout: 5000 },
            )
            .toMatchObject({ status: "completed" });
          expect(await service.result(assignmentId)).toEqual({
            ...accepted,
            result: { ...accepted.result, acknowledged: true },
          });

          const automatic = await service.assign({
            ...assignment,
            operationId: "automatic-notification",
            objective: "Produce a report for automatic notification.",
            notifyParent: true,
          });
          const automaticId = automatic.assignmentId;
          if (!automaticId)
            throw new Error(
              "The automatic notification assignment was unavailable.",
            );
          const watcher = spawn(
            process.execPath,
            [cli, "watch-parent-notifications"],
            {
              env: { ...process.env, ...env },
              stdio: ["ignore", "ignore", "inherit", "ipc"],
            },
          );
          const watcherExit = new Promise<number | null>((resolve, reject) => {
            watcher.once("exit", resolve);
            watcher.once("error", reject);
          });
          try {
            await expect
              .poll(() => service.parentNotification(automaticId), {
                timeout: 7000,
              })
              .toMatchObject({
                status: "completed",
                parentConversationId,
                parentTurnId: expect.any(String),
              });
          } finally {
            if (watcher.connected) watcher.disconnect();
            const killWatcher = setTimeout(() => watcher.kill("SIGKILL"), 5000);
            try {
              expect(await watcherExit).toBe(0);
            } finally {
              clearTimeout(killWatcher);
            }
          }
          const page = (await parent.events(parentConversationId)) as {
            events: Array<{ kind: string; payload?: { text?: string } }>;
          };
          const received = page.events.filter(
            ({ kind, payload }) =>
              kind === "message.input" &&
              payload?.text?.startsWith("Delegation report ready."),
          );
          expect(received).toHaveLength(2);
          expect(received.map(({ payload }) => payload?.text)).toEqual([
            expect.stringContaining(assignmentId),
            expect.stringContaining(automaticId),
          ]);

          const stopping = await service.assignGroup({
            operationId: "cancel-group",
            assignments: [
              { ...target, objective: "hold" },
              { ...target, objective: "hold" },
            ],
          });
          const [member, sibling] = stopping.members;
          if (
            !member?.assignmentId ||
            !member.attemptId ||
            !member.turnId ||
            !sibling?.assignmentId
          ) {
            throw new Error(
              "The cancellation fixture did not admit both assignments.",
            );
          }
          const cancellation = {
            operationId: "cancel-one-member",
            assignmentId: member.assignmentId,
            attemptId: member.attemptId,
          };
          const reassign = {
            ...target,
            ...cancellation,
            operationId: "replace-cancelled",
            objective: "no-report",
          };
          await expect(service.reassign(reassign)).rejects.toMatchObject({
            code: "assignment_not_settled",
          });
          await expect(
            service.reassign({ ...reassign, attemptId: "wrong-attempt" }),
          ).rejects.toMatchObject({
            code: "conflict",
          });
          await expect(
            service.cancelAssignment({
              ...cancellation,
              attemptId: "wrong-attempt",
            }),
          ).rejects.toMatchObject({ code: "conflict" });
          const foreign = await DelegationService.open({
            ...options,
            authority: "other-project",
          });
          try {
            await expect(
              foreign.cancelAssignment(cancellation),
            ).rejects.toMatchObject({ code: "not_found" });
            await expect(
              foreign.inspectCancellation(cancellation.operationId),
            ).rejects.toMatchObject({ code: "not_found" });
            await expect(foreign.reassign(reassign)).rejects.toMatchObject({
              code: "not_found",
            });
          } finally {
            foreign.close();
          }
          await signal("drop-reply");
          const lostCancellation = await service.cancelAssignment(cancellation);
          expect(lostCancellation).toMatchObject({
            status: "uncertain",
          });
          await signal("restart");
          await expect
            .poll(() => service.inspectCancellation(cancellation.operationId), {
              timeout: 6000,
            })
            .toMatchObject({
              status: "completed",
              assignmentStatus: "cancelled",
              cancellationRequested: true,
              executionOutcome: "cancelled",
              turnId: member.turnId,
            });
          const recoveredCancellation = await service.inspectCancellation(
            cancellation.operationId,
          );
          expect(await service.cancelAssignment(cancellation)).toEqual(
            recoveredCancellation,
          );
          expect(await service.inspect(sibling.assignmentId)).toMatchObject({
            status: "running",
          });

          const launchedBeforeReplacement = await signal(
            "drop-delegation-reply",
          );
          const intents = [
            reassign,
            { ...reassign, operationId: "competing-replacement" },
          ];
          const contenders = await Promise.allSettled(
            intents.map((intent) => service.reassign(intent)),
          );
          const winner = contenders.findIndex(
            (result) => result.status === "fulfilled",
          );
          const winningIntent = intents[winner];
          if (!winningIntent)
            throw new Error("No replacement admission won the race.");
          expect(contenders.map((result) => result.status).sort()).toEqual([
            "fulfilled",
            "rejected",
          ]);
          expect(
            contenders.find((result) => result.status === "rejected"),
          ).toMatchObject({
            reason: { code: "conflict" },
          });
          expect(contenders[winner]).toMatchObject({
            value: { status: "uncertain" },
          });
          expect(await signal("restart")).toBe(launchedBeforeReplacement + 1);
          const replacement = await service.reassign(winningIntent);
          expect(replacement).toMatchObject({
            status: "completed",
            previousAssignmentId: member.assignmentId,
            previousAttemptId: member.attemptId,
            parentConversationId: member.parentConversationId,
          });
          const replacementId = replacement.assignmentId;
          const replacementAttempt = replacement.attemptId;
          if (
            !replacementId ||
            !replacementAttempt ||
            !replacement.childConversationId ||
            !replacement.turnId
          )
            throw new Error(
              "The replacement did not bind its exact assignment and turn.",
            );
          expect(replacementId).not.toBe(member.assignmentId);
          expect(replacementAttempt).not.toBe(member.attemptId);
          expect(replacement.childConversationId).not.toBe(
            member.childConversationId,
          );
          expect(await service.reassign(winningIntent)).toEqual(replacement);
          await expect(
            service.reassign({ ...winningIntent, objective: "Changed work." }),
          ).rejects.toMatchObject({ code: "conflict" });
          expect(await service.lineage(member.assignmentId)).toMatchObject({
            previous: null,
            replacement: {
              assignmentId: replacementId,
              attemptId: replacementAttempt,
            },
          });
          expect(await service.lineage(replacementId)).toMatchObject({
            previous: {
              assignmentId: member.assignmentId,
              attemptId: member.attemptId,
            },
            replacement: null,
          });
          expect(
            await agentTool(member.assignmentId, "submit_task_result", {
              outcome: "completed",
              report: "Late report",
              operation_id: "late-cancelled-member",
            }),
          ).toMatchObject({ result: { status: "published" } });
          expect(await service.result(member.assignmentId)).toMatchObject({
            status: "cancelled",
            result: null,
          });
          expect(await service.result(replacementId)).toMatchObject({
            result: null,
          });
          expect(
            await service.events({ assignmentId: member.assignmentId }),
          ).toMatchObject({ events: [] });

          const report = await agentTool(replacementId, "submit_task_result", {
            outcome: "completed",
            report: "Replacement result",
            operation_id: "replacement-report",
          });
          expect(await service.result(replacementId)).toMatchObject({
            result: {
              report: "Replacement result",
              carrierMessageId: report.result.carrier_message_id,
            },
          });
          const newConversation = replacement.childConversationId;
          const newTurn = replacement.turnId;
          await expect
            .poll(() => owner.result(newConversation, newTurn))
            .toMatchObject({ status: "completed" });
          const thirdIntent = {
            ...target,
            assignmentId: replacementId,
            attemptId: replacementAttempt,
            operationId: "replacement-predispatch-recovery",
            objective: "Finish the linked work.",
          };
          const beforeDisconnect = await signal("disconnect-before-delegation");
          expect(await service.reassign(thirdIntent)).toMatchObject({
            status: "uncertain",
          });
          expect(await signal("launch-count")).toBe(beforeDisconnect);
          expect(
            await service.inspectOperation(thirdIntent.operationId),
          ).toMatchObject({ status: "uncertain" });
          expect(await service.reassign(thirdIntent)).toMatchObject({
            status: "completed",
            previousAssignmentId: replacementId,
            previousAttemptId: replacementAttempt,
          });
          expect(await signal("launch-count")).toBe(beforeDisconnect + 1);

          expect(
            await agentTool(sibling.assignmentId, "submit_task_result", {
              outcome: "completed",
              report: "The sibling reported before ending its turn",
              operation_id: "still-running",
            }),
          ).toMatchObject({ result: { status: "published" } });
          expect(await service.result(sibling.assignmentId)).toMatchObject({
            status: "completed",
          });
          if (!sibling.attemptId)
            throw new Error("The sibling attempt is missing.");
          await expect(
            service.reassign({
              ...target,
              assignmentId: sibling.assignmentId,
              attemptId: sibling.attemptId,
              operationId: "replace-still-running",
              objective: "Wait for the sibling to settle.",
            }),
          ).rejects.toMatchObject({ code: "assignment_not_settled" });

          const alreadyReported = await service.cancelAssignment({
            operationId: "cancel-after-report",
            assignmentId,
            attemptId,
          });
          expect(
            alreadyReported,
            JSON.stringify(alreadyReported.error),
          ).toMatchObject({
            status: "completed",
            assignmentStatus: "completed",
            cancellationRequested: false,
            carrierMessageId: accepted.result.carrierMessageId,
          });
          const oldConversation = unreported.childConversationId;
          if (!oldConversation || !unreported.attemptId)
            throw new Error(
              "The completed unreported assignment has no conversation.",
            );
          const later = await owner.send({
            conversationId: oldConversation,
            operationId: "later-child-turn",
            text: "hold",
          });
          expect(later).toMatchObject({ status: "completed" });
          const laterTurnId = (later.result as { result: { turn_id: string } })
            .result.turn_id;
          expect(
            await service.cancelAssignment({
              operationId: "cancel-original-turn",
              assignmentId: unreportedId,
              attemptId: unreported.attemptId,
            }),
          ).toMatchObject({
            status: "completed",
            assignmentStatus: "cancelled",
            turnId: unreported.turnId,
            executionOutcome: "completed",
          });
          expect(await owner.inspect(oldConversation)).toMatchObject({
            active_turn: { turn_id: laterTurnId },
          });
          const cliCancellation = execFileSync(
            process.execPath,
            [cli, "cancellation"],
            {
              env: { ...process.env, ...env },
              input: JSON.stringify({ operationId: cancellation.operationId }),
              encoding: "utf8",
              timeout: cliTimeout,
            },
          );
          expect(JSON.parse(cliCancellation)).toEqual(recoveredCancellation);

          const source = "original-owner-delegation";
          const direct = await owner.delegateConversation({
            ...target,
            cwd: workspace,
            operationId: source,
            objective: "hold",
          });
          expect(direct.status).toBe("completed");
          const directTask = direct.result as {
            task_id: string;
            attempt_id: string;
            execution_id: string;
            turn_id: string;
          };
          const adoption = {
            operationId: "adopt-live-assignment",
            sourceOperationId: source,
            assignmentId: directTask.task_id,
            attemptId: directTask.attempt_id,
          };
          await expect(
            service.inspect(adoption.assignmentId),
          ).rejects.toMatchObject({ code: "not_found" });
          await expect(
            service.adopt({ ...adoption, attemptId: "wrong-attempt" }),
          ).rejects.toMatchObject({ code: "not_found" });
          await expect(
            service.adopt({ ...adoption, sourceOperationId: "wrong-origin" }),
          ).rejects.toMatchObject({ code: "not_found" });
          const narrowWorkspace = await mkdtemp(
            join(workspace, "adoption-workspace-"),
          );
          const narrow = await DelegationService.open({
            ...options,
            workspace: narrowWorkspace,
          });
          try {
            await expect(narrow.adopt(adoption)).rejects.toMatchObject({
              code: "workspace_scope",
            });
          } finally {
            narrow.close();
          }
          const launches = await signal("launch-count");
          const bound = await service.adopt(adoption);
          expect(bound).toMatchObject({
            status: "completed",
            assignmentId: directTask.task_id,
            attemptId: directTask.attempt_id,
            childConversationId: directTask.execution_id,
            turnId: directTask.turn_id,
            parentConversationId: null,
          });
          expect(await service.adopt(adoption)).toEqual(bound);
          expect(await service.inspect(adoption.assignmentId)).toMatchObject({
            status: "running",
          });
          const anotherAuthority = await DelegationService.open({
            ...options,
            authority: "another-adoption-scope",
          });
          try {
            await expect(
              anotherAuthority.adopt(adoption),
            ).rejects.toMatchObject({ code: "conflict" });
            await expect(
              anotherAuthority.result(adoption.assignmentId),
            ).rejects.toMatchObject({ code: "not_found" });
          } finally {
            anotherAuthority.close();
          }
          expect(await signal("launch-count")).toBe(launches);

          const retainedSource = "owner-delegation-before-cutover";
          const retained = await owner.delegateConversation({
            ...target,
            cwd: workspace,
            operationId: retainedSource,
            objective: "no-report",
          });
          expect(retained.status).toBe("completed");
          const retainedTask = retained.result as typeof directTask;
          await signal("pause-acknowledgments");
          const publishedBeforeAdoption = await agentTool(
            retainedTask.task_id,
            "submit_task_result",
            {
              outcome: "completed",
              report: "Accepted before adoption",
              operation_id: "old-report",
            },
          );
          const messageId = publishedBeforeAdoption.result.carrier_message_id;
          await expect
            .poll(() => owner.inspectDelegation(retainedTask.task_id))
            .toMatchObject({
              status: "completed",
              result: { report: "Accepted before adoption" },
              carrier_receipt: { message_id: messageId, acknowledged: false },
            });
          const countBeforeAdoption = await signal("restart");
          const historical = JSON.parse(
            execFileSync(process.execPath, [cli, "adopt"], {
              env: { ...process.env, ...env },
              encoding: "utf8",
              timeout: cliTimeout,
              input: JSON.stringify({
                operationId: "adopt-reported-assignment",
                sourceOperationId: retainedSource,
                assignmentId: retainedTask.task_id,
                attemptId: retainedTask.attempt_id,
              }),
            }),
          );
          expect(historical).toMatchObject({
            status: "completed",
            assignmentId: retainedTask.task_id,
            attemptId: retainedTask.attempt_id,
            childConversationId: retainedTask.execution_id,
            turnId: retainedTask.turn_id,
          });
          expect(await service.result(retainedTask.task_id)).toMatchObject({
            result: {
              report: "Accepted before adoption",
              carrierMessageId: messageId,
              acknowledged: false,
            },
          });
          expect(await signal("resume-acknowledgments")).toBe(
            countBeforeAdoption,
          );
          expect(await signal("restart")).toBe(countBeforeAdoption);
          await expect
            .poll(() => service.result(retainedTask.task_id))
            .toMatchObject({
              result: {
                report: "Accepted before adoption",
                carrierMessageId: messageId,
                acknowledged: true,
              },
            });
          expect(
            await service.events({ assignmentId: retainedTask.task_id }),
          ).toMatchObject({
            events: [
              {
                attemptId: retainedTask.attempt_id,
                carrierMessageId: messageId,
              },
            ],
          });
          expect(
            await service.inspectOperation(historical.operationId),
          ).toEqual(historical);
        } finally {
          parent.close();
        }
      } finally {
        service.close();
      }

      const client = new Client({
        name: "delegation-fixture",
        version: "1.0.0",
      });
      try {
        const entry = fileURLToPath(
          new URL("../packages/mcps/dist/index.js", import.meta.url),
        );
        await client.connect(
          new StdioClientTransport({
            command: process.execPath,
            args: [entry],
            env,
          }),
        );
        expect(
          (await client.listTools()).tools.map(({ name }) => name),
        ).toEqual(
          expect.arrayContaining([
            "delegate_conversation_task",
            "send_delegation_peer_message",
            "inspect_delegation_peer_message",
            "cancel_delegated_task",
            "inspect_delegation_cancellation",
            "reassign_delegated_task",
            "get_delegation_lineage",
          ]),
        );
        expect(
          await client.callTool({
            name: "inspect_delegation_cancellation",
            arguments: { operationId: "cancel-one-member" },
          }),
        ).toMatchObject({
          structuredContent: {
            status: "completed",
            assignmentStatus: "cancelled",
          },
        });
        expect(
          await client.callTool({
            name: "inspect_delegation_peer_message",
            arguments: {
              groupId: "parallel-reports",
              operationId: "peer-handoff",
            },
          }),
        ).toMatchObject({
          structuredContent: {
            status: "completed",
            recipientTurnId: expect.any(String),
          },
        });
        expect(
          await client.callTool({
            name: "get_delegated_task_result",
            arguments: { assignmentId },
          }),
        ).toMatchObject({
          structuredContent: {
            assignmentId,
            attemptId,
            result: { acknowledged: true },
          },
        });
        expect(
          await client.callTool({
            name: "inspect_parent_notification",
            arguments: { assignmentId },
          }),
        ).toMatchObject({
          structuredContent: {
            assignmentId,
            parentConversationId,
            status: "completed",
            parentTurnId: expect.any(String),
          },
        });
        expect(
          await client.callTool({
            name: "collect_delegation_group",
            arguments: { groupId: "parallel-reports", offset: 2 },
          }),
        ).toMatchObject({
          structuredContent: {
            groupId: "parallel-reports",
            nextOffset: null,
            members: [{ result: null, admission: { status: "failed" } }],
          },
        });
      } finally {
        await client.close();
      }
      if (sentinelPython) {
        const sentinel = await startSentinel(stateDirectory);
        const policyOptions = {
          url: sentinel.url,
          token: sentinel.client,
          project: "fixture-project",
          actor: "fixture-actor",
        };
        const governed = await DelegationService.open({
          ...options,
          policy: new SentinelPolicy(policyOptions),
        });
        try {
          const held = { ...target, objective: "hold" };
          const count = await signal("launch-count");
          await expect(
            governed.assign({
              ...held,
              operationId: "denied-assignment",
              environmentId: "forbidden-env",
            }),
          ).rejects.toMatchObject({ code: "policy_denied" });
          await expect(
            governed.assignGroup({
              operationId: "too-many-children",
              concurrency: 2,
              assignments: [held, held, held, held],
            }),
          ).rejects.toMatchObject({ code: "policy_denied" });
          expect(await signal("launch-count")).toBe(count);
          const group = await governed.assignGroup({
            operationId: "governed-held-children",
            parentConversationId,
            concurrency: 2,
            peerMessaging: true,
            assignments: [
              held,
              { ...held, environmentId: "forbidden-env" },
              held,
            ],
          });
          const [sender, denied, recipient] = group.members;
          expect(group.policyDecisionId).toEqual(expect.any(String));
          expect(denied).toMatchObject({
            status: "failed",
            policyDecisionId: expect.any(String),
            error: { code: "policy_denied" },
          });
          expect(await signal("launch-count")).toBe(count + 2);
          if (
            !sender?.assignmentId ||
            !sender.attemptId ||
            !recipient?.assignmentId ||
            !recipient.attemptId
          )
            throw new Error("Missing governed assignment bindings.");
          const peer = {
            groupId: group.groupId,
            senderAssignmentId: sender.assignmentId,
            senderAttemptId: sender.attemptId,
            recipientAssignmentId: recipient.assignmentId,
            recipientAttemptId: recipient.attemptId,
          };
          await expect(
            governed.sendPeerMessage({
              ...peer,
              operationId: "oversized-peer-policy",
              text: "x".repeat(41),
            }),
          ).rejects.toMatchObject({ code: "policy_denied" });
          const allowed = await governed.sendPeerMessage({
            ...peer,
            operationId: "allowed-peer-policy",
            text: "Review this report.",
          });
          expect(allowed).toMatchObject({
            status: "accepted",
            policyDecisionId: expect.any(String),
          });

          const cancellation = {
            operationId: "reviewed-cancel",
            assignmentId: recipient.assignmentId,
            attemptId: recipient.attemptId,
          };
          const reviewCancellation = async (request: typeof cancellation) => {
            const pending = await governed
              .cancelAssignment(request)
              .catch((error) => error);
            expect(pending).toMatchObject({
              code: "policy_approval_required",
              decision: { approval_id: expect.any(String) },
            });
            const approvalId = pending.decision.approval_id;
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
            return DelegationService.open({
              ...options,
              policy: new SentinelPolicy({
                ...policyOptions,
                approval: { operationKey: request.operationId, approvalId },
              }),
            });
          };
          const approved = await reviewCancellation(cancellation);
          try {
            const handoff = vi
              .spyOn(owner, "cancelDelegation")
              .mockRejectedValueOnce(
                new ManagerHostError(
                  "host_unavailable",
                  "The cancellation was interrupted before dispatch.",
                ),
              );
            try {
              await expect(
                approved.cancelAssignment(cancellation),
              ).resolves.toMatchObject({ status: "uncertain" });
              await approved.cancelAssignment(cancellation);
              expect(handoff).toHaveBeenCalledTimes(2);
              expect(handoff.mock.calls[1]).toEqual(handoff.mock.calls[0]);
            } finally {
              handoff.mockRestore();
            }
            await expect
              .poll(() =>
                approved.inspectCancellation(cancellation.operationId),
              )
              .toMatchObject({
                status: "completed",
                assignmentStatus: "cancelled",
              });
            await expect(
              approved.sendPeerMessage({
                ...peer,
                operationId: "revoked-peer-policy",
                text: "Is this still active?",
              }),
            ).rejects.toMatchObject({ code: "assignment_not_ready" });
            expect(
              await approved.reassign({
                ...held,
                operationId: "governed-reassignment",
                assignmentId: recipient.assignmentId,
                attemptId: recipient.attemptId,
              }),
            ).toMatchObject({
              status: "completed",
              previousAssignmentId: recipient.assignmentId,
              policyDecisionId: expect.any(String),
            });
          } finally {
            approved.close();
          }

          const stale = {
            operationId: "reviewed-cancel-after-report",
            assignmentId: sender.assignmentId,
            attemptId: sender.attemptId,
          };
          const reviewed = await reviewCancellation(stale);
          const dispatch = owner.cancelDelegation.bind(owner);
          const intercepted = vi
            .spyOn(owner, "cancelDelegation")
            .mockImplementationOnce(async (input) => {
              expect(input.expectedControlRevision).toMatch(
                /^sha256:[a-f0-9]{64}$/,
              );
              await agentTool(stale.assignmentId, "submit_task_result", {
                outcome: "completed",
                report:
                  "The assignment reported between admission and owner dispatch.",
                operation_id: "before-cancel-handoff",
              });
              return dispatch(input);
            });
          try {
            const rejected = await reviewed.cancelAssignment(stale);
            expect(rejected).toMatchObject({
              status: "failed",
              assignmentStatus: "completed",
              cancellationRequested: false,
              error: { code: "state_changed" },
            });
            expect(await reviewed.cancelAssignment(stale)).toEqual(rejected);
            expect(intercepted).toHaveBeenCalledOnce();
            if (!sender.childConversationId)
              throw new Error("Expected a retained sender conversation");
            expect(
              await owner.inspect(sender.childConversationId),
            ).toMatchObject({
              active_turn: { turn_id: sender.turnId },
            });
          } finally {
            intercepted.mockRestore();
            reviewed.close();
          }

          const sourceOperationId = "shared-replacement-predecessor";
          const direct = await owner.delegateConversation({
            ...target,
            operationId: sourceOperationId,
            cwd: workspace,
            objective: "no-report",
          });
          expect(direct.status).toBe("completed");
          const original = direct.result as {
            task_id: string;
            attempt_id: string;
            execution_id: string;
            turn_id: string;
          };
          await agentTool(original.task_id, "submit_task_result", {
            outcome: "completed",
            report: "Predecessor for the shared replacement.",
            operation_id: "shared-replacement-predecessor-report",
          });
          await expect
            .poll(
              () =>
                owner
                  .result(original.execution_id, original.turn_id)
                  .catch(() => undefined),
              { timeout: 5000 },
            )
            .toMatchObject({ status: "completed" });
          const participants = await Promise.all(
            ["first", "second"].map(async (name) =>
              DelegationService.open({
                ...options,
                stateDirectory: await mkdtemp(
                  join(stateDirectory, `replacement-${name}-`),
                ),
                policy: new SentinelPolicy(policyOptions),
              }),
            ),
          );
          try {
            await Promise.all(
              participants.map((service) =>
                service.adopt({
                  operationId: "adopt-shared-replacement",
                  sourceOperationId,
                  assignmentId: original.task_id,
                  attemptId: original.attempt_id,
                }),
              ),
            );
            const launch = owner.delegateConversation.bind(owner);
            const competing = vi
              .spyOn(owner, "delegateConversation")
              .mockImplementation(async (input) => {
                expect(input.replacement).toMatchObject({
                  assignmentId: original.task_id,
                  attemptId: original.attempt_id,
                  expectedControlRevision: expect.stringMatching(
                    /^sha256:[a-f0-9]{64}$/,
                  ),
                });
                return launch(input);
              });
            try {
              const before = await signal("launch-count");
              const contenders = participants.map((service, index) => ({
                service,
                request: {
                  ...held,
                  operationId: `competing-replacement-${index}`,
                  assignmentId: original.task_id,
                  attemptId: original.attempt_id,
                },
              }));
              await signal("interrupt-before-replacement-launch");
              const outcomes = await Promise.all(
                contenders.map(({ service, request }) =>
                  service.reassign(request),
                ),
              );
              const winner = outcomes.findIndex(
                (result) => result.status === "uncertain",
              );
              const winning = contenders[winner];
              if (!winning)
                throw new Error("Expected one reserved replacement.");
              expect(outcomes[1 - winner]).toMatchObject({
                status: "failed",
                error: { code: "replacement_conflict" },
              });
              await expect(
                winning.service.inspectOperation(winning.request.operationId),
              ).resolves.toMatchObject({
                status: "uncertain",
                assignmentId: null,
              });
              expect(await signal("launch-count")).toBe(before);
              const lookup = owner.lookupDelegation.bind(owner);
              const wrongProof = vi
                .spyOn(owner, "lookupDelegation")
                .mockImplementationOnce(async (key, signal) => {
                  const retained = await lookup(key, signal);
                  return {
                    ...retained,
                    sdk_evidence: {
                      source: "reserved-replacement",
                      predecessor: {
                        task_id: original.task_id,
                        attempt_id: original.attempt_id,
                        execution_id: original.execution_id,
                        turn_id: original.turn_id,
                        expected_control_revision: `sha256:${"0".repeat(64)}`,
                      },
                    },
                  };
                });
              try {
                await expect(
                  winning.service.reassign(winning.request),
                ).rejects.toMatchObject({
                  code: "receipt_mismatch",
                });
                expect(competing).toHaveBeenCalledTimes(2);
              } finally {
                wrongProof.mockRestore();
              }
              await signal("interrupt-after-assignment-send");
              await expect(
                winning.service.reassign(winning.request),
              ).resolves.toMatchObject({
                status: "uncertain",
              });
              const recovered = await winning.service.reassign(winning.request);
              expect(recovered).toMatchObject({
                status: "completed",
                previousAssignmentId: original.task_id,
                assignmentId: expect.any(String),
              });
              expect(await winning.service.reassign(winning.request)).toEqual(
                recovered,
              );
              expect(await signal("launch-count")).toBe(before + 1);
              expect(competing).toHaveBeenCalledTimes(3);
              const first = competing.mock.calls.find(
                ([request]) =>
                  request.operationId ===
                  competing.mock.calls.at(-1)?.[0].operationId,
              );
              expect(competing.mock.calls.at(-1)).toEqual(first);
            } finally {
              competing.mockRestore();
            }
          } finally {
            for (const service of participants) service.close();
          }
        } finally {
          governed.close();
          await sentinel.close();
        }
      }
    } finally {
      child.stdin.end();
      const kill = setTimeout(() => child.kill("SIGTERM"), 5000);
      try {
        expect(await closed).toBe(0);
      } finally {
        clearTimeout(kill);
        await rm(stateDirectory, { recursive: true, force: true });
      }
    }
  },
  process.platform === "win32" ? 300_000 : 60_000,
);
