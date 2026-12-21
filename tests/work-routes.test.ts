import { execFileSync, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { expect, it } from "vitest";
import { ManagerHost } from "../packages/integrations/manager-suite/dist/index.js";
import { localWorkManager } from "../packages/integrations/manager-suite/dist/work-manager.js";
import { ConversationService } from "../packages/orchestration/conversation/dist/index.js";
import {
  hash,
  openWorkspaceScope,
} from "../packages/orchestration/conversation/dist/scope.js";
import { DelegationService } from "../packages/orchestration/delegation/dist/index.js";
import {
  supervisionOperations,
  workOperations,
} from "../packages/orchestration/operation-management/dist/domain-sources.js";
import { OperationManagement } from "../packages/orchestration/operation-management/dist/index.js";
import { SupervisionService } from "../packages/orchestration/supervision/dist/index.js";
import { WorkService } from "../packages/orchestration/work/dist/index.js";

const managerPython = process.env.CONDUCTOR_WORK_MANAGER_TEST_PYTHON;
const hostPython = process.env.CONDUCTOR_FIXTURE_PYTHON;
const suite = process.env.CONDUCTOR_SUITE_ROOT;
const managerFixture = fileURLToPath(
  new URL("./fixtures/work-manager.py", import.meta.url),
);
const ownerFixture = fileURLToPath(
  new URL("./fixtures/manager-host.py", import.meta.url),
);
const cli = fileURLToPath(
  new URL("../packages/orchestration/work/dist/cli.js", import.meta.url),
);

const windows = process.platform === "win32";
const recoveryTimeout = windows ? 60_000 : 10_000;

it.skipIf(!managerPython || !hostPython || !suite)(
  "recovers work routed to Delegation and Supervision and records their exact accepted results",
  async () => {
    if (!managerPython || !hostPython || !suite)
      throw new Error("Configure the Work Manager and Suite fixtures.");
    const directory = await mkdtemp(join(tmpdir(), "work-routes-"));
    const database = join(directory, "work-manager.sqlite3");
    const child = spawn(
      hostPython,
      ["-B", ownerFixture, suite, "--delegation"],
      {
        stdio: ["pipe", "pipe", "inherit"],
      },
    );
    const closed = once(child, "exit");
    const lines = createInterface({ input: child.stdout })[
      Symbol.asyncIterator
    ]();
    const read = async () => {
      const line = await lines.next();
      if (line.done) throw new Error("The Manager fixture closed early.");
      return JSON.parse(line.value);
    };
    const signal = async (command: string) => {
      child.stdin.write(`${command}\n`);
      const result = await read();
      expect(result.command).toBe(command);
      return result.launches;
    };
    const close: (() => void)[] = [];
    try {
      const { descriptor, workspace } = await read();
      const seed = JSON.parse(
        execFileSync(managerPython, ["-B", managerFixture, database, "seed"], {
          encoding: "utf8",
        }),
      );
      const scope = "work:routes";
      const env = {
        ...process.env,
        CONDUCTOR_STATE_DIR: directory,
        CONDUCTOR_WORK_SCOPE: scope,
        CONDUCTOR_WORK_MANAGER_PYTHON: managerPython,
        CONDUCTOR_WORK_MANAGER_DATABASE: database,
        CONDUCTOR_WORK_MANAGER_WORKSPACE: seed.workspace,
        CONDUCTOR_WORK_MANAGER_ACTOR: seed.actor,
        CONDUCTOR_MANAGER_DESCRIPTOR: descriptor,
        CONDUCTOR_WORKSPACE: workspace,
        CONDUCTOR_AUTHORITY: "work-routes",
        WORKFLOW_RUNNER_HOME: "",
      };
      const invoke = (name: string, input: object) =>
        JSON.parse(
          execFileSync(process.execPath, [cli, name], {
            input: JSON.stringify(input),
            encoding: "utf8",
            timeout: windows ? 60_000 : 20_000,
            env,
          }),
        );
      const launch = {
        provider: "codex",
        environmentId: "fixture-env",
        cwd: ".",
      } as const;
      const agent = {
        key: "work-agent",
        workspaceId: seed.workspace,
        workItemId: seed.agent.id,
        expectedVersion: seed.agent.version,
        assignment: seed.agent.assignment,
        target: { kind: "agent", actorId: seed.assignedActor, launch },
      } as const;
      const before = await signal("disconnect-before-delegation");
      const reserved = invoke("run", agent);
      expect(reserved.reference).toBeNull();
      expect(await signal("drop-delegation-reply")).toBe(before);
      expect(invoke("run", agent)).toMatchObject({
        id: reserved.id,
        reference: null,
      });
      const inspectAgent = () => invoke("inspect", { key: agent.key });
      await expect
        .poll(inspectAgent, { timeout: recoveryTimeout })
        .toMatchObject({
          state: "completed",
          result: {
            kind: "agent",
            result: {
              report: expect.stringContaining("Prepare assigned work"),
              carrierMessageId: expect.any(Number),
            },
          },
          writeback: { state: "pending" },
        });
      const delegated = inspectAgent().attempt.reference;
      expect(delegated).toMatchObject({
        assignmentId: expect.any(String),
        attemptId: expect.any(String),
        conversationId: expect.any(String),
        turnId: expect.any(String),
      });
      expect(await signal("launch-count")).toBe(before + 1);
      expect(invoke("sync", { key: agent.key })).toMatchObject({
        writeback: {
          state: "recorded",
          receipt: { workItemId: seed.agent.id },
        },
      });

      const owner = await ManagerHost.connect(descriptor, 5000);
      const options = {
        owner,
        stateDirectory: directory,
        workspace,
        authority: env.CONDUCTOR_AUTHORITY,
      };
      const conversations = await ConversationService.open(options);
      close.push(() => conversations.close());
      const delegations = await DelegationService.open(options);
      close.push(() => delegations.close());
      const { scope: managerScope } = await openWorkspaceScope(
        workspace,
        options.authority,
      );
      const supervision = new SupervisionService({
        directory,
        scope: `supervision:${hash(managerScope)}`,
        observationOwners: { delegations },
        conversations: {
          start: conversations.start.bind(conversations),
          send: conversations.send.bind(conversations),
          inspect: conversations.inspect.bind(conversations),
          inspectOperation: conversations.inspectOperation.bind(conversations),
          control: conversations.control.bind(conversations),
          result: async () => {
            throw Object.assign(new Error("Turn still running"), {
              code: "not_found",
            });
          },
        },
      });
      close.push(() => supervision.close());
      const workManager = localWorkManager({
        python: managerPython,
        database,
        workspaceId: seed.workspace,
        actorId: seed.actor,
      });
      const work = new WorkService({
        directory,
        scope,
        workManager: {
          ...workManager,
          async reportProgress(input) {
            await workManager.reportProgress(input);
            throw Object.assign(new Error("Lost progress acknowledgement"), {
              code: "work_manager_unavailable",
            });
          },
        },
        supervisor: {
          id: `supervise:${hash([managerScope, owner.routeId])}`,
          service: {
            async create(...args) {
              await supervision.create(...args);
              throw new Error("Lost monitor creation reply");
            },
            lookup: supervision.lookup.bind(supervision),
            completion: supervision.completion.bind(supervision),
            async createWorkEscalation(input, blocker) {
              await supervision.createWorkEscalation(input, blocker);
              throw new Error("Lost escalation receipt");
            },
          },
        },
      });
      close.push(() => work.close());
      const monitor = {
        key: "work-supervisor",
        workspaceId: seed.workspace,
        workItemId: seed.supervisor.id,
        expectedVersion: seed.supervisor.version,
        assignment: seed.supervisor.assignment,
        target: {
          kind: "supervisor",
          actorId: seed.assignedActor,
          mandate: {
            title: "Assess work",
            instruction: "Review the accepted report.",
            supervisor: { launch },
            watches: [
              {
                kind: "delegated_report",
                assignmentId: delegated.assignmentId,
                attemptId: delegated.attemptId,
              },
            ],
          },
        },
      } as const;
      await expect(
        work.run({
          ...monitor,
          target: { ...monitor.target, actorId: seed.actor },
        }),
      ).rejects.toMatchObject({ code: "assignment_scope" });
      const scheduleId = randomUUID();
      const automationOrigin = {
        scope: "work-route-test",
        scheduleId,
        occurrenceId: randomUUID(),
        revision: 1,
        lineage: [scheduleId],
      };
      await expect(work.run(monitor, { automationOrigin })).rejects.toThrow(
        "Lost monitor creation reply",
      );
      const recovered = invoke("run", monitor);
      const monitorId = recovered.reference.monitorId;
      expect(supervision.lookup(recovered.workflowKey)).toMatchObject({
        monitor: { id: monitorId, automationOrigin },
        mandate: {
          instruction: expect.stringContaining("Review assigned work"),
        },
      });
      expect(supervision.list().items).toHaveLength(1);
      await expect
        .poll(
          async () => {
            await supervision.tick();
            return supervision.inspect(monitorId).evaluation?.phase;
          },
          { timeout: recoveryTimeout },
        )
        .toBe("active");
      const evaluation = supervision.inspect(monitorId).evaluation;
      const evidenceId = supervision
        .activity(monitorId)
        .items.find((event) => event.kind === "observed")?.data.evidenceId;
      if (
        !evaluation?.conversationId ||
        !evaluation.turnId ||
        typeof evidenceId !== "string"
      )
        throw new Error(
          "The exact evaluation and accepted delegation evidence are required.",
        );
      expect(evaluation.automationOrigin).toEqual(automationOrigin);
      supervision.checkpoint(
        {
          monitorId,
          evaluationId: evaluation.id,
          conversationId: evaluation.conversationId,
          turnId: evaluation.turnId,
        },
        {
          state: "completed",
          progress: "Verified the report",
          memory: "Review retained",
          evidence: [evidenceId],
        },
      );
      await expect
        .poll(
          () => {
            invoke("tick-supervision", {});
            return invoke("inspect", { key: monitor.key });
          },
          { timeout: recoveryTimeout },
        )
        .toMatchObject({
          state: "completed",
          result: {
            kind: "supervisor",
            result: {
              monitorId,
              evaluationId: evaluation.id,
              turnId: evaluation.turnId,
            },
          },
        });
      expect(invoke("sync", { key: monitor.key })).toMatchObject({
        writeback: {
          state: "recorded",
          receipt: { workItemId: seed.supervisor.id },
        },
      });
      const ownerCommand = (operation: string, ...args: string[]) =>
        JSON.parse(
          execFileSync(
            managerPython,
            [
              "-B",
              managerFixture,
              database,
              operation,
              seed.workspace,
              seed.supervisor.id,
              ...args,
            ],
            { encoding: "utf8" },
          ),
        );
      expect(ownerCommand("results")).toMatchObject({
        completed: false,
        results: [
          {
            references: [
              {
                uri: `urn:aixand:conductor:work-attempt:${recovered.id}`,
                anchor: monitorId,
              },
            ],
          },
        ],
      });
      const progress = {
        key: monitor.key,
        reportKey: "review-1",
        expectedVersion: monitor.expectedVersion,
        percent: 60,
      };
      const edit = ownerCommand("priority", "high");
      expect(invoke("sync-progress", progress)).toMatchObject({
        writeback: { state: "conflict", code: "VERSION_CONFLICT" },
      });
      expect(
        await work.syncProgress({ ...progress, expectedVersion: edit.version }),
      ).toMatchObject({ writeback: { state: "unavailable" } });
      expect(ownerCommand("results")).toMatchObject({
        percent: 60,
        completed: false,
      });
      const updated = ownerCommand("operator-progress", "75");
      expect(invoke("sync-progress", progress)).toMatchObject({
        percent: 60,
        writeback: { state: "recorded", receipt: { percent: 60 } },
      });
      expect(
        invoke("inspect-progress", {
          key: progress.key,
          reportKey: progress.reportKey,
        }),
      ).toMatchObject({ percent: 60, writeback: { state: "recorded" } });
      expect(ownerCommand("results")).toMatchObject({
        ...updated,
        priority: "high",
        completed: false,
      });
      expect(invoke("review", { key: monitor.key })).toMatchObject({
        outcome: {
          work_item: { id: seed.supervisor.id },
          verification: { status: "not_assessed" },
        },
      });
      const evidence = ownerCommand("verify");
      expect(invoke("review", { key: monitor.key })).toMatchObject({
        outcome: {
          verification: { status: "verified" },
          acceptance: { state: "accepted" },
        },
      });
      const decision = {
        key: monitor.key,
        decisionKey: "complete-reviewed",
        expectedVersion: updated.version,
        acceptanceId: evidence.acceptanceId,
        reason: "Complete the verified review",
      };
      const blocker = ownerCommand("block");
      const blocked = ownerCommand("results");
      await expect(
        work.complete({ ...decision, expectedVersion: blocked.version }),
      ).rejects.toMatchObject({ code: "LIFECYCLE_OPERATION_NOT_ALLOWED" });
      expect(
        invoke("inspect-blocker", { blockerId: blocker.id }),
      ).toMatchObject({
        version: blocker.version,
        workItemId: seed.supervisor.id,
        active: true,
      });
      const escalation = {
        blockerId: blocker.id,
        blockerVersion: blocker.version,
        workItemId: seed.supervisor.id,
        assignment: monitor.assignment,
        target: {
          ...monitor.target,
          mandate: {
            title: "Resolve a work blocker",
            instruction: "Review the linked Work Manager blocker.",
            supervisor: { launch },
          },
        },
      };
      await expect(
        work.escalateBlocker({ ...escalation, workItemId: seed.agent.id }),
      ).rejects.toMatchObject({ code: "scope" });
      await expect(work.escalateBlocker(escalation)).rejects.toThrow(
        "Lost escalation receipt",
      );
      const resolvedBlocker = ownerCommand("resolve-block", blocker.id);
      const escalated = invoke("escalate-blocker", escalation);
      expect(invoke("escalate-blocker", escalation)).toEqual(escalated);
      const monitors = supervisionOperations(
        supervision,
        conversations.scheduledRoute,
      );
      const operations = new OperationManagement({
        directory,
        scope,
        sources: [
          monitors,
          workOperations(work, (route) =>
            route === work.operationOwnerRoutes.supervisor
              ? monitors.binding
              : route,
          ),
        ],
      });
      close.push(() => operations.close());
      const escalationMonitor = operations
        .list({ kind: "supervision" })
        .operations.find(
          ({ externalId }) => externalId === escalated.monitorId,
        );
      if (!escalationMonitor) throw new Error("Expected the routed monitor.");
      const edits = operations.list({
        kind: "work",
        related: escalationMonitor.owner,
      }).operations;
      const escalationView = edits.find(({ key }) => key === escalated.key);
      if (!escalationView)
        throw new Error("Expected the Work blocker escalation.");
      expect(await operations.result({ id: escalationView.id })).toMatchObject({
        operation: { phase: "completed", settled: true },
        result: {
          blockerId: blocker.id,
          blockerVersion: blocker.version,
          monitorId: escalationMonitor.externalId,
        },
      });
      const activity = supervision.activity(escalated.monitorId).items;
      const blockerEvidence = activity.find(({ kind }) => kind === "observed")
        ?.data.evidenceId;
      if (typeof blockerEvidence !== "string")
        throw new Error("The blocker evidence is missing.");
      expect(
        supervision.evidence(escalated.monitorId, blockerEvidence),
      ).toMatchObject({
        outcome: "work_blocker",
        data: { id: blocker.id, version: blocker.version, active: true },
      });
      await expect(
        work.escalateBlocker({
          ...escalation,
          blockerVersion: resolvedBlocker.version,
        }),
      ).rejects.toMatchObject({ code: "version_conflict" });
      const laterEdit = ownerCommand("priority", "critical");
      await expect(work.complete(decision)).rejects.toMatchObject({
        code: "VERSION_CONFLICT",
      });
      const completed = invoke("complete", {
        ...decision,
        expectedVersion: laterEdit.version,
      });
      expect(completed).toMatchObject({
        completed: true,
        acceptanceId: evidence.acceptanceId,
      });
      const reopened = ownerCommand("reopen");
      expect(invoke("complete", decision)).toMatchObject({
        operationId: completed.operationId,
        version: reopened.version,
        completed: false,
      });
      const next = invoke("run", {
        ...monitor,
        key: "work-supervisor-reopened",
        expectedVersion: reopened.version,
      });
      expect(next.id).not.toBe(recovered.id);
      expect(invoke("inspect", { key: monitor.key })).toMatchObject({
        state: "completed",
        result: { id: monitorId },
      });
    } finally {
      for (const release of close.reverse()) release();
      child.stdin.end();
      await closed;
      await rm(directory, { recursive: true, force: true });
    }
  },
  windows ? 540_000 : 120_000,
);
