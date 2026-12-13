import { execFileSync, spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { Client } from "@modelcontextprotocol/client";
import { StdioClientTransport } from "@modelcontextprotocol/client/stdio";
import { expect, it, vi } from "vitest";
import { OperationJournal } from "../packages/core/operations/dist/index.js";
import { localWorkManager } from "../packages/integrations/manager-suite/dist/work-manager.js";
import {
  localRunnerTransport,
  RunnerTransportError,
} from "../packages/integrations/runner/dist/index.js";
import { WorkService } from "../packages/orchestration/work/dist/index.js";
import { WorkflowControl } from "../packages/orchestration/workflows/dist/index.js";
import { openLocalWorkflowDefinitions } from "../packages/workflow/definitions/dist/local.js";

const python = process.env.CONDUCTOR_WORK_MANAGER_TEST_PYTHON;
const runner = process.env.CONDUCTOR_RUNNER_BINARY;
const irCliPath = process.env.CONDUCTOR_IR_CLI;
const fixture = fileURLToPath(
  new URL("./fixtures/work-manager.py", import.meta.url),
);

it.skipIf(!python || !runner || !irCliPath || process.platform === "win32")(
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
      const open = (send: typeof request, manager = workManager) => {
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
            timeout: 15_000,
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
    } finally {
      close();
      if (owner.exitCode === null && owner.signalCode === null)
        owner.kill("SIGTERM");
      await exited;
      await rm(root, { recursive: true, force: true });
    }
  },
  120_000,
);
