import { type ChildProcess, spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { Client } from "@modelcontextprotocol/client";
import { StdioClientTransport } from "@modelcontextprotocol/client/stdio";
import { afterEach, expect, test, vi } from "vitest";
import { OperationJournal } from "../packages/core/operations/dist/index.js";
import {
  localRunnerTransport,
  RunnerTransportError,
} from "../packages/integrations/runner/dist/index.js";
import { AutomationService } from "../packages/orchestration/automation/dist/index.js";
import {
  scheduledWorkflow,
  workflowSettlementSource,
} from "../packages/orchestration/automation-host/dist/targets.js";
import { WorkflowControl } from "../packages/orchestration/workflows/dist/index.js";
import { openLocalWorkflowControl } from "../packages/orchestration/workflows/dist/local.js";
import { localAuthoring } from "../packages/workflow/authoring/dist/local.js";
import { prepareSubworkflows } from "../packages/workflow/composition/dist/index.js";
import { openLocalWorkflowDefinitions } from "../packages/workflow/definitions/dist/local.js";

const binary = process.env.CONDUCTOR_RUNNER_BINARY;
const irCli = process.env.CONDUCTOR_IR_CLI;
const directories: string[] = [];
const close: (() => void)[] = [];
const functionExit: (() => Promise<void>)[] = [];
const key = "workflow-key";
const fixture = async (name: string) =>
  JSON.parse(
    await readFile(
      new URL(`../workflow/runner/examples/${name}.json`, import.meta.url),
      "utf-8",
    ),
  );

async function scratch() {
  const root = await mkdtemp(join(tmpdir(), "wc-"));
  directories.push(root);
  return root;
}

async function workflowMcp(env: Record<string, string>) {
  const client = new Client({ name: "workflow-fixture", version: "1.0.0" });
  await client.connect(
    new StdioClientTransport({
      command: process.execPath,
      args: [
        fileURLToPath(
          new URL("../packages/mcps/dist/workflows.js", import.meta.url),
        ),
      ],
      env,
    }),
  );
  functionExit.unshift(() => client.close());
  return client;
}

test.skipIf(!binary)(
  "the workflow MCP retains submission identity across reconnects and scopes job access",
  async () => {
    const root = await scratch();
    const home = join(root, "runner");
    await start(home);
    const connect = (scope: string) =>
      workflowMcp({
        CONDUCTOR_STATE_DIR: join(root, "operations"),
        CONDUCTOR_WORKFLOW_SCOPE: scope,
        WORKFLOW_RUNNER_HOME: home,
      });
    const client = await connect("workspace:one");
    expect((await client.listTools()).tools.map(({ name }) => name)).toContain(
      "amend_workflow",
    );
    const submission = {
      name: "submit_workflow",
      arguments: {
        key,
        workflow: await fixture("verify"),
        inputs: await fixture("inputs"),
      },
    };
    const accepted = await client.callTool(submission);
    expect(accepted).toMatchObject({
      structuredContent: { job: { id: expect.stringMatching(/^JOB-/u) } },
    });
    await client.close();
    const reopened = await connect("workspace:one");
    expect(await reopened.callTool(submission)).toMatchObject({
      structuredContent: {
        reference: accepted.structuredContent?.reference,
        replayed: true,
      },
    });
    const result = { name: "get_workflow_result", arguments: { key } };
    expect(
      await reopened.callTool({
        name: "list_workflow_operations",
        arguments: { limit: 1 },
      }),
    ).toMatchObject({
      structuredContent: {
        operations: [{ reference: accepted.structuredContent?.reference }],
      },
    });
    expect(
      await reopened.callTool({
        name: "wait_for_workflow",
        arguments: { key, timeoutMs: 2000 },
      }),
    ).toMatchObject({
      structuredContent: {
        timedOut: false,
        observation: { state: "completed" },
      },
    });
    await vi.waitFor(async () => {
      expect(await reopened.callTool(result)).toMatchObject({
        structuredContent: { state: "completed", result: { result: {} } },
      });
    });
    const different = await connect("workspace:two");
    expect(
      await different.callTool({
        name: "list_workflow_operations",
        arguments: {},
      }),
    ).toMatchObject({ structuredContent: { operations: [] } });
    expect(await different.callTool(result)).toMatchObject({
      isError: true,
      structuredContent: { code: "not_found" },
    });
  },
);

test.skipIf(!binary || !irCli).each([1, 2, 3] as const)(
  "admits a prepared exact revision from the registry and reads v%i aliases through IPC",
  async (version) => {
    if (!irCli) throw new Error("Set CONDUCTOR_IR_CLI to the workflow IR CLI");
    const root = await scratch();
    const runner = await start(join(root, "runner"));
    const definitions = openLocalWorkflowDefinitions({
      directory: join(root, "definitions"),
      scope: "suite",
      irCliPath: irCli,
    });
    close.push(() => definitions.close());
    const publish = async (name: string) =>
      (
        await definitions.publish({
          definitionId: name,
          source: JSON.stringify({
            name,
            ir_version: "0.1",
            inputs: { text: { type: { kind: "string" } } },
            body: { kind: "sequence", steps: [] },
            outputs: {
              echo: {
                type: { kind: "string" },
                value: { kind: "ref", source: "input", name: "text" },
              },
            },
          }),
        })
      ).reference;
    const parent = await publish("parent");
    const child = await publish("child");
    const snapshot = await prepareSubworkflows(
      {
        schema: `aixand.workflow-composition/v${version}`,
        root: parent,
        definitions: [
          {
            reference: parent,
            calls: [
              {
                id: "follow",
                child,
                ...(version === 3 && {
                  humanWait: {
                    prompt: "Release the child?",
                    responder: "local-operator",
                    timeoutMs: 5_000,
                  },
                }),
                ...(version === 2 && {
                  forEach: {
                    collection: {
                      source: "literal" as const,
                      value: ["first", "second"],
                    },
                    itemType: { kind: "string" as const },
                    parallelism: 2,
                    maxItems: 2,
                  },
                }),
                arguments: [
                  {
                    input: "text",
                    value:
                      version === 2
                        ? { source: "iteration_item" }
                        : { source: "parent_output", name: "echo" },
                  },
                ],
                results: [
                  { output: "echo", as: "copy", type: { kind: "string" } },
                ],
              },
            ],
          },
          { reference: child, calls: [] },
        ],
      },
      definitions,
      localAuthoring(irCli),
    );
    const route = { id: "local", socket: runner.socket };
    const consumer = openLocalWorkflowControl({
      directory: join(root, "operations"),
      scope: "suite",
      humanResponder: "local-operator",
      route,
    });
    const other = openLocalWorkflowControl({
      directory: join(root, "operations"),
      scope: "outside",
      route,
    });
    close.push(consumer.close, other.close);
    expect(await consumer.control.health()).toMatchObject({
      capabilities: {
        workflow_composition: [1, 2, 3],
        workflow_human_wait: [1],
      },
    });
    const input = {
      key: "prepared",
      workflow: snapshot,
      inputs: { text: "exact" },
    };
    await expect(other.control.submit(input)).rejects.toMatchObject({
      code: "definition_scope",
    });
    const submitted = await consumer.control.submit(input);
    expect(submitted.job.submission.workflow).toEqual(snapshot);
    if (version === 3) {
      const opened = await vi.waitFor(async () => {
        const [first] = (await consumer.control.humanWaits(input.key)).waits;
        expect(first?.wait.state).toBe("pending");
        return first?.wait.id ?? "";
      });
      const answer = { key: "human-confirmed", decision: "approve" } as const;
      const mcpEnv = {
        CONDUCTOR_STATE_DIR: join(root, "operations"),
        CONDUCTOR_WORKFLOW_SCOPE: "suite",
        CONDUCTOR_WORKFLOW_ROUTE: route.id,
        WORKFLOW_RUNNER_HOME: join(root, "runner"),
      };
      const observer = await workflowMcp(mcpEnv);
      expect(
        await observer.callTool({
          name: "wait_for_workflow",
          arguments: { key: input.key, timeoutMs: 20 },
        }),
      ).toMatchObject({ structuredContent: { timedOut: true } });
      expect(
        (await observer.listTools()).tools.map(({ name }) => name),
      ).not.toContain("answer_workflow_human_wait");
      expect(
        await observer.callTool({
          name: "read_workflow_human_waits",
          arguments: { key: input.key },
        }),
      ).toMatchObject({
        structuredContent: {
          waits: [{ wait: { id: opened, state: "pending" } }],
        },
      });
      const operator = await workflowMcp({
        ...mcpEnv,
        CONDUCTOR_WORKFLOW_RESPONDER: "local-operator",
      });
      expect(
        await operator.callTool({
          name: "answer_workflow_human_wait",
          arguments: {
            key: input.key,
            waitId: opened,
            responseKey: answer.key,
            decision: answer.decision,
          },
        }),
      ).toMatchObject({ structuredContent: { id: opened, state: "approved" } });
      await expect(
        consumer.control.answerHumanWait(input.key, opened, answer),
      ).resolves.toMatchObject({
        state: "approved",
        answer: { ...answer, responder: "local-operator" },
      });
    }
    await vi.waitFor(
      async () => {
        expect(await consumer.control.result(input.key)).toMatchObject({
          state: "completed",
          result: {
            body: { echo: "exact" },
            calls: {
              follow: { copy: version === 2 ? ["first", "second"] : "exact" },
            },
          },
        });
      },
      { timeout: 3_000 },
    );
  },
);

async function stop(child: ChildProcess) {
  if (child.exitCode !== null || child.signalCode !== null) return;
  const exited = once(child, "exit");
  child.kill("SIGTERM");
  await exited;
}

async function start(home: string) {
  if (!binary)
    throw new Error(
      "Set CONDUCTOR_RUNNER_BINARY to run native IPC integration tests",
    );
  const child = spawn(binary, ["--home", home, "serve"], {
    stdio: ["ignore", "ignore", "pipe"],
  });
  let error = "";
  child.stderr?.on("data", (chunk) => {
    error += chunk;
  });
  child.on("error", (cause) => {
    error += cause.message;
  });
  functionExit.push(() => stop(child));
  const socket = join(home, "runner.sock");
  const request = localRunnerTransport(socket, 5_000);
  await vi.waitFor(
    async () => {
      if (child.exitCode !== null || child.pid === undefined) {
        throw new Error(error || "Runner exited during startup");
      }
      expect(await request({ op: "health" })).toMatchObject({ protocol: 1 });
    },
    { timeout: 3_000 },
  );
  return { child, socket, request };
}

test.skipIf(!binary || !irCli)(
  "submits a timed workflow through Workflow Control with the pinned definition and occurrence identity",
  async () => {
    const root = await scratch();
    const runner = await start(join(root, "runner"));
    const directory = join(root, "state");
    const scope = "suite:automation";
    const definitions = openLocalWorkflowDefinitions({
      directory: join(root, "definitions"),
      scope,
      irCliPath: irCli,
    });
    close.push(() => definitions.close());
    const { reference } = await definitions.publish({
      definitionId: "scheduled-report",
      source: JSON.stringify({
        name: "scheduled_report",
        ir_version: "0.1",
        inputs: { text: { type: { kind: "string" } } },
        body: { kind: "sequence", steps: [] },
        outputs: {
          echo: {
            type: { kind: "string" },
            value: { kind: "ref", source: "input", name: "text" },
          },
        },
      }),
    });
    const workflows = openLocalWorkflowControl({
      directory,
      scope,
      route: { id: "runner", socket: runner.socket },
      definitions,
    });
    close.unshift(workflows.close);
    const scheduler = new AutomationService({
      directory,
      scope,
      pollMs: 10,
      targets: {
        workflow: scheduledWorkflow({
          control: workflows.control,
          scope,
          route: "runner",
        }),
      },
      sources: {
        "workflow-settlement": workflowSettlementSource(
          workflows.control,
          "runner",
        ),
      },
    });
    close.unshift(() => scheduler.close());
    const target = {
      kind: "workflow",
      reference: reference.definitionId,
      input: { definition: reference, inputs: { text: "Scheduled" } },
    };
    expect(() =>
      scheduler.create({
        key: "foreign",
        timing: { at: 0 },
        target: {
          ...target,
          input: {
            ...target.input,
            definition: { ...reference, scope: "suite:other" },
          },
        },
      }),
    ).toThrow();
    const schedule = scheduler.create({
      key: "only-once",
      timing: { at: 0 },
      target,
    });
    await expect
      .poll(async () => {
        await scheduler.tick();
        return scheduler.inspect(schedule.id);
      })
      .toMatchObject({
        occurrences: [
          {
            state: "admitted",
            ownerState: "settled",
            receipt: { state: "completed" },
          },
        ],
      });
    const row = scheduler.inspect(schedule.id)?.occurrences[0];
    if (!row) throw Error("Expected one retained workflow occurrence.");
    const key = `automation:${row.id}`;
    expect(await workflows.control.result(key)).toMatchObject({
      result: { echo: "Scheduled" },
    });
    expect(await scheduler.tick()).toBe(0);
    expect(scheduler.inspect(schedule.id)?.occurrences).toHaveLength(1);
    const sourceJob = (await workflows.control.lookup(key))?.reference.jobId;
    if (!sourceJob) throw Error("Expected the scheduled workflow job.");
    const downstream = scheduler.create({
      key: "run-on-success",
      target: {
        ...target,
        input: { definition: reference, inputs: { text: "Triggered" } },
      },
      event: {
        source: {
          kind: "workflow-settlement",
          reference: key,
          input: { jobId: sourceJob },
        },
        where: [{ op: "equals", path: ["state"], value: "completed" }],
      },
    });
    await expect
      .poll(async () => {
        await scheduler.tick();
        return scheduler.inspect(downstream.id);
      })
      .toMatchObject({
        occurrences: [
          {
            state: "admitted",
            ownerState: "settled",
            event: { data: { jobId: sourceJob, state: "completed" } },
          },
        ],
      });
    const next = scheduler.inspect(downstream.id)?.occurrences[0];
    expect(
      await workflows.control.result(`automation:${next?.id}`),
    ).toMatchObject({ result: { echo: "Triggered" } });
    expect(scheduler.inspect(downstream.id)?.occurrences).toHaveLength(1);
  },
);

afterEach(async () => {
  for (const release of close.splice(0)) release();
  for (const release of functionExit.splice(0)) await release();
  await Promise.all(
    directories
      .splice(0)
      .map((path) => rm(path, { recursive: true, force: true })),
  );
});

test.skipIf(!binary)(
  "recovers the exact Runner control receipt through the scoped workflow owner",
  async () => {
    const directory = await scratch();
    const home = join(directory, "runner");
    const owner = await start(home);
    const journal = new OperationJournal(join(directory, "state"));
    close.push(() => journal.close());
    const control = new WorkflowControl({
      scope: "suite:interventions",
      journal,
      route: { id: "runner", request: owner.request },
    });
    const { job } = await control.submit({
      key,
      workflow: await fixture("verify"),
      inputs: await fixture("inputs"),
    });
    const request = {
      operationId: "resume-observed-attempt",
      jobId: job.id,
      action: "resume",
      expectedAttemptId: "ATT-old",
    } as const;
    await expect(control.inspectIntervention(key, request)).resolves.toBeNull();
    await expect(
      control.intervene(key, { ...request, jobId: "JOB-other" }),
    ).rejects.toMatchObject({ code: "owner_conflict" });
    const receipt = await control.intervene(key, request);
    expect(receipt).toMatchObject({
      control: {
        operation_id: request.operationId,
        job_id: job.id,
        action: request.action,
      },
      error: { code: "stale_attempt" },
    });
    await stop(owner.child);
    const reopened = await start(home);
    const reader = new WorkflowControl({
      scope: "suite:interventions",
      journal,
      route: { id: "runner", request: reopened.request },
    });
    await expect(reader.inspectIntervention(key, request)).resolves.toEqual(
      receipt,
    );
    await expect(
      reader.intervene(key, { ...request, action: "cancel" }),
    ).rejects.toMatchObject({ code: "conflict" });
  },
);

test("scopes reads and keys, records immutable intent, and pins a pending owner across reopen", async () => {
  const directory = await scratch();
  const journal = new OperationJournal(directory);
  const route = {
    id: "old",
    request: vi.fn(async ({ op }) => {
      if (op === "submit")
        throw new RunnerTransportError("no reply", "runner_connection");
      return null;
    }),
  };
  const bound = new WorkflowControl({ scope: "suite:a", journal, route });
  await expect(bound.lookup(key)).resolves.toBeNull();
  expect(route.request).not.toHaveBeenCalled();
  await expect(
    bound.submit({ key, workflow: { name: "first" } }),
  ).rejects.toMatchObject({ code: "runner_connection" });
  expect(route.request.mock.calls.map(([r]) => r.op)).toEqual([
    "submit",
    "lookup",
  ]);
  journal.close();

  const reopened = new OperationJournal(directory);
  close.push(() => reopened.close());
  const next = { id: "next", request: vi.fn(async () => null) };
  const retained = new WorkflowControl({
    scope: "suite:a",
    journal: reopened,
    route: next,
    retainedRoute: () => route,
  });
  const hidden = new WorkflowControl({
    scope: "suite:b",
    journal: reopened,
    route: next,
  });

  await expect(hidden.inspect(key)).resolves.toBeNull();
  await expect(hidden.result(key)).rejects.toMatchObject({ code: "not_found" });
  await expect(retained.status(key)).resolves.toMatchObject({
    reference: { key, route: "old", jobId: null },
    settled: false,
    state: null,
  });
  await expect(
    retained.submit({ key, workflow: { name: "changed" } }),
  ).rejects.toMatchObject({ code: "conflict" });
  expect(next.request).not.toHaveBeenCalled();
});

test("resolves only an authorized exact definition and pins the original receipt metadata", async () => {
  const journal = new OperationJournal(await scratch());
  close.push(() => journal.close());
  const reference = {
    schema: "aixand.workflow-definition-ref/v1" as const,
    scope: "suite",
    definitionId: "verify",
    digest: "0".repeat(64),
  };
  const workflow = await fixture("verify");
  const resolve = vi.fn(async (selected) => ({
    reference: selected,
    workflow,
    canonical: JSON.stringify(workflow),
    irVersion: "0.1" as const,
    publishedAt: 1,
    sequence: 2,
  }));
  const request = vi.fn(async () => {
    throw new Error("owner preflight rejected");
  });
  const control = new WorkflowControl({
    scope: "suite",
    journal,
    route: { id: "local", request },
    definitions: { resolve },
  });
  await expect(
    control.submit({ key, reference: { ...reference, scope: "other" } }),
  ).rejects.toMatchObject({ code: "definition_scope" });
  expect(request).not.toHaveBeenCalled();
  expect(resolve).not.toHaveBeenCalled();
  await expect(control.submit({ key, reference })).rejects.toThrow(
    "owner preflight rejected",
  );
  expect(resolve).toHaveBeenCalledExactlyOnceWith(reference);
  expect(request).toHaveBeenCalledExactlyOnceWith({
    op: "submit",
    submission: {
      key: expect.stringMatching(/^conductor:/),
      workflow,
      inputs: {},
      metadata: { "conductor.definition_ref": reference },
    },
  });
});

test.skipIf(!binary)(
  "recovers a lost native IPC reply across concurrent submissions and both restarts",
  async () => {
    const root = await scratch();
    const home = join(root, "owner");
    const directory = join(root, "operations");
    const runner = await start(home);
    const journal = new OperationJournal(directory);
    const competingJournal = new OperationJournal(directory);
    close.push(
      () => journal.close(),
      () => competingJournal.close(),
    );
    const attempted = vi.fn(async (request) => {
      const reply = await runner.request(request);
      if (request.op === "submit")
        throw new RunnerTransportError(
          "injected lost reply after owner acceptance",
          "runner_connection",
        );
      return reply;
    });
    const route = { id: "owner", request: attempted };
    const facade = new WorkflowControl({ scope: "suite", journal, route });
    const contender = new WorkflowControl({
      scope: "suite",
      journal: competingJournal,
      route: { ...route, request: runner.request },
    });
    const workflow = await fixture("verify");
    const inputs = await fixture("inputs");
    const metadata = JSON.parse(
      '{"extra":{"__proto__":{"a":1},"constructor":"text"}}',
    );
    const [lost, other] = await Promise.all([
      facade.submit({ key, workflow, inputs, metadata }),
      contender.submit({ key, workflow, inputs, metadata }),
    ]);
    expect(lost.replayed).toBe(true);
    expect(lost.reference).toEqual(other.reference);
    expect(JSON.stringify(lost.job.submission.metadata)).toBe(
      JSON.stringify(metadata),
    );
    expect(attempted.mock.calls.map(([r]) => r.op)).toEqual([
      "submit",
      "lookup",
    ]);
    const id = lost.reference.jobId;
    await vi.waitFor(async () => {
      expect(await facade.result(key)).toMatchObject({
        id,
        state: "completed",
      });
    });
    const before = await facade.events(key, { limit: 1 });
    expect(before.events).toHaveLength(1);
    expect(before.has_more).toBe(true);
    await stop(runner.child);
    const restarted = await start(home);
    const reopened = openLocalWorkflowControl({
      directory,
      scope: "suite",
      route: { id: "owner", socket: restarted.socket },
    });
    close.push(reopened.close);
    expect(await reopened.control.health()).toMatchObject({
      protocol: 1,
      capabilities: { workflow_graphs: [1, 2] },
    });
    expect(await reopened.control.inspect(key)).toMatchObject({
      reference: lost.reference,
    });
    const after = await reopened.control.events(key, {
      after: before.next_after,
    });
    expect(after.events.length).toBeGreaterThan(0);
    expect(
      after.events.every(
        (event) => event.job_id === id && event.sequence > before.next_after,
      ),
    ).toBe(true);
    expect(await restarted.request({ op: "list" })).toMatchObject({
      jobs: [{ id }],
    });
    const registration = {
      key: "follow-up",
      target: { key: "child", workflow, inputs },
    };
    const first = await reopened.control.continue(key, registration);
    await vi.waitFor(async () => {
      expect(await reopened.control.continue(key, registration)).toMatchObject({
        operationId: first.operationId,
        continuation: {
          id: first.continuation.id,
          parent_id: id,
          child_id: expect.any(String),
        },
      });
    });
    const all = await reopened.control.continuations(key);
    expect(all.continuations).toHaveLength(1);
    expect(await restarted.request({ op: "list" })).toMatchObject({
      jobs: [{ id }, { id: all.continuations[0]?.child_id }],
    });
  },
);

test.skipIf(!binary)(
  "cancels by exact key before a paused submit reaches Runner, and reads never admit work",
  async () => {
    const root = await scratch();
    const runner = await start(join(root, "owner"));
    const directory = join(root, "operations");
    const journal = new OperationJournal(directory);
    close.push(() => journal.close());
    const other = openLocalWorkflowControl({
      directory,
      scope: "suite",
      route: { id: "owner", socket: runner.socket },
    });
    close.push(other.close);
    const dispatched = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    const delayed = new WorkflowControl({
      scope: "suite",
      journal,
      route: {
        id: "owner",
        request: async (request) => {
          if (request.op === "submit") {
            dispatched.resolve();
            await release.promise;
          }
          return runner.request(request);
        },
      },
    });
    const workflow = await fixture("verify");
    const inputs = await fixture("inputs");
    const submit = delayed.submit({ key, workflow, inputs });
    try {
      await dispatched.promise;
      expect(await other.control.inspect(key)).toMatchObject({ job: null });
      await expect(other.control.events(key)).rejects.toMatchObject({
        code: "not_found",
      });
      expect(await other.control.cancel(key)).toMatchObject({ job: null });
      expect(await runner.request({ op: "list" })).toEqual({ jobs: [] });
    } finally {
      release.resolve();
      await expect(submit).rejects.toMatchObject({ code: "cancelled" });
    }
    await expect(
      other.control.submit({ key, workflow, inputs }),
    ).rejects.toMatchObject({ code: "cancelled" });
    expect(await other.control.status(key)).toMatchObject({
      cancellationRequested: true,
      state: null,
    });
    expect(await runner.request({ op: "list" })).toEqual({ jobs: [] });
  },
);
