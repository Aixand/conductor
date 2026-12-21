import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import { expect, test, vi } from "vitest";
import { SentinelPolicy } from "../packages/core/operations/dist/sentinel.js";
import { localRunnerTransport } from "../packages/integrations/runner/dist/index.js";
import { AutomationService } from "../packages/orchestration/automation/dist/index.js";
import { scheduledWorkflow } from "../packages/orchestration/automation-host/dist/targets.js";
import { openLocalWorkflowControl } from "../packages/orchestration/workflows/dist/local.js";
import { localAuthoring } from "../packages/workflow/authoring/dist/local.js";
import { prepareSubworkflows } from "../packages/workflow/composition/dist/index.js";
import { openLocalWorkflowDefinitions } from "../packages/workflow/definitions/dist/local.js";
import { sentinelPython, startSentinel } from "./fixtures/sentinel.js";

const execute = promisify(execFile);
const project = "fixture-project";
const scope = "workspace:workload-budgets";
const inputs = { text: "Workflow fixture input" };
const windows = process.platform === "win32";
const timeout = windows ? 25_000 : 10_000;
const ir = (name: string) => ({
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
});

test("shares named workload capacity across revisions, actors, and native routes", {
  timeout: windows ? 150_000 : 75_000,
}, async (context) => {
  const binary = process.env.CONDUCTOR_RUNNER_BINARY;
  const irCli = process.env.CONDUCTOR_IR_CLI;
  const python = sentinelPython;
  if (!binary || !irCli || !python) return context.skip();
  const directory = await mkdtemp(join(await realpath(tmpdir()), "wb-"));
  const close: (() => void | Promise<void>)[] = [];
  try {
    const at = Date.now();
    const marker = join(directory, "advance-clock");
    const sentinel = await startSentinel(directory, undefined, {
      jobLimit: 4,
      clock: {
        before: new Date(at).toISOString(),
        after: new Date(at + 121_000).toISOString(),
        marker,
      },
    });
    close.unshift(sentinel.close);
    const admin = (...args: string[]) =>
      execute(python, [
        "-m",
        "sentinel.cli",
        "--db",
        join(directory, "sentinel.sqlite3"),
        ...args,
      ]);
    const workload = (name: string) => `definition/${scope}/${name}`;
    const rateLimit = (name: string, max: number) =>
      admin(
        "budget",
        "starts",
        "set",
        project,
        "workload",
        "--target",
        workload(name),
        "--window-seconds",
        "120",
        "--max-starts",
        String(max),
      );
    const definitionId = "approved";
    await admin(
      "budget",
      "scoped-concurrency",
      "set",
      project,
      "workload",
      "--target",
      workload(definitionId),
      "--max-concurrent",
      "1",
      "--reason",
      "Limit this named workflow across revisions.",
    );
    await rateLimit(definitionId, 2);

    const actor = "workload-peer";
    const { stdout } = await admin(
      "credential",
      "issue",
      "--project",
      project,
      "--actor",
      actor,
      "--role",
      "client",
    );
    const definitionsHome = join(directory, "definitions");
    const authoring = localAuthoring(irCli);
    const definitions = openLocalWorkflowDefinitions({
      directory: definitionsHome,
      scope,
      irCliPath: irCli,
    });
    close.unshift(() => definitions.close());
    const publish = async (id: string, revision: string) =>
      (
        await definitions.publish({
          definitionId: id,
          source: JSON.stringify(ir(revision)),
        })
      ).reference;
    const firstRevision = await publish(definitionId, "workload_first");
    const secondRevision = await publish(definitionId, "workload_second");
    const other = await publish("unrelated", "workload_unrelated");
    expect(firstRevision.digest).not.toBe(secondRevision.digest);
    const child = await publish("budget-child", "workload_child");
    const open = async (
      name: string,
      actorId: string,
      token: string,
      runnerBudget: boolean,
    ) => {
      const home = join(directory, name);
      const route = `workload-${name}`;
      const runner = spawn(binary, ["--home", home, "serve"], {
        stdio: ["ignore", "ignore", "pipe"],
        env: {
          ...process.env,
          RUNNER_WORKFLOW_DEFINITIONS_HOME: definitionsHome,
          RUNNER_WORKFLOW_DEFINITIONS_SCOPE: scope,
          RUNNER_SENTINEL_URL: sentinel.url,
          RUNNER_SENTINEL_PROJECT: project,
          RUNNER_SENTINEL_ACTOR: actorId,
          RUNNER_SENTINEL_TOKEN: token,
          RUNNER_SENTINEL_SCOPE: scope,
          RUNNER_SENTINEL_ROUTE: route,
          RUNNER_SENTINEL_ROOT_BUDGETS: runnerBudget ? "1" : undefined,
          RUNNER_SENTINEL_CHILD_BUDGETS: runnerBudget ? "1" : undefined,
        },
      });
      let error = "";
      runner.stderr.on("data", (chunk) => {
        error += chunk;
      });
      runner.on("error", (cause) => {
        error += cause.message;
      });
      close.unshift(async () => {
        if (
          !runner.pid ||
          runner.exitCode !== null ||
          runner.signalCode !== null
        )
          return;
        const exited = once(runner, "exit");
        runner.kill("SIGTERM");
        await exited;
      });
      const socket = join(home, "runner.sock");
      const request = localRunnerTransport(socket, 5_000);
      await vi.waitFor(
        async () => {
          if (!runner.pid || runner.exitCode !== null)
            throw new Error(
              `Runner ${name} startup exited ${runner.exitCode}: ${error}`,
            );
          expect(await request({ op: "health" })).toMatchObject({
            protocol: 1,
            capabilities: { workflow_definition_admission: [1] },
          });
        },
        { timeout },
      );
      const policy = new SentinelPolicy({
        url: sentinel.url,
        project,
        actor: actorId,
        token,
      });
      const operations = join(directory, `${name}-operations`);
      const host = openLocalWorkflowControl({
        directory: operations,
        scope,
        route: { id: route, socket },
        definitions,
        humanResponder: "local-operator",
        jobBudget: { policy, heartbeatSeconds: 3 },
        reconcileInBackground: false,
      });
      close.unshift(() => host.close());
      return { request, control: host.control, policy, route, operations };
    };
    const alpha = await open("alpha", "fixture-actor", sentinel.client, false);
    const beta = await open(
      "beta",
      actor,
      (JSON.parse(stdout) as { token: string }).token,
      true,
    );
    const settle = (host: typeof alpha, key: string) =>
      vi.waitFor(
        async () => {
          const result = await host.control.lookup(key);
          expect(
            result?.job,
            `${key}: ${JSON.stringify(result?.job?.error ?? null)}`,
          ).toMatchObject({ state: "completed" });
          const decision = result?.reference.runDecisionId;
          if (!decision)
            throw new Error("The job has no authoritative run decision.");
          expect(await host.policy.inspectRun(decision)).toMatchObject({
            status: "succeeded",
          });
          return result?.job?.id;
        },
        { timeout },
      );
    const assertBlocked = (host: typeof alpha, id: string, reason: string) =>
      vi.waitFor(
        async () => {
          expect(await host.request({ op: "inspect", id })).toMatchObject({
            state: "blocked",
            attempt_id: null,
            error: { reason },
          });
        },
        { timeout },
      );
    const heldWorkflow = await prepareSubworkflows(
      {
        schema: "aixand.workflow-composition/v3",
        root: firstRevision,
        definitions: [
          {
            reference: firstRevision,
            calls: [
              {
                id: "hold",
                child,
                arguments: [
                  {
                    input: "text",
                    value: { source: "parent_input", name: "text" },
                  },
                ],
                results: [],
                humanWait: {
                  prompt: "Release held workload?",
                  responder: "local-operator",
                  timeoutMs: 120_000,
                },
              },
            ],
          },
          { reference: child, calls: [] },
        ],
      },
      definitions,
      authoring,
    );
    const held = await alpha.control.submit({
      key: "held-workload",
      workflow: heldWorkflow,
      inputs,
    });
    const waitId = await vi.waitFor(
      async () => {
        const [{ wait }] = (await alpha.control.humanWaits("held-workload"))
          .waits;
        expect(wait.state).toBe("pending");
        return wait.id;
      },
      { timeout },
    );
    expect(held.reference.runDecisionId).toEqual(expect.any(String));
    expect(
      await alpha.policy.inspectRun(String(held.reference.runDecisionId)),
    ).toMatchObject({
      status: "running",
    });

    const blocked = await beta.control.submit({
      key: "contended-revision",
      reference: secondRevision,
      inputs,
    });
    await assertBlocked(beta, blocked.job.id, "budget_concurrency_exhausted");
    const independent = await beta.control.submit({
      key: "different-workload",
      reference: other,
      inputs,
    });
    expect(await settle(beta, "different-workload")).toBe(independent.job.id);
    await expect(
      alpha.control.submit({
        key: "unattributed-inline",
        workflow: ir("workload_second"),
        inputs,
      }),
    ).rejects.toMatchObject({
      decision: { reason: "budget_workload_required" },
    });

    const scheduler = new AutomationService({
      directory: alpha.operations,
      scope,
      policy: alpha.policy,
      pollMs: 20,
      targets: {
        workflow: scheduledWorkflow({
          control: alpha.control,
          scope,
          route: alpha.route,
        }),
      },
    });
    close.unshift(() => scheduler.close());
    const schedule = await scheduler.createAuthorized({
      key: "contended-workload-occurrence",
      timing: { at: 0 },
      target: {
        kind: "workflow",
        reference: secondRevision.definitionId,
        input: { definition: secondRevision, inputs },
      },
    });
    await scheduler.tick();
    const occurrence = scheduler.inspect(schedule.id)?.occurrences[0];
    expect(occurrence).toMatchObject({
      state: "pending",
      detail: "budget_concurrency_exhausted",
    });
    if (!occurrence)
      throw new Error("The scheduled occurrence was not retained.");
    const scheduledKey = `automation:${occurrence.id}`;
    expect((await alpha.control.lookup(scheduledKey))?.job).toBeNull();
    await expect(
      alpha.control.answerHumanWait("held-workload", waitId, {
        key: "release-workload",
        decision: "approve",
      }),
    ).resolves.toMatchObject({ state: "approved" });
    expect(await settle(alpha, "held-workload")).toBe(held.job.id);
    await vi.waitFor(
      async () => {
        await scheduler.tick();
        expect(scheduler.inspect(schedule.id)?.occurrences).toMatchObject([
          { id: occurrence.id, state: "admitted", ownerState: "settled" },
        ]);
      },
      { timeout },
    );
    const admitted = await settle(alpha, scheduledKey);
    await scheduler.tick();
    expect(scheduler.inspect(schedule.id)?.occurrences).toHaveLength(1);
    expect((await alpha.control.lookup(scheduledKey))?.job?.id).toBe(admitted);

    await expect(
      alpha.control.submit({
        key: "rolling-cap",
        reference: firstRevision,
        inputs,
      }),
    ).rejects.toMatchObject({
      decision: {
        reason: "budget_start_rate_exhausted",
        start_rate_budgets: [
          {
            scope: "workload",
            started: 2,
            max_starts: 2,
            window_seconds: 120,
          },
        ],
      },
    });
    const rolling = await beta.control.submit({
      key: "native-rolling-cap",
      reference: secondRevision,
      inputs,
    });
    await assertBlocked(beta, rolling.job.id, "budget_start_rate_exhausted");
    await writeFile(marker, "");
    const retry = {
      key: "outside-rolling-window",
      reference: secondRevision,
      inputs,
    };
    const reopened = await beta.control.submit(retry);
    expect(await settle(beta, retry.key)).toBe(reopened.job.id);
    await expect(beta.control.submit(retry)).resolves.toMatchObject({
      replayed: true,
      job: { id: reopened.job.id },
    });

    await rateLimit(child.definitionId, 1);
    const mapped = await prepareSubworkflows(
      {
        schema: "aixand.workflow-composition/v2",
        root: other,
        definitions: [
          {
            reference: other,
            calls: [
              {
                id: "map",
                child,
                arguments: [
                  { input: "text", value: { source: "iteration_item" } },
                ],
                results: [],
                forEach: {
                  collection: { source: "literal", value: ["first", "second"] },
                  itemType: { kind: "string" },
                  parallelism: 1,
                  maxItems: 2,
                },
              },
            ],
          },
          { reference: child, calls: [] },
        ],
      },
      definitions,
      authoring,
    );
    const parent = "separate-child-workload";
    await beta.control.submit({ key: parent, workflow: mapped, inputs });
    await vi.waitFor(
      async () => {
        expect(await beta.control.result(parent)).toMatchObject({
          state: "blocked",
          error: { code: "subworkflow_blocked" },
        });
      },
      { timeout },
    );
    const added = (await beta.control.events(parent)).events
      .filter(({ kind }) => kind === "subworkflow_admitted")
      .map(({ data }) => data as { index: number; job_id: string });
    expect(added).toMatchObject([
      { index: 0, job_id: expect.any(String) },
      { index: 1, job_id: expect.any(String) },
    ]);
    expect(
      await beta.request({ op: "inspect", id: added[0].job_id }),
    ).toMatchObject({ state: "completed" });
    await assertBlocked(beta, added[1].job_id, "budget_start_rate_exhausted");
  } finally {
    try {
      for (const cleanup of close) await cleanup();
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  }
});
