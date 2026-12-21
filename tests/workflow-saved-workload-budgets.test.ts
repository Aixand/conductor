import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { Client } from "@modelcontextprotocol/client";
import { StdioClientTransport } from "@modelcontextprotocol/client/stdio";
import { expect, test, vi } from "vitest";
import { OperationJournal } from "../packages/core/operations/dist/index.js";
import { SentinelPolicy } from "../packages/core/operations/dist/sentinel.js";
import {
  localRunnerTransport,
  RunnerTransportError,
} from "../packages/integrations/runner/dist/index.js";
import { WorkflowControl } from "../packages/orchestration/workflows/dist/index.js";
import { openLocalWorkflowDefinitions } from "../packages/workflow/definitions/dist/local.js";
import { sentinelPython, startSentinel } from "./fixtures/sentinel.js";
import { workflowEffectOwner } from "./fixtures/workflow-effect-owner.js";

const execute = promisify(execFile);
const project = "fixture-project";
const scope = "workspace:saved-workloads";
const windows = process.platform === "win32";
const timeout = windows ? 25_000 : 10_000;
const inputs = { text: "Fixture workflow input" };
type NativeSubmission = Awaited<
  ReturnType<WorkflowControl["submit"]>
>["job"]["submission"];
type NativeHandoff = {
  op: "submit_with_budget";
  submission: NativeSubmission;
  budget: unknown;
};
type NativeContinuation = {
  op: "continue";
  id: string;
  key: string;
  target: NativeSubmission;
  input_map: Record<string, string>;
};

function graph(name: string) {
  return {
    format: "aixand.workflow-graph",
    version: 2,
    context: {
      projectId: "00000000-0000-4000-8000-000000000020",
      originChatId: "00000000-0000-4000-8000-000000000010",
    },
    groups: { review: ["review"] },
    dependencies: { review: [] },
    workflow: {
      ir_version: "0.1",
      name,
      inputs: { text: { type: { kind: "string" } } },
      body: {
        kind: "sequence",
        steps: [
          {
            kind: "operation",
            id: "review",
            operation: { id: "aixand.project.chat", version: "1.0.0" },
            inputs: {
              title: { kind: "literal", value: "Review the workflow fixture" },
              instruction: { kind: "ref", source: "input", name: "text" },
              reports: { kind: "literal", value: {} },
            },
          },
        ],
      },
      outputs: {
        handoff: {
          type: { kind: "string" },
          value: { kind: "ref", source: "input", name: "text" },
        },
      },
    },
  };
}

test("binds native Runner workload budgets to exact saved revisions and executions", {
  timeout: windows ? 150_000 : 75_000,
}, async (context) => {
  const binary = process.env.CONDUCTOR_RUNNER_BINARY;
  const irCli = process.env.CONDUCTOR_IR_CLI;
  const python = sentinelPython;
  if (!binary || !irCli || !python) return context.skip();
  const directory = await mkdtemp(join(await realpath(tmpdir()), "sw-"));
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
    const definitionsHome = join(directory, "definitions");
    const definitions = openLocalWorkflowDefinitions({
      directory: definitionsHome,
      scope,
      irCliPath: irCli,
    });
    close.unshift(() => definitions.close());
    const library = definitions.library;
    const first = library.save({
      key: "save-first",
      title: "First revision",
      workflow: graph("saved_first"),
    });
    const second = library.save({
      key: "save-second",
      title: "Second revision",
      workflow: graph("saved_second"),
      workflowId: first.id,
      expectedRevision: first.revision,
    });
    const other = library.save({
      key: "save-unrelated",
      title: "Unrelated workload",
      workflow: graph("saved_unrelated"),
    });
    expect(second.reference).toMatchObject({
      workflowId: first.id,
      revision: 2,
    });
    expect(second.reference.digest).not.toBe(first.reference.digest);
    const target = `saved/${scope}/${first.id}`;
    await admin(
      "budget",
      "scoped-concurrency",
      "set",
      project,
      "workload",
      "--target",
      target,
      "--max-concurrent",
      "1",
      "--reason",
      "Apply one limit to all exact saved revisions.",
    );
    await admin(
      "budget",
      "starts",
      "set",
      project,
      "workload",
      "--target",
      target,
      "--window-seconds",
      "120",
      "--max-starts",
      "2",
    );

    const effectSocket = join(directory, "effect.sock");
    const started: string[] = [];
    const released = new Set<string>();
    await workflowEffectOwner(
      effectSocket,
      ({ op, args }) => {
        const id = args.job_id;
        if (op === "graph_start" || op === "graph_start_v2") started.push(id);
        if (op === "cancel_chat")
          return {
            ok: true,
            data: { ...args, cancelled: true, chat_id: "fixture-chat" },
          };
        if (op === "graph_start" || op === "graph_start_v2" || op === "inspect")
          return {
            ok: true,
            data: released.has(id)
              ? {
                  state: "completed",
                  chat_id: "fixture-chat",
                  result: { report: "Saved workflow completed." },
                }
              : { state: "running", chat_id: "fixture-chat" },
          };
        return { ok: true, data: { valid: true, acknowledged: true } };
      },
      (cleanup) => close.unshift(cleanup),
    );
    const peerActor = "saved-workload-peer";
    const { stdout } = await admin(
      "credential",
      "issue",
      "--project",
      project,
      "--actor",
      peerActor,
      "--role",
      "client",
    );
    let captured: NativeHandoff | undefined;
    let capturedContinuation: NativeContinuation | undefined;
    let lostContinuationReceipt = false;
    const open = async (name: string, actor: string, token: string) => {
      const home = join(directory, name);
      const route = `saved-${name}`;
      const runner = spawn(
        binary,
        ["--home", home, "serve", "--effect-host", effectSocket],
        {
          stdio: ["ignore", "ignore", "pipe"],
          env: {
            ...process.env,
            RUNNER_SAVED_WORKFLOWS_HOME: definitionsHome,
            RUNNER_SAVED_WORKFLOWS_SCOPE: scope,
            RUNNER_SENTINEL_URL: sentinel.url,
            RUNNER_SENTINEL_PROJECT: project,
            RUNNER_SENTINEL_ACTOR: actor,
            RUNNER_SENTINEL_TOKEN: token,
            RUNNER_SENTINEL_SCOPE: scope,
            RUNNER_SENTINEL_ROUTE: route,
            RUNNER_SENTINEL_ROOT_BUDGETS: "1",
            RUNNER_SENTINEL_CHILD_BUDGETS: "1",
          },
        },
      );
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
            capabilities: {
              saved_workflow_definition_admission: library.registry,
            },
          });
        },
        { timeout },
      );
      const policy = new SentinelPolicy({
        url: sentinel.url,
        project,
        actor,
        token,
      });
      const journal = new OperationJournal(
        join(directory, `${name}-operations`),
      );
      close.unshift(() => journal.close());
      const control = new WorkflowControl({
        journal,
        scope,
        savedWorkflows: library,
        route: {
          id: route,
          preserveSubmissionKeys: true,
          request: async (message) => {
            if (message.op === "submit_with_budget" && !captured) {
              captured = message as NativeHandoff;
              throw new RunnerTransportError(
                "Fixture intercepted the first handoff.",
                "runner_unavailable",
              );
            }
            if (message.op === "continue" && !capturedContinuation) {
              capturedContinuation = message as NativeContinuation;
              throw new RunnerTransportError(
                "Fixture intercepted the saved continuation.",
                "runner_unavailable",
              );
            }
            if (
              message.op === "continue" &&
              message.key === "competing-continuation" &&
              !lostContinuationReceipt
            ) {
              await request(message);
              lostContinuationReceipt = true;
              throw new RunnerTransportError(
                "Fixture interrupted the accepted registration reply.",
                "runner_unavailable",
              );
            }
            return request(message);
          },
        },
        policy,
        jobBudget: { policy, heartbeatSeconds: 3 },
      });
      return { request, control, policy, home, route, actor, token };
    };
    const alpha = await open("alpha", "fixture-actor", sentinel.client);
    const beta = await open(
      "beta",
      peerActor,
      (JSON.parse(stdout) as { token: string }).token,
    );
    const submit = (host: typeof alpha, key: string, saved: typeof first) =>
      host.control.submit(
        { key, workflow: saved.workflow, inputs },
        {
          admit: () => true,
          savedWorkflow: {
            reference: saved.reference,
            registry: library.registry,
            assertActive: () => library.assertActive(saved.reference),
            retainExecutable: (binding) =>
              library.recordExecutable(saved.reference, binding),
          },
        },
      );
    const awaitStarted = (id: string) =>
      vi.waitFor(() => expect(started).toContain(id), { timeout });
    const settle = async (host: typeof alpha, key: string, id: string) => {
      released.add(id);
      return vi.waitFor(
        async () => {
          const observed = await host.control.lookup(key);
          expect(
            observed?.job,
            `${key}: ${JSON.stringify(observed?.job?.error ?? null)}`,
          ).toMatchObject({
            id,
            state: "completed",
          });
          const decision = observed?.reference.runDecisionId;
          if (!decision)
            throw new Error("No authoritative Runner budget receipt.");
          expect(await host.policy.inspectRun(decision)).toMatchObject({
            status: "succeeded",
          });
          return observed?.reference;
        },
        { timeout },
      );
    };
    const assertBlocked = (host: typeof alpha, id: string, reason: string) =>
      vi.waitFor(
        async () => {
          expect(await host.request({ op: "inspect", id })).toMatchObject({
            state: "blocked",
            attempt_id: null,
            error: { reason },
          });
          expect(started).not.toContain(id);
        },
        { timeout },
      );
    const heldKey = "held-saved-revision";
    await expect(submit(alpha, heldKey, first)).rejects.toMatchObject({
      code: "runner_unavailable",
    });
    if (!captured) throw new Error("Expected the exact Runner budget handoff.");
    expect(captured.submission.key).toBe(heldKey);
    for (const changed of [
      { ...captured.submission, workflow: graph("changed_executable") },
      { ...captured.submission, inputs: { text: "Changed but valid input" } },
    ]) {
      await expect(
        alpha.request({ ...captured, submission: changed }),
      ).rejects.toMatchObject({
        code: "definition_digest_mismatch",
      });
    }
    expect(await alpha.request({ op: "lookup", key: heldKey })).toBeNull();
    expect(started).toEqual([]);

    const held = await submit(alpha, heldKey, first);
    await awaitStarted(held.job.id);
    const original = (await alpha.control.lookup(heldKey))?.reference;
    expect(original).toMatchObject({
      jobId: held.job.id,
      runDecisionId: expect.any(String),
    });
    await expect(submit(alpha, heldKey, first)).resolves.toMatchObject({
      replayed: true,
      reference: original,
      job: { id: held.job.id },
    });
    await expect(
      alpha.request({ op: "submit", submission: held.job.submission }),
    ).resolves.toMatchObject({
      replayed: true,
      job: { id: held.job.id },
    });
    const plan = (await alpha.request({ op: "plan", id: held.job.id })) as {
      revision: number;
    };
    await expect(
      alpha.request({
        op: "amend",
        id: held.job.id,
        key: "amend-bound-workflow",
        expected_revision: plan.revision,
        workflow: graph("amendment"),
      }),
    ).rejects.toMatchObject({ code: "budget_saved_revision" });

    const candidate = await submit(beta, "competing-revision", second);
    await assertBlocked(beta, candidate.job.id, "budget_concurrency_exhausted");
    for (const [key, metadata] of [
      ["missing-saved-reference", {}],
      [
        "legacy-saved-reference",
        { "conductor.saved_workflow_ref": second.reference },
      ],
    ] as const) {
      const raw = (await beta.request({
        op: "submit",
        submission: { key, workflow: second.workflow, inputs, metadata },
      })) as { job: { id: string } };
      await assertBlocked(beta, raw.job.id, "budget_workload_required");
    }
    const independent = await submit(beta, "unrelated-saved-workload", other);
    await awaitStarted(independent.job.id);
    await settle(beta, "unrelated-saved-workload", independent.job.id);
    const parent = "unrelated-saved-workload";
    const continuationAt = async (id: string) =>
      vi.waitFor(
        async () => {
          const { continuations } = await beta.control.continuations(parent);
          const entry = continuations.find((item) => item.id === id);
          if (!entry?.child_id)
            throw new Error("The continuation child is pending.");
          return entry.child_id;
        },
        { timeout },
      );
    const continuation = (key: string) => ({
      key,
      target: { key: "saved-followup", savedReference: second.reference },
      input_map: { text: "/handoff" },
    });
    const competingContinuation = continuation("competing-continuation");
    await expect(
      beta.control.continueSaved(parent, competingContinuation),
    ).rejects.toMatchObject({
      code: "runner_unavailable",
    });
    if (!capturedContinuation)
      throw new Error("Expected a saved continuation handoff.");
    await expect(
      beta.request({
        ...capturedContinuation,
        input_map: { text: "" },
      }),
    ).rejects.toMatchObject({ code: "definition_digest_mismatch" });
    await expect(
      beta.request({
        ...capturedContinuation,
        key: "unbound-registration",
      }),
    ).rejects.toMatchObject({ code: "definition_digest_mismatch" });
    const legacy = (await beta.request({
      ...capturedContinuation,
      key: "legacy-registration",
      target: {
        ...capturedContinuation.target,
        metadata: { "conductor.saved_workflow_ref": second.reference },
      },
    })) as { id: string };
    await assertBlocked(
      beta,
      await continuationAt(legacy.id),
      "budget_workload_required",
    );
    const registered = await beta.control.continueSaved(
      parent,
      competingContinuation,
    );
    expect(lostContinuationReceipt).toBe(true);
    const competingChild = await continuationAt(registered.continuation.id);
    await assertBlocked(beta, competingChild, "budget_concurrency_exhausted");
    await expect(
      beta.control.continueSaved(parent, competingContinuation),
    ).resolves.toMatchObject({
      operationId: registered.operationId,
      continuation: {
        id: registered.continuation.id,
        child_id: competingChild,
      },
    });
    expect(
      await alpha.request({ op: "inspect", id: held.job.id }),
    ).toMatchObject({ state: "running" });
    expect(await settle(alpha, heldKey, held.job.id)).toEqual(original);

    const next = await submit(beta, "next-saved-revision", second);
    await awaitStarted(next.job.id);
    const completed = await settle(beta, "next-saved-revision", next.job.id);
    await expect(
      submit(beta, "next-saved-revision", second),
    ).resolves.toMatchObject({
      replayed: true,
      reference: completed,
      job: { id: next.job.id },
    });
    const rolling = await submit(alpha, "rolling-saved-workload", first);
    await assertBlocked(alpha, rolling.job.id, "budget_start_rate_exhausted");
    const limited = await beta.control.continueSaved(
      parent,
      continuation("limited-continuation"),
    );
    await assertBlocked(
      beta,
      await continuationAt(limited.continuation.id),
      "budget_start_rate_exhausted",
    );
    await writeFile(marker, "");
    const mcp = new Client({
      name: "saved-continuation-fixture",
      version: "1",
    });
    const transport = new StdioClientTransport({
      command: process.execPath,
      args: [
        fileURLToPath(
          new URL("../packages/mcps/dist/workflows.js", import.meta.url),
        ),
      ],
      env: {
        ...Object.fromEntries(
          ["LD_LIBRARY_PATH", "DYLD_LIBRARY_PATH", "PYTHONHOME"].flatMap(
            (name) => {
              const value = process.env[name];
              return value ? [[name, value]] : [];
            },
          ),
        ),
        CONDUCTOR_STATE_DIR: join(directory, "beta-operations"),
        CONDUCTOR_WORKFLOW_SCOPE: scope,
        CONDUCTOR_WORKFLOW_ROUTE: beta.route,
        CONDUCTOR_WORKFLOW_DEFINITIONS_HOME: definitionsHome,
        CONDUCTOR_IR_CLI: irCli,
        WORKFLOW_RUNNER_HOME: beta.home,
        CONDUCTOR_SENTINEL_URL: sentinel.url,
        CONDUCTOR_SENTINEL_PROJECT: project,
        CONDUCTOR_SENTINEL_ACTOR: beta.actor,
        CONDUCTOR_SENTINEL_TOKEN: beta.token,
      },
    });
    close.unshift(() => mcp.close());
    await mcp.connect(transport);
    const admittedInput = continuation("admitted-continuation");
    const admitted = await mcp.callTool({
      name: "continue_workflow",
      arguments: {
        key: parent,
        registrationKey: admittedInput.key,
        target: admittedInput.target,
        inputMap: admittedInput.input_map,
      },
    });
    expect(admitted.isError ?? false).toBe(false);
    expect(admitted).toMatchObject({
      structuredContent: { continuation: { id: expect.any(String) } },
    });
    const admittedChild = await continuationAt(
      (admitted.structuredContent as { continuation: { id: string } })
        .continuation.id,
    );
    await awaitStarted(admittedChild);
    const contestedByChild = await submit(
      alpha,
      "compete-with-saved-child",
      first,
    );
    await assertBlocked(
      alpha,
      contestedByChild.job.id,
      "budget_concurrency_exhausted",
    );
    const childJob = (await beta.request({
      op: "inspect",
      id: admittedChild,
    })) as {
      submission: NativeSubmission;
    };
    expect(childJob.submission.inputs).toEqual(inputs);
    await expect(
      beta.request({
        op: "amend",
        id: admittedChild,
        key: "amend-bound-saved-continuation",
        expected_revision: 1,
        workflow: graph("amended_continuation"),
      }),
    ).rejects.toMatchObject({ code: "budget_saved_revision" });
    const childEvents = (await beta.request({
      op: "events",
      id: admittedChild,
    })) as {
      events: Array<{ kind: string; data: { decision_id?: string } }>;
    };
    const decision = childEvents.events.find(
      (event) => event.kind === "child_budget_started",
    )?.data.decision_id;
    if (!decision)
      throw new Error("No authoritative continuation budget receipt.");
    released.add(admittedChild);
    await vi.waitFor(
      async () => {
        expect(
          await beta.request({ op: "result", id: admittedChild }),
        ).toMatchObject({
          state: "completed",
        });
        expect(await beta.policy.inspectRun(decision)).toMatchObject({
          status: "succeeded",
        });
      },
      { timeout },
    );
    const reopened = await submit(alpha, "saved-outside-window", first);
    await awaitStarted(reopened.job.id);
    await settle(alpha, "saved-outside-window", reopened.job.id);
    await assertBlocked(alpha, rolling.job.id, "budget_start_rate_exhausted");
    expect(started).toEqual([
      held.job.id,
      independent.job.id,
      next.job.id,
      admittedChild,
      reopened.job.id,
    ]);
  } finally {
    try {
      for (const cleanup of close) await cleanup();
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  }
});
