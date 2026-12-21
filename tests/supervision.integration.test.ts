import { execFileSync, fork, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { Client } from "@modelcontextprotocol/client";
import { StdioClientTransport } from "@modelcontextprotocol/client/stdio";
import { expect, it, vi } from "vitest";
import { SentinelPolicy } from "../packages/core/operations/dist/sentinel.js";
import { ManagerHost } from "../packages/integrations/manager-suite/dist/index.js";
import { localWorkManager } from "../packages/integrations/manager-suite/dist/work-manager.js";
import { localRunnerTransport } from "../packages/integrations/runner/dist/index.js";
import {
  type ConversationOperation,
  ConversationService,
} from "../packages/orchestration/conversation/dist/index.js";
import {
  hash,
  openWorkspaceScope,
} from "../packages/orchestration/conversation/dist/scope.js";
import {
  type EvaluationActor,
  SupervisionError,
  SupervisionService,
} from "../packages/orchestration/supervision/dist/index.js";
import { openLocalWorkflowDefinitions } from "../packages/workflow/definitions/dist/local.js";
import { sentinelPython, startSentinel } from "./fixtures/sentinel.js";
import {
  workflowEffectOwner,
  workflowStopReceipt,
} from "./fixtures/workflow-effect-owner.js";

const python = process.env.CONDUCTOR_FIXTURE_PYTHON;
const suite = process.env.CONDUCTOR_SUITE_ROOT;
const runnerBinary = process.env.CONDUCTOR_RUNNER_BINARY;
const irCli = process.env.CONDUCTOR_IR_CLI;
const workPython = process.env.CONDUCTOR_WORK_MANAGER_TEST_PYTHON;
const skipManager = !python || !suite;

async function withManager(
  run: (fixture: {
    descriptor: string;
    workspace: string;
    state: string;
    command: (name: string) => Promise<number>;
  }) => Promise<void>,
) {
  if (!python || !suite) throw new Error("Configure the Suite fixture");
  const state = await mkdtemp(join(tmpdir(), "supervision-owner-"));
  const fixture = fileURLToPath(
    new URL("./fixtures/manager-host.py", import.meta.url),
  );
  const child = spawn(python, ["-B", fixture, suite]);
  const exited = once(child, "exit");
  child.stderr.resume();
  const lines = createInterface({ input: child.stdout })[
    Symbol.asyncIterator
  ]();
  async function next() {
    const line = await lines.next();
    if (line.done)
      throw new Error("The Manager fixture stopped before responding");
    return JSON.parse(line.value);
  }
  async function command(name: string) {
    child.stdin.write(`${name}\n`);
    const reply = await next();
    expect(reply.command).toBe(name);
    return reply.launches;
  }
  try {
    const { descriptor, workspace } = await next();
    await run({ descriptor, workspace, state, command });
  } finally {
    child.stdin.end();
    await exited;
    // A child can exit before Windows releases its last SQLite file handle.
    await rm(state, {
      recursive: true,
      force: true,
      maxRetries: process.platform === "win32" ? 8 : 0,
    });
  }
}

it.skipIf(skipManager || !runnerBinary || !sentinelPython)(
  "governs standalone workflow launches and controls through the exact Runner owner",
  () =>
    withManager(async ({ descriptor, workspace, state }) => {
      if (!runnerBinary || !sentinelPython)
        throw new Error("Configure the integration fixtures.");
      const sentinel = await startSentinel(state, undefined, {
        supervisionTargetLimit: 4,
      });
      const resources: Array<() => unknown> = [sentinel.close];
      const releaseAllowed = Promise.withResolvers<void>();
      const finishRelease = Promise.withResolvers<void>();
      const launchAllowed = Promise.withResolvers<void>();
      const finishLaunch = Promise.withResolvers<void>();
      const operations: Array<{ name: string; revision?: string }> = [];
      try {
        execFileSync(
          sentinelPython,
          [
            "-c",
            `
import sys
from sentinel import Sentinel
sentinel = Sentinel(sys.argv[1])
for operation, identifier, generation in (
    ("conversation.send", "conversation-send-model", 1),
    ("supervision.pause", "standalone-supervision-pause", 0),
    ("supervision.resume", "standalone-supervision-resume", 0),
    ("supervision.workflow_launch", "standalone-supervision-launch", 0),
    ("supervision.work_reassignment", "standalone-supervision-reassignment", 0),
    ("workflow.intervention_hold", "standalone-intervention-hold", 0),
    ("workflow.intervention_release", "standalone-intervention-release", 0),
):
    field = {
        "supervision.workflow_launch": "context.workflow_reference.digest",
        "workflow.intervention_hold": "context.expected_control_revision",
        "workflow.intervention_release": "context.expected_control_revision",
    }.get(operation, "resource_id")
    rules = [{
        "id": "admit-fixture-effect", "effect": "ALLOW", "reason": "Authorize the exact fixture effect.",
        "when": {"field": field, "op": "exists"},
    }]
    if operation == "supervision.workflow_launch":
        rules.append({
            "id": "deny-launch", "effect": "DENY", "reason": "This revision is blocked for supervisors.",
            "when": {"field": "context.workflow_reference.definitionId", "op": "eq", "value": "blocked-launch"},
        })
    draft = sentinel.save_draft({
        "schema_version": 1, "id": identifier, "scope": {"type": "project", "id": "fixture-project"},
        "operation": operation, "rules": rules,
    }, expected_generation=generation)
    sentinel.publish(identifier, expected_generation=draft["draft_generation"])
`,
            join(state, "sentinel.sqlite3"),
          ],
          { timeout: 5_000 },
        );
        const effectSocket = join(state, "effect.sock");
        let cancelled = false;
        await workflowEffectOwner(
          effectSocket,
          ({ op, args }) => {
            if (op === "cancel") cancelled = true;
            const data =
              op === "start" || op === "inspect"
                ? { state: cancelled ? "cancelled" : "running" }
                : { valid: true, ...workflowStopReceipt(op, args) };
            return { ok: true, data };
          },
          (cleanup) => resources.push(cleanup),
        );
        const runnerHome = join(state, "runner");
        const scope = "standalone-workflow-supervision";
        const runnerRoute = "standalone-runner";
        const definitionHome = join(state, "definitions");
        const definitions =
          irCli &&
          openLocalWorkflowDefinitions({
            directory: definitionHome,
            scope,
            irCliPath: irCli,
          });
        if (definitions) resources.push(() => definitions.close());
        const runner = spawn(
          runnerBinary,
          ["--home", runnerHome, "serve", "--effect-host", effectSocket],
          {
            stdio: "ignore",
            env: {
              ...process.env,
              ...(definitions
                ? {
                    RUNNER_WORKFLOW_DEFINITIONS_HOME: definitionHome,
                    RUNNER_WORKFLOW_DEFINITIONS_SCOPE: scope,
                  }
                : {}),
            },
          },
        );
        const exited = once(runner, "exit");
        resources.push(async () => {
          runner.kill("SIGTERM");
          await exited;
        });
        const native = localRunnerTransport(
          join(runnerHome, "runner.sock"),
          2_000,
        );
        await vi.waitFor(async () => {
          expect(await native({ op: "health" })).toMatchObject({
            capabilities: { job_control_target: [1] },
          });
        });

        let releaseHeld = false;
        let launchHeld = false;
        const proxy = createServer((incoming, outgoing) => {
          void (async () => {
            const chunks: Buffer[] = [];
            for await (const chunk of incoming) chunks.push(Buffer.from(chunk));
            const body = Buffer.concat(chunks).toString();
            const response = await fetch(
              new URL(incoming.url ?? "/", sentinel.url),
              {
                method: incoming.method,
                headers: {
                  authorization: String(incoming.headers.authorization),
                  "content-type": "application/json",
                },
                ...(body ? { body } : {}),
              },
            );
            const data = await response.text();
            if (incoming.url === "/v1/evaluate" && body) {
              const request = JSON.parse(body).request;
              operations.push({
                name: request.operation,
                revision:
                  request.context.expected_control_revision ??
                  request.context.workflow_control_revision,
              });
              if (
                !releaseHeld &&
                request.operation === "workflow.intervention_release" &&
                JSON.parse(data).effect === "ALLOW"
              ) {
                releaseHeld = true;
                releaseAllowed.resolve();
                await finishRelease.promise;
              }
              if (
                !launchHeld &&
                request.operation === "workflow.submit" &&
                request.context.definition_id === "revoked-launch" &&
                JSON.parse(data).effect === "ALLOW"
              ) {
                launchHeld = true;
                launchAllowed.resolve();
                await finishLaunch.promise;
              }
            }
            outgoing
              .writeHead(response.status, {
                "content-type": "application/json",
              })
              .end(data);
          })().catch(() => outgoing.destroy());
        });
        proxy.listen(0, "127.0.0.1");
        await once(proxy, "listening");
        resources.push(
          () =>
            new Promise<void>((resolve) => {
              proxy.close(() => resolve());
              proxy.closeAllConnections();
            }),
        );
        const workDatabase = join(state, "work-manager.sqlite3");
        const workSeed =
          workPython &&
          JSON.parse(
            execFileSync(
              workPython,
              [
                "-B",
                fileURLToPath(
                  new URL("./fixtures/work-manager.py", import.meta.url),
                ),
                workDatabase,
                "seed",
              ],
              { encoding: "utf8" },
            ),
          );
        const env = {
          CONDUCTOR_MANAGER_DESCRIPTOR: descriptor,
          CONDUCTOR_WORKSPACE: workspace,
          CONDUCTOR_STATE_DIR: state,
          CONDUCTOR_WORKFLOW_STATE_DIR: join(state, "workflow-journal"),
          WORKFLOW_RUNNER_HOME: runnerHome,
          CONDUCTOR_WORKFLOW_SCOPE: scope,
          CONDUCTOR_WORKFLOW_ROUTE: runnerRoute,
          ...(workSeed && workPython
            ? {
                CONDUCTOR_WORK_MANAGER_PYTHON: workPython,
                CONDUCTOR_WORK_MANAGER_DATABASE: workDatabase,
                CONDUCTOR_WORK_MANAGER_WORKSPACE: workSeed.workspace,
                CONDUCTOR_WORK_MANAGER_ACTOR: workSeed.actor,
              }
            : {}),
          CONDUCTOR_SENTINEL_URL: `http://127.0.0.1:${(proxy.address() as AddressInfo).port}`,
          CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
          CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
          CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
          ...(definitions && irCli
            ? {
                CONDUCTOR_WORKFLOW_DEFINITIONS_HOME: definitionHome,
                CONDUCTOR_IR_CLI: irCli,
              }
            : {}),
        };
        async function mcp(
          program: "workflows" | "orchestration",
          settings: Record<string, string> = {},
        ) {
          const client = new Client({
            name: "runner-supervision-fixture",
            version: "1.0.0",
          });
          resources.push(() => client.close());
          await client.connect(
            new StdioClientTransport({
              command: process.execPath,
              args: [
                fileURLToPath(
                  new URL(
                    `../packages/mcps/dist/${program}.js`,
                    import.meta.url,
                  ),
                ),
              ],
              env: { ...env, ...settings },
            }),
          );
          return client;
        }
        async function cli(command: string, input: unknown) {
          const child = spawn(
            process.execPath,
            [
              fileURLToPath(
                new URL(
                  "../packages/orchestration/supervision/dist/cli.js",
                  import.meta.url,
                ),
              ),
              command,
            ],
            {
              env: {
                ...process.env,
                ...env,
                CONDUCTOR_SENTINEL_SUPERVISION_ACCESS: "1",
              },
              signal: AbortSignal.timeout(
                process.platform === "win32" ? 45_000 : 10_000,
              ),
            },
          );
          const closed = once(child, "close");
          let output = "",
            error = "";
          child.stdout.setEncoding("utf8").on("data", (text) => {
            output += text;
          });
          child.stderr.setEncoding("utf8").on("data", (text) => {
            error += text;
          });
          child.stdin.end(JSON.stringify(input));
          expect((await closed)[0], error).toBe(0);
          return JSON.parse(output);
        }

        const workflows = await mcp("workflows", {
          CONDUCTOR_STATE_DIR: env.CONDUCTOR_WORKFLOW_STATE_DIR,
        });
        const submitted = (
          await workflows.callTool({
            name: "submit_workflow",
            arguments: {
              key: "watched-workflow",
              workflow: {
                format: "aixand.chat-workflow",
                version: 2,
                name: "Watched run",
                profile: "work",
                project_id: "00000000-0000-4000-8000-000000000020",
                origin_chat_id: "00000000-0000-4000-8000-000000000010",
                steps: [
                  {
                    id: "review",
                    title: "Review",
                    instruction: "Wait for review.",
                  },
                ],
                delivery_step: "review",
              },
            },
          })
        ).structuredContent as { job: { id: string } };
        expect(submitted).toMatchObject({ job: { id: expect.any(String) } });
        const job = await vi.waitFor(async () => {
          const value = (await native({
            op: "result",
            id: submitted.job.id,
          })) as { state: string; attempt_id: string };
          expect(value).toMatchObject({
            state: "running",
            attempt_id: expect.any(String),
          });
          return value;
        });
        const conversations = await ConversationService.open({
          owner: await ManagerHost.connect(descriptor, 5_000),
          workspace,
          stateDirectory: state,
        });
        resources.push(() => conversations.close());
        const { conversationId } = await conversations.start({
          operationId: "standalone-supervisor",
          provider: "codex",
          environmentId: "fixture-env",
          cwd: ".",
        });
        if (!conversationId)
          throw new Error("Expected an accepted supervisor conversation.");
        const workspaceScope = await openWorkspaceScope(workspace);
        const reader = new SupervisionService({
          directory: state,
          scope: `supervision:${hash(workspaceScope.scope)}`,
          conversations,
          policy: new SentinelPolicy({
            url: env.CONDUCTOR_SENTINEL_URL,
            token: sentinel.client,
            project: "fixture-project",
            actor: "fixture-actor",
          }),
        });
        resources.push(() => reader.close());
        const operator = await mcp("orchestration", {
          CONDUCTOR_MCP_GROUPS: "supervision",
        });
        expect(
          (await operator.listTools()).tools.map(({ name }) => name),
        ).not.toContain("control_monitored_workflow");
        const captured =
          workSeed &&
          (
            await operator.callTool({
              name: "capture_supervision_work_assignment",
              arguments: {
                workspaceId: workSeed.workspace,
                workItemId: workSeed.agent.id,
                assignmentId: workSeed.agent.assignment.id,
                replacementActorIds: [workSeed.actor],
              },
            })
          ).structuredContent;
        if (workSeed)
          expect(captured).toMatchObject({
            grant: { owner: expect.any(String) },
            assignment: { id: workSeed.agent.assignment.id },
          });
        const watcher = await mcp("orchestration", {
          CONDUCTOR_MCP_GROUPS: "supervision",
          CONDUCTOR_SENTINEL_SUPERVISION_ACCESS: "1",
        });
        const workflowWatch = {
          kind: "workflow_job",
          key: "watched-workflow",
          jobId: submitted.job.id,
        };
        const selection = await cli("watch-target", workflowWatch);
        execFileSync(sentinelPython, [
          "-B",
          "-c",
          `
import json, sys
from importlib.resources import files
from sentinel import Sentinel
store = Sentinel(sys.argv[1])
policy = json.loads(files("sentinel").joinpath("examples", "supervision-watch.json").read_text())
policy["scope"]["id"] = "fixture-project"
actor, scope, targets = policy["rules"][0]["when"]["not"]["all"]
actor["value"], scope["value"], targets["value"] = "fixture-actor", sys.argv[2], [sys.argv[3]]
draft = store.save_draft(policy)
store.publish(policy["id"], expected_generation=draft["draft_generation"])
`,
          join(state, "sentinel.sqlite3"),
          `supervision:${hash(workspaceScope.scope)}`,
          selection.resource_id,
        ]);
        const createWatcher = (key: string, watch: typeof workflowWatch) =>
          watcher.callTool({
            name: "create_supervision_monitor",
            arguments: {
              key,
              mandate: {
                title: "Observe the job",
                instruction: "Fixture: await supervisor controls.",
                supervisor: { conversationId },
                evaluateOnCreate: true,
                workflowActions: ["hold", "release"],
                ...(captured ? { workAssignments: [captured.grant] } : {}),
                watches: [watch],
              },
            },
          });
        for (const [index, changed] of [
          { key: "other-key" },
          { jobId: randomUUID() },
        ].entries()) {
          await expect(
            createWatcher(`denied-watch-${index}`, {
              ...workflowWatch,
              ...changed,
            }),
          ).resolves.toMatchObject({
            isError: true,
            structuredContent: { code: "policy_denied" },
          });
        }
        const created = (
          await createWatcher("monitor-watched-workflow", workflowWatch)
        ).structuredContent as { monitor: { id: string } };
        expect(created).toMatchObject({ monitor: { id: expect.any(String) } });
        const monitorId = created.monitor.id;
        // An evaluation may need a cold CLI start before its first tick.
        const evaluationTimeout = process.platform === "win32" ? 60_000 : 7_000;
        const active = await vi.waitFor(
          async () => {
            if (!reader.inspect(monitorId).evaluation?.turnId)
              await cli("tick", {});
            const { monitor, evaluation } = reader.inspect(monitorId);
            expect(
              evaluation?.turnId,
              JSON.stringify({
                state: monitor.state,
                error: monitor.error,
                operations,
              }),
            ).toEqual(expect.any(String));
            return evaluation;
          },
          { timeout: evaluationTimeout },
        );
        if (!active?.turnId)
          throw new Error("Expected the active evaluation turn.");
        const context = {
          monitorId,
          conversationId,
          turnId: active.turnId,
          authority: JSON.parse(active.prompt.split("\n", 2)[1]).authority,
        };
        const evaluator = await mcp("orchestration", {
          CONDUCTOR_MCP_GROUPS: "evaluation",
          CONDUCTOR_MCP_EVALUATION_CONTEXT: JSON.stringify(context),
        });
        if (workPython && workSeed && captured) {
          const request = {
            key: "reassign-work-item",
            workspaceId: workSeed.workspace,
            workItemId: workSeed.agent.id,
            assignmentId: workSeed.agent.assignment.id,
            expectedVersion: captured.assignment.version,
            newActorId: workSeed.actor,
            reason: "Continue work with the approved replacement.",
          };
          const transferred = (
            await evaluator.callTool({
              name: "reassign_monitored_work",
              arguments: request,
            })
          ).structuredContent;
          expect(transferred).toMatchObject({
            receipt: {
              status: "completed",
              replacementAssignmentId: expect.any(String),
            },
          });
          await expect(
            cli("work-reassignment", {
              actor: {
                monitorId,
                evaluationId: active.id,
                conversationId,
                turnId: active.turnId,
              },
              request: { ...request, kind: "work_reassignment" },
            }),
          ).resolves.toEqual(transferred);
          const workOwner = localWorkManager({
            python: workPython,
            database: workDatabase,
            workspaceId: workSeed.workspace,
            actorId: workSeed.actor,
          });
          await expect(
            workOwner.assignment(transferred.receipt.replacementAssignmentId),
          ).resolves.toMatchObject({ active: true, actorId: workSeed.actor });
        }
        const hold = {
          key: "hold",
          workflowKey: "watched-workflow",
          jobId: submitted.job.id,
          action: "hold",
          expectedAttemptId: job.attempt_id,
        };
        await expect(
          evaluator.callTool({
            name: "control_monitored_workflow",
            arguments: { ...hold, jobId: "JOB-foreign" },
          }),
        ).resolves.toMatchObject({
          isError: true,
          structuredContent: { code: "scope" },
        });
        const accepted = (
          await evaluator.callTool({
            name: "control_monitored_workflow",
            arguments: hold,
          })
        ).structuredContent;
        expect(accepted).toMatchObject({
          receipt: {
            status: "completed",
            result: {
              held: true,
              control: {
                job_id: submitted.job.id,
                expected_attempt_id: job.attempt_id,
                expected_control_revision: expect.stringMatching(/^sha256:/),
              },
            },
          },
        });
        await expect(
          cli("workflow-intervention", {
            actor: {
              monitorId,
              evaluationId: active.id,
              conversationId,
              turnId: active.turnId,
            },
            request: { ...hold, kind: "workflow_intervention" },
          }),
        ).resolves.toEqual(accepted);

        const release = evaluator.callTool({
          name: "control_monitored_workflow",
          arguments: {
            ...hold,
            key: "release",
            action: "release",
          },
        });
        try {
          await Promise.race([
            releaseAllowed.promise,
            release.then((result) => {
              throw new Error(
                `The release did not reach Sentinel: ${JSON.stringify(result.structuredContent)}`,
              );
            }),
          ]);
          // Commit through an already open operator while the policy response
          // is held. Cold process startup can outlast the HTTP retry window.
          await reader.applyOperatorControl({
            name: "pause",
            monitorId,
            key: "pause",
          });
          expect(reader.inspect(monitorId).monitor.state).toBe("paused");
        } finally {
          finishRelease.resolve();
        }
        await expect(release).resolves.toMatchObject({
          isError: true,
          structuredContent: { code: "authority_revoked" },
        });
        await expect(
          operator.callTool({
            name: "pause_supervision_monitor",
            arguments: { monitorId, key: "pause" },
          }),
        ).resolves.toMatchObject({
          structuredContent: {
            generation: reader.inspect(monitorId).monitor.generation,
          },
        });
        const { events } = (await native({
          op: "events",
          id: submitted.job.id,
        })) as { events: { kind: string }[] };
        expect(
          events.filter(({ kind }) => kind === "control_recorded"),
        ).toHaveLength(1);
        expect(
          operations.filter(
            ({ name }) =>
              name === "supervision.workflow_intervention" ||
              name.startsWith("workflow.intervention_"),
          ),
        ).toMatchObject([
          {
            name: "supervision.workflow_intervention",
            revision: expect.any(String),
          },
          { name: "workflow.intervention_hold", revision: expect.any(String) },
          {
            name: "supervision.workflow_intervention",
            revision: expect.any(String),
          },
          {
            name: "workflow.intervention_release",
            revision: expect.any(String),
          },
        ]);

        await native({ op: "cancel", id: submitted.job.id });
        await vi.waitFor(async () => {
          expect(
            await native({ op: "result", id: submitted.job.id }),
          ).toMatchObject({
            state: "cancelled",
          });
        });
        await cli("resume", { monitorId });
        await cli("tick", {});
        expect(
          operations.filter(({ name }) => name === "supervision.watch").length,
        ).toBeGreaterThanOrEqual(5);
        const terminal = reader
          .activity(monitorId)
          .items.find(
            (event) =>
              event.kind === "observed" && event.data.status === "cancelled",
          );
        expect(terminal?.data.evidenceId).toEqual(expect.any(String));
        expect(
          reader.evidence(monitorId, String(terminal?.data.evidenceId)).data,
        ).toMatchObject({
          id: submitted.job.id,
          state: "cancelled",
        });

        if (!definitions) return;
        const references = await Promise.all(
          ["valid-launch", "blocked-launch", "revoked-launch"].map(
            async (name) =>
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
              ).reference,
          ),
        );
        const [reference, blocked, revoked] = references;
        await expect(
          workflows.callTool({
            name: "submit_workflow",
            arguments: {
              key: "spoofed-supervision",
              reference,
              metadata: { "conductor.supervision": { monitorId } },
            },
          }),
        ).resolves.toMatchObject({
          isError: true,
          structuredContent: { code: "request" },
        });
        const launchConversation = await conversations.start({
          operationId: "standalone-workflow-launch-supervisor",
          provider: "codex",
          environmentId: "fixture-env",
          cwd: ".",
        });
        const launchConversationId = launchConversation.conversationId;
        if (!launchConversationId)
          throw new Error(
            "Expected an accepted launch supervisor conversation.",
          );
        const launchMandate = {
          key: "monitor-workflow-launches",
          mandate: {
            title: "Run an approved definition",
            instruction: "Fixture: await supervisor controls.",
            supervisor: { conversationId: launchConversationId },
            workflowGrants: references.map((ref) => ({
              reference: ref,
              title: ref.definitionId,
              runnerRoute,
              projectId: null,
            })),
          },
        };
        const { monitor: launchMonitor } = await cli("create", launchMandate);
        const launchEvaluation = await vi.waitFor(
          async () => {
            if (!reader.inspect(launchMonitor.id).evaluation?.turnId)
              await cli("tick", {});
            const { evaluation } = reader.inspect(launchMonitor.id);
            expect(evaluation?.turnId).toEqual(expect.any(String));
            return evaluation;
          },
          { timeout: evaluationTimeout },
        );
        if (!launchEvaluation?.turnId)
          throw new Error("Expected the workflow launch evaluation.");
        const launchActor = {
          monitorId: launchMonitor.id,
          evaluationId: launchEvaluation.id,
          conversationId: launchConversationId,
          turnId: launchEvaluation.turnId,
        };
        const prompt = JSON.parse(launchEvaluation.prompt.split("\n", 2)[1]);
        expect(prompt.workflowGrants).toEqual(
          references.map((ref) => ({
            title: ref.definitionId,
            reference: ref,
          })),
        );
        const launchEvaluator = await mcp("orchestration", {
          CONDUCTOR_MCP_GROUPS: "evaluation",
          CONDUCTOR_MCP_EVALUATION_CONTEXT: JSON.stringify({
            monitorId: launchActor.monitorId,
            conversationId: launchActor.conversationId,
            turnId: launchActor.turnId,
            authority: prompt.authority,
          }),
        });
        expect(
          (await operator.listTools()).tools.map(({ name }) => name),
        ).not.toContain("run_command_workflow");
        const argumentsForLaunch = {
          key: "exact-launch",
          reference,
          inputs: { text: "exact revision" },
        };
        type LaunchInput = Omit<typeof argumentsForLaunch, "reference"> & {
          reference: typeof reference;
        };
        const launch = (args: LaunchInput) =>
          launchEvaluator.callTool({
            name: "run_command_workflow",
            arguments: args,
          });
        await expect(
          launch({
            ...argumentsForLaunch,
            reference: { ...reference, digest: blocked.digest },
          }),
        ).resolves.toMatchObject({
          isError: true,
          structuredContent: { code: "scope" },
        });
        await expect(
          launch({ ...argumentsForLaunch, key: "blocked", reference: blocked }),
        ).resolves.toMatchObject({
          isError: true,
          structuredContent: { code: "policy_denied" },
        });
        const launched = (await launch(argumentsForLaunch))
          .structuredContent as {
          receipt: { key: string; jobId: string };
        };
        expect(launched).toMatchObject({
          receipt: {
            status: "completed",
            jobId: expect.any(String),
            reference,
          },
        });
        expect(reader.inspect(launchActor.monitorId).watches).toEqual(
          expect.arrayContaining([
            expect.objectContaining({
              target: {
                kind: "workflow_job",
                key: launched.receipt.key,
                jobId: launched.receipt.jobId,
              },
            }),
          ]),
        );
        await vi.waitFor(async () =>
          expect(
            await native({ op: "result", id: launched.receipt.jobId }),
          ).toMatchObject({
            state: "completed",
            result: { echo: "exact revision" },
          }),
        );
        await definitions.retire({
          reference,
          reason:
            "Verify the accepted receipt remains available after retirement.",
        });
        await expect(
          cli("workflow-launch", {
            actor: launchActor,
            request: { kind: "workflow_launch", ...argumentsForLaunch },
          }),
        ).resolves.toEqual(launched);
        await expect(
          launch({ ...argumentsForLaunch, key: "retired" }),
        ).resolves.toMatchObject({
          isError: true,
          structuredContent: { code: "definition_retired" },
        });
        const outstanding = launch({
          ...argumentsForLaunch,
          key: "revoke-before-submit",
          reference: revoked,
        });
        try {
          await Promise.race([
            launchAllowed.promise,
            outstanding.then((result) => {
              throw new Error(
                `The launch did not reach admission: ${JSON.stringify(result.structuredContent)}`,
              );
            }),
          ]);
          await reader.applyOperatorControl({
            name: "pause",
            monitorId: launchMonitor.id,
            key: "pause-before-launch",
          });
        } finally {
          finishLaunch.resolve();
        }
        await expect(outstanding).resolves.toMatchObject({
          isError: true,
          structuredContent: { code: "authority_revoked" },
        });
        const { jobs } = (await native({ op: "list" })) as { jobs: unknown[] };
        expect(jobs).toHaveLength(2);
        expect(jobs).toContainEqual(
          expect.objectContaining({ id: launched.receipt.jobId }),
        );
      } finally {
        finishRelease.resolve();
        finishLaunch.resolve();
        for (const close of resources.reverse()) await close();
      }
    }),
  process.platform === "win32" ? 360_000 : 50_000,
);

it.skipIf(skipManager)(
  "reopens the monitor and Manager host against the same accepted supervisor turn",
  () =>
    withManager(async ({ descriptor, workspace, state, command }) => {
      let close: (() => void) | undefined;
      function closeServices() {
        const current = close;
        close = undefined;
        current?.();
      }
      try {
        const { scope } = await openWorkspaceScope(workspace);
        let withheld = "";
        const reopen = async () => {
          const conversations = await ConversationService.open({
            owner: await ManagerHost.connect(descriptor, 5_000),
            workspace,
            stateDirectory: state,
          });
          const supervision = new SupervisionService({
            directory: state,
            scope: `supervision:${hash(scope)}`,
            conversations: {
              inspect: conversations.inspect.bind(conversations),
              inspectOperation:
                conversations.inspectOperation.bind(conversations),
              history: conversations.history.bind(conversations),
              start: conversations.start.bind(conversations),
              send: conversations.send.bind(conversations),
              control: conversations.control.bind(conversations),
              result: (conversationId, turnId) => {
                if (conversationId === withheld)
                  throw new SupervisionError(
                    "not_found",
                    "The fixture has not released this result yet.",
                  );
                return conversations.result(conversationId, turnId);
              },
            },
          });
          close = () => {
            supervision.close();
            conversations.close();
          };
          return { conversations, supervision };
        };
        let { conversations, supervision } = await reopen();
        const launch = {
          provider: "codex",
          environmentId: "fixture-env",
          cwd: ".",
        } as const;
        const target = (
          await conversations.start({ ...launch, operationId: "target" })
        ).conversationId;
        const supervisor = (
          await conversations.start({ ...launch, operationId: "supervisor" })
        ).conversationId;
        if (!target || !supervisor)
          throw new Error(
            "The fixture should provide both exact conversations",
          );
        withheld = supervisor;
        const { turnId: observed } = await conversations.send({
          operationId: "observed",
          conversationId: target,
          text: "Observed report",
        });
        if (!observed)
          throw new Error(
            "The fixture should provide the accepted target turn",
          );
        await expect
          .poll(() => conversations.result(target, observed))
          .toMatchObject({ final_text: "Observed report" });
        const { monitor } = await supervision.create({
          key: "monitor",
          mandate: {
            title: "Review accepted output",
            instruction: "Check the evidence",
            supervisor: { conversationId: supervisor },
            watches: [
              {
                kind: "conversation_turn",
                conversationId: target,
                turnId: observed,
              },
            ],
          },
        });
        await command("drop-send-reply");
        await supervision.tick();
        const sending = supervision.inspect(monitor.id).evaluation;
        expect(sending).toMatchObject({ phase: "sending", turnId: null });
        closeServices();
        expect(await command("restart")).toBe(2);
        ({ conversations, supervision } = await reopen());
        await supervision.tick();
        const recovered = supervision.inspect(monitor.id).evaluation;
        expect(recovered).toMatchObject({
          id: sending?.id,
          phase: "active",
          conversationId: supervisor,
        });
        if (!recovered?.turnId)
          throw new Error(
            "The retained owner operation should resolve to the original turn",
          );
        const evidenceId = supervision
          .activity(monitor.id)
          .items.find((event) => event.kind === "observed")?.data.evidenceId;
        if (typeof evidenceId !== "string")
          throw new Error("The original observation should remain available");
        if (sentinelPython) {
          const sentinel = await startSentinel(state);
          const env = {
            CONDUCTOR_MANAGER_DESCRIPTOR: descriptor,
            CONDUCTOR_STATE_DIR: state,
            CONDUCTOR_WORKSPACE: workspace,
            CONDUCTOR_SENTINEL_SUPERVISION_ACCESS: "1",
            CONDUCTOR_SENTINEL_URL: sentinel.url,
            CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
            CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
            CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
          };
          const clients: Client[] = [];
          const connect = async (
            group: string,
            access: Record<string, string> = {},
          ) => {
            const client = new Client({
              name: "supervision evidence access fixture",
              version: "1.0.0",
            });
            clients.push(client);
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
                env: { ...env, CONDUCTOR_MCP_GROUPS: group, ...access },
              }),
            );
            return client;
          };
          const { authority } = JSON.parse(
            recovered.prompt.split("\n", 2)[1] ?? "{}",
          );
          const page = { monitorId: monitor.id, evidenceId, offset: 0 };
          const read = (client: Client, offset: number) =>
            client.callTool({
              name: "read_supervision_evidence",
              arguments: { ...page, offset },
            });
          try {
            const inspected = execFileSync(
              process.execPath,
              [
                fileURLToPath(
                  new URL(
                    "../packages/orchestration/supervision/dist/cli.js",
                    import.meta.url,
                  ),
                ),
                "evaluation",
              ],
              {
                input: JSON.stringify({
                  monitorId: monitor.id,
                  evaluationId: recovered.id,
                }),
                env: { ...process.env, ...env },
                encoding: "utf8",
                timeout: process.platform === "win32" ? 45_000 : 5_000,
              },
            );
            expect(JSON.parse(inspected)).toMatchObject({
              id: recovered.id,
              turnId: recovered.turnId,
            });
            expect(inspected).not.toContain(authority);
            const evaluator = await connect("evaluation", {
              CONDUCTOR_MCP_EVALUATION_CONTEXT: JSON.stringify({
                monitorId: monitor.id,
                conversationId: supervisor,
                turnId: recovered.turnId,
                authority,
              }),
            });
            expect(
              await evaluator.callTool({
                name: "read_evaluation_evidence",
                arguments: { evidenceId, offset: 0 },
              }),
            ).toMatchObject({
              structuredContent: {
                text: expect.stringContaining("Observed report"),
              },
            });
            const operator = await connect("supervision");
            const pending = await read(operator, 0);
            expect(pending).toMatchObject({
              isError: true,
              structuredContent: { code: "policy_approval_required" },
            });
            expect(JSON.stringify(pending)).not.toContain("Observed report");
            const approvalId = pending.structuredContent?.approvalId;
            if (typeof approvalId !== "string")
              throw new Error("Expected the evidence review ID");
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
            const reviewed = await connect("supervision", {
              CONDUCTOR_SENTINEL_APPROVAL_OPERATION: `read_evidence:${monitor.id}`,
              CONDUCTOR_SENTINEL_APPROVAL_ID: approvalId,
            });
            expect(await read(reviewed, 1)).toMatchObject({
              isError: true,
              structuredContent: {
                code: "policy_denied",
                message: expect.stringContaining("approval_request_mismatch"),
              },
            });
            expect(await read(reviewed, 0)).toMatchObject({
              structuredContent: {
                text: expect.stringContaining("Observed report"),
              },
            });
          } finally {
            await Promise.allSettled(clients.map((client) => client.close()));
            await sentinel.close();
          }
        }
        supervision.checkpoint(
          {
            monitorId: monitor.id,
            evaluationId: recovered.id,
            conversationId: supervisor,
            turnId: recovered.turnId,
          },
          {
            state: "completed",
            progress: "Verified the original observed report",
            memory: "done",
            evidence: [evidenceId],
          },
        );
        await supervision.tick();
        expect(supervision.inspect(monitor.id).monitor.state).toBe("running");
        withheld = "";
        const exact = recovered.turnId;
        await expect
          .poll(() => conversations.result(supervisor, exact))
          .toMatchObject({ turn_id: exact, status: "completed" });
        await supervision.tick();
        expect(supervision.inspect(monitor.id).monitor).toMatchObject({
          state: "completed",
          evaluations: 1,
        });
        expect(supervision.evidence(monitor.id, evidenceId).data).toMatchObject(
          {
            turn_id: observed,
          },
        );
        const { monitor: recurring } = await supervision.create({
          key: "follow-conversation",
          mandate: {
            title: "Follow new results",
            instruction: "Review each new result",
            supervisor: { conversationId: supervisor },
            watches: [{ kind: "conversation_history", conversationId: target }],
          },
        });
        await supervision.tick();
        expect(supervision.inspect(recurring.id).evaluation).toBeNull();
        const newReport = await conversations.send({
          operationId: "later-report",
          conversationId: target,
          text: "Another observed report",
        });
        if (!newReport.turnId) throw new Error("Expected a new accepted turn");
        const newTurn = newReport.turnId;
        await expect
          .poll(() => conversations.result(target, newTurn))
          .toMatchObject({ final_text: "Another observed report" });
        closeServices();
        ({ conversations, supervision } = await reopen());
        await supervision.tick();
        const newEvidence = supervision
          .activity(recurring.id)
          .items.filter((event) => event.kind === "observed");
        expect(newEvidence).toHaveLength(1);
        expect(
          supervision.evidence(
            recurring.id,
            String(newEvidence[0]?.data.evidenceId),
          ).data,
        ).toMatchObject({
          turnId: newTurn,
          result: { final_text: "Another observed report" },
        });
        await supervision.tick();
        expect(
          supervision
            .activity(recurring.id)
            .items.filter((event) => event.kind === "observed"),
        ).toHaveLength(1);
        const question = await conversations.send({
          operationId: "target-question",
          conversationId: target,
          text: "question",
        });
        if (!question.turnId) throw new Error("Expected an active target turn");
        await expect
          .poll(() => conversations.inspect(target))
          .toMatchObject({
            requests: [expect.objectContaining({ turn_id: question.turnId })],
          });
        await supervision.tick();
        const attention = supervision
          .activity(recurring.id)
          .items.find(
            ({ kind, data }) =>
              kind === "observed" && data.status === "needs_input",
          );
        expect(attention).toBeDefined();
        expect(
          supervision.evidence(recurring.id, String(attention?.data.evidenceId))
            .data,
        ).toMatchObject({
          conversationId: target,
          turnId: question.turnId,
          requestId: expect.any(String),
        });
        await conversations.control({
          action: "interrupt",
          operationId: "stop-target-question",
          conversationId: target,
          turnId: question.turnId,
        });
        expect(await command("launch-count")).toBe(2);
        const cli = fileURLToPath(
          new URL(
            "../packages/orchestration/supervision/dist/cli.js",
            import.meta.url,
          ),
        );
        const inspected = execFileSync(process.execPath, [cli, "inspect"], {
          input: JSON.stringify({ monitorId: monitor.id }),
          encoding: "utf8",
          timeout: process.platform === "win32" ? 45_000 : 5_000,
          env: {
            ...process.env,
            CONDUCTOR_MANAGER_DESCRIPTOR: descriptor,
            CONDUCTOR_STATE_DIR: state,
            CONDUCTOR_WORKSPACE: workspace,
          },
        });
        expect(JSON.parse(inspected)).toMatchObject({
          monitor: { id: monitor.id, state: "completed", evaluations: 1 },
        });
      } finally {
        closeServices();
      }
    }),
  process.platform === "win32" ? 120_000 : 55_000,
);

const crashFixture = fileURLToPath(
  new URL("./fixtures/supervision-crash.mjs", import.meta.url),
);
type CrashInput = {
  descriptor: string;
  workspace: string;
  directory: string;
  scope: string;
  monitorId: string;
  supervisor: string;
} & (
  | { stage: "wakeup"; probeTurn: string }
  | { stage: "turn" }
  | {
      stage: "action";
      actor: EvaluationActor;
      followUp: { key: string; conversationId: string; text: string };
    }
);
type CrashSnapshot = {
  evaluation: { id: string; phase: string; turnId: string | null } | null;
  evaluations: number;
  evidence: string[];
  actionId?: string;
  receipt: ConversationOperation | null;
};

async function crashAt(input: CrashInput): Promise<CrashSnapshot> {
  const child = fork(crashFixture, [], { execArgv: [] });
  const exited = once(child, "exit");
  try {
    const waiting = once(child, "message", {
      signal: AbortSignal.timeout(
        process.platform === "win32" ? 45_000 : 15_000,
      ),
    });
    child.send(input);
    const snapshot = await Promise.race([
      waiting.then(([message]) => message as CrashSnapshot),
      exited.then(([code, signal]) => {
        throw new Error(
          `Conductor exited before the crash point (${code ?? signal})`,
        );
      }),
    ]);
    child.kill("SIGKILL");
    expect(await exited).toEqual([null, "SIGKILL"]);
    return snapshot;
  } finally {
    if (child.exitCode === null && child.signalCode === null) {
      child.kill("SIGKILL");
      await exited;
    }
  }
}

it.skipIf(skipManager).each(["wakeup", "turn", "action"] as const)(
  "recovers from a Conductor process kill after a durable %s",
  (stage) =>
    withManager(async ({ descriptor, workspace, state }) => {
      const { scope: workspaceScope } = await openWorkspaceScope(workspace);
      const scope = `supervision:${hash(workspaceScope)}`;
      const connect = async () =>
        ConversationService.open({
          owner: await ManagerHost.connect(descriptor, 5_000),
          workspace,
          stateDirectory: state,
        });
      let conversations = await connect();
      const launch = {
        provider: "codex",
        environmentId: "fixture-env",
        cwd: ".",
      } as const;
      let supervisor: string | null = null;
      let holdSupervisor = true;
      let recovering = false;
      let resumedSends = 0;
      let probeTurn: string | null = null;
      const open = (owner: ConversationService) =>
        new SupervisionService({
          directory: state,
          scope,
          conversations: {
            inspect: owner.inspect.bind(owner),
            inspectOperation: owner.inspectOperation.bind(owner),
            start: owner.start.bind(owner),
            control: owner.control.bind(owner),
            result(conversationId, turnId) {
              if (holdSupervisor && conversationId === supervisor)
                throw new SupervisionError(
                  "not_found",
                  "The fixture turn is still running",
                );
              return owner.result(conversationId, turnId);
            },
            send(request) {
              if (recovering) resumedSends++;
              if (recovering && stage !== "wakeup")
                throw new Error(
                  "Recovery must obtain the accepted receipt without sending again",
                );
              return owner.send(request);
            },
          },
        });
      let service = open(conversations);
      try {
        const target = (
          await conversations.start({ ...launch, operationId: "target" })
        ).conversationId;
        supervisor = (
          await conversations.start({ ...launch, operationId: "supervisor" })
        ).conversationId;
        if (!target || !supervisor)
          throw new Error("Expected exact conversations");
        const observed = (
          await conversations.send({
            operationId: "report",
            conversationId: target,
            text: "Accepted report",
          })
        ).turnId;
        if (!observed) throw new Error("Expected the accepted report turn");
        await expect
          .poll(() => conversations.result(target, observed))
          .toMatchObject({ final_text: "Accepted report" });

        if (stage === "wakeup") {
          // A second watch stops the scan between the first commit and evaluation admission.
          probeTurn = (
            await conversations.send({
              operationId: "pending",
              conversationId: target,
              text: "question",
            })
          ).turnId;
          if (!probeTurn) throw new Error("Expected the pending target turn");
          await expect
            .poll(() => conversations.inspect(target))
            .toMatchObject({
              requests: [expect.objectContaining({ turn_id: probeTurn })],
            });
        }
        const watch = (turnId: string) =>
          ({
            kind: "conversation_turn",
            conversationId: target,
            turnId,
          }) as const;
        const { monitor } = await service.create({
          key: "monitor",
          mandate: {
            title: "Review an accepted report",
            instruction: "Check the evidence",
            supervisor: { conversationId: supervisor },
            watches: probeTurn
              ? [watch(observed), watch(probeTurn)]
              : [watch(observed)],
            followUpTargets: [target],
          },
        });
        const context = {
          descriptor,
          workspace,
          directory: state,
          scope,
          monitorId: monitor.id,
          supervisor,
        };
        const followUp = {
          key: "follow-up",
          conversationId: target,
          text: "Confirm the report",
        };
        let trigger: CrashInput;
        switch (stage) {
          case "wakeup":
            if (!probeTurn)
              throw new Error("The wakeup barrier needs a second watch");
            trigger = { ...context, stage, probeTurn };
            break;
          case "turn":
            trigger = { ...context, stage };
            break;
          case "action": {
            await service.tick();
            const evaluation = service.inspect(monitor.id).evaluation;
            if (!evaluation?.turnId)
              throw new Error("Expected an active evaluation");
            trigger = {
              ...context,
              stage,
              followUp,
              actor: {
                monitorId: monitor.id,
                evaluationId: evaluation.id,
                conversationId: supervisor,
                turnId: evaluation.turnId,
              },
            };
            break;
          }
        }
        service.close();
        conversations.close();
        const before = await crashAt(trigger);
        expect(before.evidence).toHaveLength(1);
        const [initialEvidence] = before.evidence;
        if (!initialEvidence)
          throw new Error("Expected the committed wakeup evidence");
        recovering = true;
        conversations = await connect();
        service = open(conversations);
        const saved = service.inspect(monitor.id).evaluation;
        if (before.evaluation) expect(saved).toMatchObject(before.evaluation);
        else expect(saved).toBeNull();
        expect(service.inspect(monitor.id).monitor.evaluations).toBe(
          stage === "wakeup" ? 0 : 1,
        );
        expect(before.evaluations).toBe(stage === "wakeup" ? 0 : 1);
        expect(
          service.evidence(monitor.id, initialEvidence).data,
        ).toMatchObject({ turn_id: observed, final_text: "Accepted report" });
        if (stage === "action") {
          if (!before.actionId)
            throw new Error("Expected the pinned action identity");
          expect(
            service.action(monitor.id, before.actionId).receipt,
          ).toBeNull();
        }

        await service.tick();
        const recovered = service.inspect(monitor.id).evaluation;
        if (!recovered?.turnId)
          throw new Error("Expected the recovered supervisor turn");
        const actor = {
          monitorId: monitor.id,
          evaluationId: recovered.id,
          conversationId: supervisor,
          turnId: recovered.turnId,
        };
        if (before.evaluation) expect(recovered.id).toBe(before.evaluation.id);
        if (stage === "turn") {
          expect(before.evaluation).toMatchObject({
            phase: "sending",
            turnId: null,
          });
          expect(actor.turnId).toBe(before.receipt?.turnId);
        }
        if (stage === "action" && before.actionId) {
          expect(before.evaluation).toMatchObject({
            phase: "active",
            turnId: actor.turnId,
          });
          expect(service.action(monitor.id, before.actionId).receipt).toEqual(
            before.receipt,
          );
          const action = await service.followUp(actor, followUp);
          expect(action.id).toBe(before.actionId);
          expect(action.receipt).toEqual(before.receipt);
          const followed = before.receipt?.turnId;
          if (!followed)
            throw new Error("Expected the retained follow-up turn");
          await expect
            .poll(() => conversations.result(target, followed))
            .toMatchObject({ final_text: "Confirm the report" });
        }
        await service.watch(actor, [watch(observed), watch(observed)]);
        await service.tick();
        await service.tick();
        const evidence = service
          .activity(monitor.id)
          .items.filter(({ kind }) => kind === "observed")
          .map(({ data }) => String(data.evidenceId));
        expect(evidence).toHaveLength(stage === "action" ? 2 : 1);
        expect(evidence[0]).toBe(initialEvidence);
        if (probeTurn) {
          const probe = service
            .inspect(monitor.id)
            .watches.find(
              ({ target }) =>
                target.kind === "conversation_turn" &&
                target.turnId === probeTurn,
            );
          if (!probe?.active)
            throw new Error("Expected the unconsumed probe watch");
          service.unwatch(actor, [probe.id]);
        }
        const checkpointState = stage === "action" ? "waiting" : "completed";
        service.checkpoint(actor, {
          state: checkpointState,
          progress: "Evidence reviewed",
          memory: "",
          evidence,
        });
        holdSupervisor = false;
        await expect
          .poll(() => conversations.result(actor.conversationId, actor.turnId))
          .toMatchObject({ turn_id: actor.turnId, status: "completed" });
        await service.tick();
        expect(service.inspect(monitor.id).monitor).toMatchObject({
          state: checkpointState,
          progress: "Evidence reviewed",
          evaluations: 1,
        });
        expect(
          service.evaluation(monitor.id, actor.evaluationId),
        ).toMatchObject({
          phase: "settled",
          outcome: "completed",
          turnId: actor.turnId,
          checkpoint: { state: checkpointState, evidence },
        });
        expect(resumedSends).toBe(stage === "wakeup" ? 1 : 0);
      } finally {
        service.close();
        conversations.close();
      }
    }),
  process.platform === "win32" ? 120_000 : 55_000,
);
