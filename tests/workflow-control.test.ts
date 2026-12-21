import {
  type ChildProcess,
  execFile,
  execFileSync,
  spawn,
} from "node:child_process";
import { createHash, createHmac, randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, readFile, realpath, rm, writeFile } from "node:fs/promises";
import { createServer, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { Client } from "@modelcontextprotocol/client";
import { StdioClientTransport } from "@modelcontextprotocol/client/stdio";
import { afterEach, expect, test, vi } from "vitest";
import {
  canonicalDigest,
  OperationJournal,
  openPrivateDatabase,
} from "../packages/core/operations/dist/index.js";
import {
  openSentinelPolicy,
  SentinelPolicy,
  SentinelPolicyError,
} from "../packages/core/operations/dist/sentinel.js";
import {
  localRunnerTransport,
  RunnerError,
  RunnerTransportError,
} from "../packages/integrations/runner/dist/index.js";
import { AutomationService } from "../packages/orchestration/automation/dist/index.js";
import {
  scheduledSupervision,
  scheduledWorkflow,
  workflowSettlementSource,
} from "../packages/orchestration/automation-host/dist/targets.js";
import { WebhookInbox } from "../packages/orchestration/automation-host/dist/webhooks.js";
import type { ConversationOperation } from "../packages/orchestration/conversation/dist/index.js";
import { operationEventSource } from "../packages/orchestration/operation-management/dist/automation-source.js";
import { OperationManagement } from "../packages/orchestration/operation-management/dist/index.js";
import { workflowOperations } from "../packages/orchestration/operation-management/dist/sources.js";
import {
  SupervisionError,
  SupervisionService,
} from "../packages/orchestration/supervision/dist/index.js";
import { supervisionWorkflowIntervention } from "../packages/orchestration/supervision/dist/local.js";
import { localWorkflowLaunch } from "../packages/orchestration/supervision/dist/local-workflow-launch.js";
import { openCarrierIncidentNotices } from "../packages/orchestration/workflows/dist/carrier-incident-notices.js";
import { WorkflowControl } from "../packages/orchestration/workflows/dist/index.js";
import { openLocalWorkflowControl } from "../packages/orchestration/workflows/dist/local.js";
import { localAuthoring } from "../packages/workflow/authoring/dist/local.js";
import {
  compositionBounds,
  prepareSubworkflows,
} from "../packages/workflow/composition/dist/index.js";
import { openLocalWorkflowDefinitions } from "../packages/workflow/definitions/dist/local.js";
import {
  installScheduleReview,
  reviseWorkflowBudgetReview,
  sentinelPython,
  startSentinel,
} from "./fixtures/sentinel.js";
import {
  holdWorkflowReply,
  workflowEffectOwner,
  workflowStopReceipt,
} from "./fixtures/workflow-effect-owner.js";

const binary = process.env.CONDUCTOR_RUNNER_BINARY;
const irCli = process.env.CONDUCTOR_IR_CLI;
const carrierPython = process.env.CONDUCTOR_CARRIER_FIXTURE_PYTHON;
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

async function workflowMcp(env: Record<string, string>, server = "workflows") {
  const client = new Client({ name: "workflow-fixture", version: "1.0.0" });
  await client.connect(
    new StdioClientTransport({
      command: process.execPath,
      args: [
        fileURLToPath(
          new URL(`../packages/mcps/dist/${server}.js`, import.meta.url),
        ),
      ],
      env,
    }),
  );
  functionExit.unshift(() => client.close());
  return client;
}

function publishScheduleThreshold(python: string, root: string) {
  execFileSync(python, [
    "-c",
    `import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
policy = {"schema_version": 1, "id": "automation-budget-schedule", "operation": "automation.create",
    "scope": {"type": "project", "id": "fixture-project"},
    "rules": [{"id": "allow-threshold", "effect": "ALLOW", "reason": "Register a reviewed project spend threshold.",
               "when": {"field": "context.project_budget_threshold.percent", "op": "eq", "value": 60}}]}
disable = {**policy, "id": "automation-budget-disable", "operation": "automation.disable",
    "rules": [{"id": "allow-disable", "effect": "ALLOW", "reason": "Pause the fixture schedule.",
               "when": {"field": "resource_id", "op": "eq", "value": "approved"}}]}
for document in (policy, disable):
    draft = s.save_draft(document)
    s.publish(document["id"], expected_generation=draft["draft_generation"])`,
    join(root, "sentinel.sqlite3"),
  ]);
}

test.skipIf(!binary || !irCli || !sentinelPython)(
  "suspends a native workflow schedule on measured project spend and reviews re-enable after rollover",
  async () => {
    if (!sentinelPython || !irCli)
      throw new Error("Configure Sentinel and IR.");
    const root = await scratch();
    const marker = join(root, "next-budget-day");
    const sentinel = await startSentinel(root, 100, {
      clock: {
        before: "2026-12-16T23:59:00Z",
        after: "2026-12-17T00:00:01Z",
        marker,
      },
    });
    functionExit.push(sentinel.close);
    const runner = await start(join(root, "runner"));
    publishScheduleThreshold(sentinelPython, root);
    const credentials = {
      url: sentinel.url,
      token: sentinel.client,
      project: "fixture-project",
      actor: "fixture-actor",
    };
    const policy = new SentinelPolicy(credentials);
    const scope = "workspace:project-budget-suspension";
    const directory = join(root, "operations");
    const definitions = openLocalWorkflowDefinitions({
      directory: join(root, "definitions"),
      scope,
      irCliPath: irCli,
    });
    close.push(() => definitions.close());
    const { reference } = await definitions.publish({
      definitionId: "approved",
      source: JSON.stringify(await fixture("verify")),
    });
    const route = { id: "project-budget:runner", socket: runner.socket };
    const workflows = openLocalWorkflowControl({
      directory,
      definitions,
      scope,
      route,
      jobBudget: { policy, heartbeatSeconds: 3 },
    });
    close.unshift(workflows.close);
    let now = 1_000;
    const open = (admission: SentinelPolicy) =>
      new AutomationService({
        directory,
        scope,
        policy: admission,
        now: () => now,
        pollMs: 60_000,
        targets: {
          workflow: scheduledWorkflow({
            control: workflows.control,
            scope,
            route: route.id,
          }),
        },
      });
    let automation = open(policy);
    close.unshift(() => automation.close());
    const schedule = await automation.createAuthorized({
      key: "project-threshold",
      timing: { at: now, intervalSeconds: 30 },
      concurrency: 2,
      target: {
        kind: "workflow",
        reference: reference.definitionId,
        input: { definition: reference, inputs: await fixture("inputs") },
      },
      suspendOnBudget: { metric: "tokens", period: "day", percent: 60 },
    });
    await automation.tick();
    const first = automation.inspect(schedule.id)?.occurrences[0];
    const receipt = first?.receipt as {
      reference?: { runDecisionId?: string; jobId?: string };
    };
    const decisionId = receipt?.reference?.runDecisionId;
    const jobId = receipt?.reference?.jobId;
    expect(first).toMatchObject({ state: "admitted" });
    expect(decisionId).toEqual(expect.any(String));
    await vi.waitFor(
      async () => {
        expect(
          await runner.request({ op: "inspect", id: jobId }),
        ).toMatchObject({ state: "completed" });
      },
      { timeout: 8_000 },
    );
    const meter = await fetch(`${sentinel.url}/v1/token-usage`, {
      method: "POST",
      headers: {
        authorization: `Bearer ${sentinel.meter}`,
        "content-type": "application/json",
      },
      body: JSON.stringify({
        schema_version: 1,
        decision_id: decisionId,
        receipt_id: "threshold-measurement",
        input_tokens: 40,
        output_tokens: 20,
      }),
    });
    expect(meter.status).toBe(200);
    expect(await meter.json()).toMatchObject({ day: "2026-12-16" });
    now += 30_000;
    await automation.tick();
    const blocked = automation.inspect(schedule.id);
    expect(blocked).toMatchObject({
      schedule: {
        revision: 2,
        enabled: false,
        lastSuspension: {
          reason: "project_budget_threshold",
          decisionId: expect.any(String),
          resumedAt: null,
          budget: {
            metric: "tokens",
            state: "reached",
            used: "60",
            limit: "100",
            window: { starts_on: "2026-12-16", ends_before: "2026-12-17" },
          },
        },
      },
      occurrences: expect.arrayContaining([
        expect.objectContaining({
          state: "skipped",
          receipt: { reason: "automation_project_budget_reached" },
        }),
      ]),
    });
    automation.close();
    automation = open(policy);
    await expect(
      automation.setEnabledAuthorized(schedule.id, 2, true),
    ).rejects.toMatchObject({
      code: "policy_denied",
      decision: { reason: "automation_project_budget_reached" },
    });
    const uncovered = await automation.createAuthorized({
      key: "missing-cost-budget",
      timing: { at: now },
      target: schedule.target,
      suspendOnBudget: { metric: "cost", period: "day", percent: 60 },
    });
    await automation.tick();
    expect(automation.inspect(uncovered.id)).toMatchObject({
      schedule: { enabled: true, lastSuspension: null },
      occurrences: [
        { state: "pending", detail: "automation_project_budget_unavailable" },
      ],
    });
    now += 31_000;
    await automation.tick();
    expect(await runner.request({ op: "list" })).toMatchObject({
      jobs: [{ id: jobId }],
    });
    expect(
      automation
        .inspect(schedule.id)
        ?.occurrences.find(({ id }) => id === first?.id),
    ).toMatchObject({
      state: "admitted",
      ownerState: "settled",
    });
    await writeFile(marker, "next-day");
    const pending = await automation
      .setEnabledAuthorized(schedule.id, 2, true)
      .catch((error) => error);
    expect(pending).toMatchObject({
      code: "policy_approval_required",
      decision: { approval_id: expect.any(String) },
    });
    const approvalId = pending.decision.approval_id;
    expect(
      (
        await fetch(`${sentinel.url}/v1/approvals/${approvalId}/review`, {
          method: "POST",
          headers: {
            authorization: `Bearer ${sentinel.operator}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({ resolution: "approved" }),
        })
      ).status,
    ).toBe(200);
    automation.close();
    automation = open(
      new SentinelPolicy({
        ...credentials,
        approval: {
          operationKey: `automation-admin:${canonicalDigest([schedule.id, 2, "enable"])}`,
          approvalId,
        },
      }),
    );
    expect(
      await automation.setEnabledAuthorized(schedule.id, 2, true),
    ).toMatchObject({
      revision: 3,
      enabled: true,
      lastSuspension: { resumedAt: now },
    });
    await automation.tick();
    const list = (await runner.request({ op: "list" })) as {
      jobs: { id: string }[];
    };
    expect(list.jobs).toHaveLength(2);
  },
  process.platform === "win32" ? 105_000 : 40_000,
);

test
  .skipIf(!binary || !irCli || !sentinelPython)
  .each(["active", "operator-paused", "rolling-cost"])(
  "rechecks measured spend at native workflow handoff and recovers a staged reservation (%s)",
  async (scheduleState) => {
    if (!sentinelPython || !irCli)
      throw new Error("Configure Sentinel and IR.");
    const root = await scratch();
    const rolling = scheduleState === "rolling-cost";
    const clockMarker = join(root, "rolling-cost-cleared");
    const sentinel = await startSentinel(
      root,
      100,
      rolling
        ? {
            clock: {
              before: "2026-12-16T12:00:00Z",
              after: "2026-12-16T12:01:01Z",
              marker: clockMarker,
            },
          }
        : undefined,
    );
    functionExit.push(sentinel.close);
    const runner = await start(join(root, "runner"));
    publishScheduleThreshold(sentinelPython, root);
    if (rolling)
      execFileSync(sentinelPython, [
        "-c",
        "import sys; from sentinel import Sentinel; Sentinel(sys.argv[1]).set_daily_cost_budget('fixture-project', 'USD', '100')",
        join(root, "sentinel.sqlite3"),
      ]);
    const credentials = {
      url: sentinel.url,
      token: sentinel.client,
      project: "fixture-project",
      actor: "fixture-actor",
    };
    const policy = new SentinelPolicy(credentials);
    const scope = "workspace:project-budget-handoff";
    const directory = join(root, "operations");
    const definitions = openLocalWorkflowDefinitions({
      directory: join(root, "definitions"),
      scope,
      irCliPath: irCli,
    });
    close.push(() => definitions.close());
    const { reference } = await definitions.publish({
      definitionId: "approved",
      source: JSON.stringify(await fixture("verify")),
    });
    const inputs = await fixture("inputs");
    let submitted = 0;
    let sealAttempts = 0;
    const route = {
      id: "project-budget:runner",
      async request(request: Parameters<typeof runner.request>[0]) {
        if (request.op === "submit" || request.op === "submit_with_budget")
          submitted++;
        const reply = await runner.request(request);
        if (request.op === "seal_unsubmitted" && ++sealAttempts === 1)
          throw new RunnerTransportError(
            "Seal reply lost",
            "runner_connection",
          );
        return reply;
      },
    };
    const journal = new OperationJournal(directory);
    close.unshift(() => journal.close());
    const workflows = new WorkflowControl({
      journal,
      scope,
      route,
      definitions,
      jobBudget: { policy, heartbeatSeconds: 3 },
    });
    const previous = await workflows.submit({
      key: "metered",
      reference,
      inputs,
    });
    const previousId = previous.reference.jobId;
    const meteredDecisionId = previous.reference.runDecisionId;
    expect(meteredDecisionId).toEqual(expect.any(String));
    await vi.waitFor(
      async () => {
        expect(
          await runner.request({ op: "inspect", id: previousId }),
        ).toMatchObject({ state: "completed" });
      },
      { timeout: 8_000 },
    );
    await workflows.reconcileJobBudgets();
    expect(await policy.inspectRun(String(meteredDecisionId))).toMatchObject({
      status: "succeeded",
    });
    let stagedDecision: string | undefined;
    const report = policy.reportRun.bind(policy);
    const onBudgetStart = vi
      .spyOn(policy, "reportRun")
      .mockImplementation(async (...args) => {
        const confirmed = await report(...args);
        if (confirmed && args[1] === "started" && !stagedDecision) {
          stagedDecision = args[0];
          const endpoint = rolling ? "cost-usage" : "token-usage";
          const receipt = await fetch(`${sentinel.url}/v1/${endpoint}`, {
            method: "POST",
            headers: {
              authorization: `Bearer ${sentinel.meter}`,
              "content-type": "application/json",
            },
            body: JSON.stringify({
              schema_version: 1,
              decision_id: meteredDecisionId,
              receipt_id: "spend-at-handoff",
              ...(rolling
                ? { amount: "60", currency: "USD" }
                : { input_tokens: 40, output_tokens: 20 }),
            }),
          });
          expect(receipt.status).toBe(200);
        }
        return confirmed;
      });
    let now = 1_000;
    const open = (admission = policy) =>
      new AutomationService({
        directory,
        scope,
        policy: admission,
        now: () => now,
        pollMs: 100,
        targets: {
          workflow: scheduledWorkflow({
            control: workflows,
            scope,
            route: route.id,
          }),
        },
      });
    let automation = open();
    close.unshift(() => automation.close());
    const register = (key: string) =>
      automation.createAuthorized({
        key,
        timing: { at: now, intervalSeconds: 30 },
        target: {
          kind: "workflow",
          reference: reference.definitionId,
          input: { definition: reference, inputs },
        },
        suspendOnBudget: rolling
          ? {
              metric: "cost",
              period: "rolling",
              window_seconds: 60,
              percent: 60,
            }
          : { metric: "tokens", period: "day", percent: 60 },
      });
    const schedule = await register("threshold-crossed-during-handoff");
    const recheck = policy.recheckAutomationBudgetDispatch.bind(policy);
    const beforeRecheck = vi
      .spyOn(policy, "recheckAutomationBudgetDispatch")
      .mockImplementation(async (id) => {
        if (scheduleState === "operator-paused") {
          expect(
            await automation.setEnabledAuthorized(schedule.id, 1, false),
          ).toMatchObject({ enabled: false, revision: 2 });
        }
        return recheck(id);
      });
    try {
      await automation.tick(1);
    } finally {
      onBudgetStart.mockRestore();
      beforeRecheck.mockRestore();
    }
    expect(stagedDecision).toEqual(expect.any(String));
    expect(sealAttempts).toBe(0);
    const blocked = () => automation.inspect(schedule.id);
    expect(blocked()).toMatchObject({
      schedule: {
        enabled: false,
        revision: 2,
        lastSuspension:
          scheduleState === "operator-paused"
            ? null
            : {
                budget: rolling
                  ? {
                      state: "reached",
                      used: "60000000",
                      limit: "100000000",
                      currency: "USD",
                      window_seconds: 60,
                      window: { kind: "rolling" },
                    }
                  : { state: "reached", used: "60", limit: "100" },
              },
      },
      occurrences: [
        {
          state: "skipped",
          detail: "automation_budget_handoff_cleanup",
          receipt: { reason: "automation_project_budget_reached" },
        },
      ],
    });
    expect(await policy.inspectRun(String(stagedDecision))).toMatchObject({
      status: "running",
    });
    await automation.tick(1);
    expect(sealAttempts).toBe(1);
    expect(blocked()?.occurrences[0]?.detail).toBe(
      "automation_budget_handoff_cleanup",
    );
    automation.close();
    automation = open();
    now += 1_000;
    await automation.tick(1);
    expect(sealAttempts).toBe(2);
    expect(blocked()?.occurrences[0]).toMatchObject({
      state: "skipped",
      detail: "automation_budget_handoff_closed",
      receipt: { reason: "automation_project_budget_reached" },
    });
    expect(await policy.inspectRun(String(stagedDecision))).toMatchObject({
      status: "failed",
    });
    expect(submitted).toBe(1);
    expect(await runner.request({ op: "list" })).toMatchObject({
      jobs: [{ id: previousId }],
    });
    if (rolling) {
      await expect(
        automation.setEnabledAuthorized(schedule.id, 2, true),
      ).rejects.toMatchObject({
        decision: { reason: "automation_project_budget_reached" },
      });
      await writeFile(clockMarker, "elapsed");
      const pending = await automation
        .setEnabledAuthorized(schedule.id, 2, true)
        .catch((error) => error);
      expect(pending).toMatchObject({
        code: "policy_approval_required",
        decision: { approval_id: expect.any(String) },
      });
      const approvalId = pending.decision.approval_id;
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
      automation.close();
      automation = open(
        new SentinelPolicy({
          ...credentials,
          approval: {
            operationKey: `automation-admin:${canonicalDigest([schedule.id, 2, "enable"])}`,
            approvalId,
          },
        }),
      );
      now += 31_000;
      expect(
        await automation.setEnabledAuthorized(schedule.id, 2, true),
      ).toMatchObject({
        enabled: true,
        revision: 3,
        lastSuspension: { resumedAt: now },
      });
      await automation.tick(1);
      expect(submitted).toBe(2);
    }
  },
  process.platform === "win32" ? 105_000 : 40_000,
);

test.skipIf(!binary || !irCli || !sentinelPython)(
  "requires current Reader, Runner, and source decisions for exact cross-scope workflow payloads",
  async () => {
    if (!sentinelPython || !irCli)
      throw new Error("Configure Sentinel and IR.");
    const python = sentinelPython;
    const root = await scratch();
    const sentinel = await startSentinel(root);
    functionExit.push(sentinel.close);
    const directory = join(root, "operations");
    const scope = "workspace:payload-source";
    const route = "runner:payload-source";
    const actor = "payload-runner";
    const reader = {
      scope: "workspace:payload-reader",
      project: "fixture-project",
      actor: "fixture-actor",
    };
    const source = {
      scope,
      project: "payload-source",
      actor: "payload-discloser",
    };
    const db = join(root, "sentinel.sqlite3");
    const { runnerToken, sourceToken, operator } = JSON.parse(
      execFileSync(
        sentinelPython,
        [
          "-c",
          `import json, sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
reader, source, actor = json.loads(sys.argv[2])
def policy(project, operation, effect, field):
    rule = {"id": "exact-read", "effect": effect, "reason": "Allow or review classified workflow payloads.",
            "when": {"field": field, "op": "exists"}}
    if effect == "REQUIRE_APPROVAL":
        rule["independent_reviewer"] = True
    draft = s.save_draft({"schema_version": 1, "id": operation, "operation": operation,
        "scope": {"type": "project", "id": project}, "rules": [rule]})
    s.publish(operation, expected_generation=draft["draft_generation"])
for access in ("inputs", "result"):
    policy(reader["project"], "operations.cross_scope_" + access + "_request", "ALLOW", "context.grant_id")
    policy(source["project"], "operations.cross_scope_" + access,
           "REQUIRE_APPROVAL" if access == "result" else "ALLOW", "context.runner_payload_digest")
for access, effect in (("list", "ALLOW"), ("inspect", "ALLOW"), ("result", "REQUIRE_APPROVAL")):
    policy(source["project"], "runner.workflow." + access, effect, "context.runner_home")
print(json.dumps({
    "runnerToken":s.issue_credential(source["project"], actor, "client")["token"],
    "sourceToken":s.issue_credential(source["project"], source["actor"], "client")["token"],
    "operator":s.issue_credential(source["project"], "payload-reviewer", "operator")["token"],
}))`,
          db,
          JSON.stringify([reader, source, actor]),
        ],
        { encoding: "utf8" },
      ),
    );
    const runner = await start(join(root, "runner"), {
      RUNNER_SENTINEL_URL: sentinel.url,
      RUNNER_SENTINEL_TOKEN: runnerToken,
      RUNNER_SENTINEL_PROJECT: source.project,
      RUNNER_SENTINEL_ACTOR: actor,
      RUNNER_SENTINEL_SCOPE: scope,
      RUNNER_SENTINEL_ROUTE: route,
      RUNNER_SENTINEL_WORKFLOW_ACCESS: "1",
    });
    const definitions = openLocalWorkflowDefinitions({
      scope,
      directory: join(root, "definitions"),
      irCliPath: irCli,
    });
    close.push(() => definitions.close());
    const { reference } = await definitions.publish({
      definitionId: "payload-workflow",
      source: JSON.stringify(await fixture("verify")),
    });
    const host = openLocalWorkflowControl({
      directory,
      scope,
      route: { id: route, socket: runner.socket },
      definitions,
    });
    close.unshift(host.close);
    const inputs = { title: "private-input", body: "private workflow body" };
    const first = await host.control.submit({
      key: "disclosed",
      inputs,
      reference,
    });
    const other = await host.control.submit({
      key: "other",
      inputs,
      reference,
    });
    const operationId = first.reference.operationId;
    const job = first.job.id;
    await vi.waitFor(
      async () => {
        expect(await runner.request({ op: "list" })).toMatchObject({
          jobs: expect.arrayContaining([
            expect.objectContaining({ id: job, state: "completed" }),
          ]),
        });
      },
      { timeout: 8_000 },
    );
    const post = (path: string, payload: unknown) =>
      fetch(`${sentinel.url}/v1/${path}`, {
        method: "POST",
        headers: {
          authorization: `Bearer ${operator}`,
          "content-type": "application/json",
        },
        body: JSON.stringify(payload),
      });
    const issue = async (access: "inputs" | "result") => {
      const response = await post("workflow-disclosure-grants", {
        access,
        grant_key: `payload-${access}`,
        owner_actor: actor,
        owner_job_id: job,
        operation_id: operationId,
        owner_route: route,
        source,
        reader,
        expires_at: new Date(Date.now() + 60 * 60 * 1000).toISOString(),
      });
      expect(response.status).toBe(200);
      return (await response.json()).id as string;
    };
    const inputGrant = await issue("inputs");
    const resultGrant = await issue("result");
    const cli = fileURLToPath(
      new URL(
        "../packages/orchestration/operation-management/dist/cli.js",
        import.meta.url,
      ),
    );
    const execute = promisify(execFile);
    const readEnv = (
      access: "inputs" | "result",
      grantId: string,
      approvalId = "",
      url = sentinel.url,
    ) => ({
      CONDUCTOR_OPERATIONS_SCOPE: reader.scope,
      CONDUCTOR_OPERATIONS_CROSS_SCOPE_GRANT: JSON.stringify({
        grantId,
        access,
        view: `workflow_${access}`,
        reader,
        source,
        route,
        operationId,
        sourceDirectory: directory,
        sourceRunnerEndpoint: runner.socket,
      }),
      CONDUCTOR_OPERATIONS_CROSS_SCOPE_SOURCE_TOKEN: sourceToken,
      CONDUCTOR_OPERATIONS_CROSS_SCOPE_SOURCE_APPROVAL_ID: approvalId,
      CONDUCTOR_SENTINEL_URL: url,
      CONDUCTOR_SENTINEL_PROJECT: reader.project,
      CONDUCTOR_SENTINEL_ACTOR: reader.actor,
      CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
      CONDUCTOR_SENTINEL_MODE: "enforce",
    });
    const read = (
      access: "inputs" | "result",
      grantId: string,
      approvalId = "",
      url = sentinel.url,
    ) => {
      const view = `workflow_${access}`;
      const child = execute(process.execPath, [cli, `${access}-cross-scope`], {
        env: { ...process.env, ...readEnv(access, grantId, approvalId, url) },
        timeout: 15_000,
      });
      child.child.stdin?.end(
        JSON.stringify({ operationId, sourceScope: scope, route, view }),
      );
      return child.then(({ stdout }) => JSON.parse(stdout));
    };
    expect(await read("inputs", inputGrant)).toEqual({
      schema: "conductor.workflow-inputs/v1",
      operationId,
      route,
      sourceScope: scope,
      revision: expect.any(Number),
      view: "workflow_inputs",
      inputs,
    });
    const inputsMcp = await workflowMcp(
      {
        ...readEnv("inputs", inputGrant),
        CONDUCTOR_MCP_GROUPS: "operations",
      },
      "orchestration",
    );
    expect(
      await inputsMcp.callTool({
        name: "read_cross_scope_workflow_inputs",
        arguments: {
          operationId,
          sourceScope: scope,
          route,
          view: "workflow_inputs",
        },
      }),
    ).toMatchObject({ isError: false, structuredContent: { inputs } });
    const denied = {
      stdout: "",
      stderr: expect.stringContaining("policy_denied"),
    };
    await expect(read("result", inputGrant)).rejects.toMatchObject(denied);
    const nativeRequest = {
      op: "workflow_disclosure",
      id: other.job.id,
      submission_key: other.job.submission.key,
      access: "inputs",
      grant_id: inputGrant,
      binding_digest: "a".repeat(64),
    };
    await expect(runner.request(nativeRequest)).rejects.toMatchObject({
      code: "policy_denied",
    });
    const unprotected = await start(join(root, "unprotected-runner"));
    await expect(unprotected.request(nativeRequest)).rejects.toMatchObject({
      code: "policy_unavailable",
    });

    const approve = async (
      error: { stdout: string; stderr: string },
      operation: string,
    ) => {
      expect(error.stdout).toBe("");
      const { code, approvalId } = JSON.parse(error.stderr);
      expect(code).toBe("policy_approval_required");
      expect(approvalId).toEqual(expect.any(String));
      const path = `approvals/${approvalId}`;
      const response = await fetch(`${sentinel.url}/v1/${path}`, {
        headers: { authorization: `Bearer ${operator}` },
      });
      const record = await response.json();
      expect(record.request.operation).toBe(operation);
      expect(JSON.stringify(record)).not.toMatch(
        /private-input|private workflow body/,
      );
      expect(
        (await post(`${path}/review`, { resolution: "approved" })).status,
      ).toBe(200);
      return approvalId as string;
    };
    const nativeApproval = await approve(
      await read("result", resultGrant).catch((error) => error),
      "runner.workflow.result",
    );
    const sourceApproval = await vi.waitFor(
      async () => {
        const pending = await read("result", resultGrant).catch(
          (error) => error,
        );
        expect(JSON.parse(pending.stderr).approvalId).not.toBe(nativeApproval);
        return await approve(pending, "operations.cross_scope_result");
      },
      { timeout: 8_000 },
    );
    const resultMcp = await workflowMcp(
      {
        ...readEnv("result", resultGrant),
        CONDUCTOR_MCP_GROUPS: "operations",
      },
      "orchestration",
    );
    expect(
      await resultMcp.callTool({
        name: "read_cross_scope_workflow_result",
        arguments: {
          operationId,
          sourceScope: scope,
          route,
          view: "workflow_result",
        },
      }),
    ).toMatchObject({
      isError: false,
      structuredContent: {
        state: "completed",
        result: { result: expect.objectContaining({ passed: true }) },
      },
    });
    expect(await read("result", resultGrant, sourceApproval)).toEqual({
      schema: "conductor.workflow-result/v1",
      operationId,
      route,
      sourceScope: scope,
      revision: expect.any(Number),
      view: "workflow_result",
      state: "completed",
      result: { result: expect.objectContaining({ passed: true }) },
    });

    let releaseAttempts = 0;
    let proxyError: unknown;
    const proxy = createServer((request, response) => {
      void (async () => {
        const chunks: Buffer[] = [];
        for await (const chunk of request) chunks.push(Buffer.from(chunk));
        let body = chunks.length
          ? Buffer.concat(chunks).toString("utf8")
          : undefined;
        const path = request.url ?? "/";
        if (
          path === `/v1/workflow-disclosure-grants/${resultGrant}/release` &&
          body
        ) {
          const release = JSON.parse(body);
          expect(release.runner_decision_id).toEqual(expect.any(String));
          releaseAttempts += 1;
          if (releaseAttempts === 1) {
            body = JSON.stringify({
              ...release,
              runner_decision_id: release.source_decision_id,
            });
          } else {
            execFileSync(python, [
              "-c",
              `import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
operation = "runner.workflow.result"
current = s.get_policy(operation)
document = current["draft"]
rule = document["rules"][0]
rule.pop("independent_reviewer")
rule.update(effect="DENY", reason="Withdraw the Runner result read.")
draft = s.save_draft(document, expected_generation=current["draft_generation"])
s.publish(operation, expected_generation=draft["draft_generation"])`,
              db,
            ]);
          }
        }
        const reply = await fetch(new URL(path, sentinel.url), {
          method: request.method,
          headers: {
            authorization: request.headers.authorization ?? "",
            "content-type": "application/json",
          },
          body,
        });
        response.writeHead(reply.status, {
          "content-type": "application/json",
        });
        response.end(await reply.text());
      })().catch((error) => {
        proxyError ??= error;
        response.destroy();
      });
    });
    proxy.listen(0, "127.0.0.1");
    functionExit.unshift(
      () => new Promise<void>((resolve) => proxy.close(() => resolve())),
    );
    await once(proxy, "listening");
    const proxyUrl = `http://127.0.0.1:${(proxy.address() as AddressInfo).port}`;
    await expect(
      read("result", resultGrant, sourceApproval, proxyUrl),
    ).rejects.toMatchObject(denied);
    await expect(
      read("result", resultGrant, sourceApproval, proxyUrl),
    ).rejects.toMatchObject(denied);
    expect(proxyError).toBeUndefined();
    expect(releaseAttempts).toBe(2);
    expect(await read("inputs", inputGrant)).toMatchObject({ inputs });
  },
  process.platform === "win32" ? 120_000 : 50_000,
);

test.skipIf(!binary || !irCli || !sentinelPython)(
  "lists and exports only explicitly granted native workflow admissions across scopes",
  async () => {
    if (!sentinelPython || !irCli)
      throw new Error("Configure Sentinel and IR.");
    const root = await scratch();
    const sentinel = await startSentinel(root);
    functionExit.push(sentinel.close);
    const runner = await start(join(root, "runner"));
    const directory = join(root, "operations");
    const reader = {
      scope: "workspace:collection-reader",
      project: "fixture-project",
      actor: "fixture-actor",
    };
    const source = {
      scope: "workspace:collection-source",
      project: "collection-source",
      actor: "collection-discloser",
    };
    const route = "runner:collection";
    const definitions = openLocalWorkflowDefinitions({
      directory: join(root, "definitions"),
      scope: source.scope,
      irCliPath: irCli,
    });
    close.push(() => definitions.close());
    const { reference } = await definitions.publish({
      definitionId: "collection-workflow",
      source: JSON.stringify(await fixture("verify")),
    });
    const host = openLocalWorkflowControl({
      directory,
      scope: source.scope,
      route: { id: route, socket: runner.socket },
      definitions,
    });
    close.unshift(host.close);
    const inputs = { title: "private-title", body: "private workflow body" };
    const submit = (key: string) =>
      host.control.submit({ key, reference, inputs });
    const first = await submit("private-first");
    const second = await submit("private-second");
    const hidden = await submit("private-hidden");
    await vi.waitFor(
      async () => {
        expect(await host.control.result("private-first")).toMatchObject({
          state: "completed",
        });
      },
      { timeout: 8_000 },
    );
    const allowed = [
      first.reference.operationId,
      second.reference.operationId,
    ].sort();
    const journal = new OperationJournal(directory);
    close.unshift(() => journal.close());
    const foreign = journal.admit(
      { scope: "workspace:other", kind: "workflow", key: "foreign" },
      { owner: "runner", route },
      { digest: "foreign" },
    ).id;
    const wrongRoute = journal.admit(
      { scope: source.scope, kind: "workflow", key: "other-route" },
      { owner: "runner", route: "runner:other" },
      { digest: "other-route" },
    ).id;
    const wrongKind = journal.admit(
      { scope: source.scope, kind: "conversation", key: "wrong-kind" },
      { owner: "runner", route },
      { digest: "wrong-kind" },
    ).id;
    const operationIds = [
      wrongKind,
      ...allowed,
      foreign,
      wrongRoute,
      randomUUID(),
    ];
    const { client, reviewer } = JSON.parse(
      execFileSync(
        sentinelPython,
        [
          "-c",
          `import json, sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
reader, source = json.loads(sys.argv[2])
for access in ("list", "export"):
    for principal, suffix in ((reader, "_request"), (source, "")):
        operation = "operations.cross_scope_" + access + suffix
        rule = {"id": "collection-access", "effect": "ALLOW", "reason": "Permit exact classified collection metadata.",
                "when": {"field": "context.data_classification", "op": "eq",
                         "value": "retained_workflow_admission_metadata"}}
        if not suffix:
            rule["when"] = {"all": [rule["when"], {"field": "context.source_total_count", "op": "eq", "value": 2}]}
            if access == "export":
                rule.update(effect="REQUIRE_APPROVAL", independent_reviewer=True)
        policy = {"schema_version": 1, "id": operation, "scope": {"type": "project", "id": principal["project"]},
                  "operation": operation, "rules": [rule]}
        draft = s.save_draft(policy)
        s.publish(operation, expected_generation=draft["draft_generation"])
print(json.dumps({
    "client": s.issue_credential(source["project"], source["actor"], "client")["token"],
    "reviewer": s.issue_credential(source["project"], "independent-reviewer", "operator")["token"],
}))`,
          join(root, "sentinel.sqlite3"),
          JSON.stringify([reader, source]),
        ],
        { encoding: "utf8" },
      ),
    );
    const post = (path: string, payload: unknown) =>
      fetch(`${sentinel.url}/v1/${path}`, {
        method: "POST",
        headers: {
          authorization: `Bearer ${reviewer}`,
          "content-type": "application/json",
        },
        body: JSON.stringify(payload),
      });
    const issue = async (access: "list" | "export") => {
      const grant = await post("workflow-disclosure-grants", {
        access,
        grant_key: `${access}-workflow-admissions`,
        expires_at: new Date(Date.now() + 60 * 60 * 1000).toISOString(),
        operation_ids: operationIds,
        owner_route: route,
        reader,
        source,
      });
      expect(grant.status).toBe(200);
      return (await grant.json()) as { id: string; operation_ids: string[] };
    };
    const list = await issue("list");
    const exported = await issue("export");
    expect(list.operation_ids).toEqual(operationIds.toSorted());
    const view = "workflow_admission_metadata";
    const base = { sourceScope: source.scope, route, view };
    const cli = fileURLToPath(
      new URL(
        "../packages/orchestration/operation-management/dist/cli.js",
        import.meta.url,
      ),
    );
    const execute = promisify(execFile);
    const readEnv = (
      access: "list" | "export",
      grantId: string,
      approvalId = "",
      ids = operationIds,
    ) => ({
      CONDUCTOR_OPERATIONS_SCOPE: reader.scope,
      CONDUCTOR_OPERATIONS_CROSS_SCOPE_GRANT: JSON.stringify({
        grantId,
        access,
        view,
        reader,
        source,
        route,
        sourceDirectory: directory,
        operationIds: ids,
      }),
      CONDUCTOR_OPERATIONS_CROSS_SCOPE_SOURCE_TOKEN: client,
      CONDUCTOR_OPERATIONS_CROSS_SCOPE_SOURCE_APPROVAL_ID: approvalId,
      CONDUCTOR_SENTINEL_URL: sentinel.url,
      CONDUCTOR_SENTINEL_PROJECT: reader.project,
      CONDUCTOR_SENTINEL_ACTOR: reader.actor,
      CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
      CONDUCTOR_SENTINEL_MODE: "enforce",
    });
    const read = (
      access: "list" | "export",
      grantId: string,
      input: unknown,
      approvalId = "",
      ids = operationIds,
    ) => {
      const child = execute(process.execPath, [cli, `${access}-cross-scope`], {
        env: { ...process.env, ...readEnv(access, grantId, approvalId, ids) },
        timeout: 15_000,
      });
      child.child.stdin?.end(JSON.stringify(input));
      return child.then(({ stdout }) => JSON.parse(stdout));
    };
    const page = await read("list", list.id, { ...base, limit: 1 });
    expect(page).toMatchObject({
      total: 2,
      items: [{ operationId: allowed[0], ownerBound: true }],
      nextCursor: { grantId: list.id, operationId: allowed[0] },
    });
    const listingMcp = await workflowMcp(
      {
        ...readEnv("list", list.id),
        CONDUCTOR_MCP_GROUPS: "operations",
      },
      "orchestration",
    );
    expect(
      await listingMcp.callTool({
        name: "list_cross_scope_workflow_admissions",
        arguments: { ...base, limit: 1 },
      }),
    ).toMatchObject({ isError: false, structuredContent: page });
    const next = await read("list", list.id, {
      ...base,
      after: page.nextCursor,
      limit: 1,
    });
    expect(next).toMatchObject({
      total: 2,
      items: [{ operationId: allowed[1], ownerBound: true }],
      nextCursor: null,
    });
    const denied = {
      stdout: "",
      stderr: expect.stringContaining("policy_denied"),
    };
    await expect(
      read("list", list.id, {
        ...base,
        after: { grantId: list.id, operationId: hidden.reference.operationId },
      }),
    ).rejects.toMatchObject(denied);
    await expect(
      read("list", list.id, base, "", [
        ...operationIds,
        hidden.reference.operationId,
      ]),
    ).rejects.toMatchObject(denied);
    await expect(read("export", list.id, base)).rejects.toMatchObject(denied);

    const pending = await read("export", exported.id, base).catch(
      (error) => error,
    );
    expect(pending).toMatchObject({
      stdout: "",
      stderr: expect.stringContaining("policy_approval_required"),
    });
    const { approvalId } = JSON.parse(pending.stderr);
    expect(
      (await post(`approvals/${approvalId}/review`, { resolution: "approved" }))
        .status,
    ).toBe(200);
    const exportMcp = await workflowMcp(
      {
        ...readEnv("export", exported.id),
        CONDUCTOR_MCP_GROUPS: "operations",
      },
      "orchestration",
    );
    const exportResult = await exportMcp.callTool({
      name: "export_cross_scope_workflow_admissions",
      arguments: base,
    });
    const { snapshotSha256, ...document } = await read(
      "export",
      exported.id,
      base,
      approvalId,
    );
    expect(document).toEqual({
      schema: "conductor.workflow-admission-export/v1",
      grantId: exported.id,
      ...base,
      total: 2,
      items: [...page.items, ...next.items],
    });
    expect(snapshotSha256).toBe(canonicalDigest(document));
    expect(exportResult).toMatchObject({
      isError: false,
      structuredContent: { ...document, snapshotSha256 },
    });
    expect(JSON.stringify(document)).not.toContain("private");
    journal.requestCancellation(
      { scope: source.scope, kind: "workflow", key: "private-first" },
      { owner: "runner", route },
    );
    await expect(
      read("export", exported.id, base, approvalId),
    ).rejects.toMatchObject(denied);
    expect(
      (await post(`workflow-disclosure-grants/${exported.id}/revoke`, {}))
        .status,
    ).toBe(200);
    await expect(
      read("export", exported.id, base, approvalId),
    ).rejects.toMatchObject(denied);
  },
  process.platform === "win32" ? 120_000 : 45_000,
);

test.skipIf(!binary || !irCli || !sentinelPython)(
  "rechecks an exact operation-event read before starting its scheduled workflow",
  async () => {
    if (!sentinelPython || !irCli)
      throw new Error("Configure Sentinel and the IR CLI.");
    const root = await scratch();
    const sentinel = await startSentinel(root);
    functionExit.push(sentinel.close);
    const runner = await start(join(root, "runner"));
    const scope = "workspace:operation-event-policy";
    const route = "local";
    const policy = new SentinelPolicy({
      url: sentinel.url,
      token: sentinel.client,
      actor: "fixture-actor",
      project: "fixture-project",
    });
    const configure = async (effect: "ALLOW" | "DENY", generation: number) => {
      const update = spawn(
        sentinelPython,
        [
          "-c",
          `
import sys
from sentinel import Sentinel
sentinel = Sentinel(sys.argv[1])
policy = {
    "schema_version": 1, "id": "fixture-operation-event-access", "operation": "operations.events",
    "scope": {"type": "project", "id": "fixture-project"},
    "rules": [{"id": "operation-events", "effect": sys.argv[2], "reason": "Set the fixture event source access.",
               "when": {"field": "context.operation_kind", "op": "exists"}}],
}
draft = sentinel.save_draft(policy, expected_generation=int(sys.argv[3]))
sentinel.publish(policy["id"], expected_generation=draft["draft_generation"])
`,
          join(root, "sentinel.sqlite3"),
          effect,
          String(generation),
        ],
        { stdio: "inherit" },
      );
      expect(await once(update, "exit")).toEqual([0, null]);
    };
    await configure("DENY", 0);
    const directory = join(root, "operations");
    const definitions = openLocalWorkflowDefinitions({
      directory: join(root, "definitions"),
      scope,
      irCliPath: irCli,
    });
    close.push(() => definitions.close());
    const workflow = await fixture("verify");
    const inputs = await fixture("inputs");
    const { reference } = await definitions.publish({
      definitionId: "approved",
      source: JSON.stringify(workflow),
    });
    const host = openLocalWorkflowControl({
      directory,
      scope,
      route: { id: route, socket: runner.socket },
      definitions,
      policy,
    });
    close.unshift(host.close);
    const parent = await host.control.submit({
      key: "event-parent",
      reference,
      inputs,
    });
    const operations = new OperationManagement({
      directory,
      scope,
      sources: [workflowOperations(host.control)],
      accessPolicy: policy,
    });
    close.unshift(() => operations.close());
    const source = (
      await operations.readList({ kind: "workflow" })
    ).operations.find(({ key }) => key === "event-parent");
    if (!source) throw new Error("Runner did not record the source operation.");
    const authorize = vi.spyOn(policy, "authorize");
    close.unshift(() => authorize.mockRestore());
    let revoke = true;
    let now = 1_000;
    const openScheduler = () =>
      new AutomationService({
        directory,
        scope,
        pollMs: 1,
        now: () => now,
        sources: { "conductor-operation": operationEventSource(operations) },
        targets: {
          workflow: scheduledWorkflow({ control: host.control, scope, route }),
        },
        policy: {
          async authorize(request) {
            const decision = await policy.authorize(request);
            if (revoke && request.operation === "automation.dispatch") {
              revoke = false;
              await configure("DENY", 2);
            }
            return decision;
          },
        },
      });
    let scheduler = openScheduler();
    close.unshift(() => scheduler.close());
    const schedule = (key: string) =>
      scheduler.createAuthorized({
        key,
        target: {
          kind: "workflow",
          reference: reference.definitionId,
          input: { definition: reference, inputs },
        },
        event: {
          source: { kind: "conductor-operation", reference: source.id },
          where: [{ op: "equals", path: ["phase"], value: "accepted" }],
        },
      });
    const initial = await schedule("on-operation-event");
    expect(await scheduler.tick()).toBe(0);
    expect(scheduler.inspect(initial.id)).toMatchObject({
      sourceDetail: "policy_denied",
      occurrences: [],
    });

    await configure("ALLOW", 1);
    now++;
    await scheduler.tick();
    const snapshots = scheduler.inspect(initial.id)?.occurrences ?? [];
    const revoked = snapshots.find(
      ({ event }) =>
        event?.data &&
        typeof event.data === "object" &&
        "phase" in event.data &&
        event.data.phase === "accepted",
    );
    expect(revoked).toMatchObject({
      state: "skipped",
      detail: "event_source_revoked",
    });
    const eventSequence = Number(revoked?.event?.id);
    expect(authorize.mock.calls.map(([request]) => request)).toContainEqual(
      expect.objectContaining({
        operation: "operations.events",
        target: source.id,
        parameters: {
          query: { id: source.id, after: eventSequence - 1, limit: 1 },
        },
      }),
    );
    expect(await runner.request({ op: "list" })).toMatchObject({
      jobs: [{ id: parent.job.id }],
    });

    await configure("ALLOW", 3);
    scheduler.close();
    scheduler = openScheduler();
    const restored = await schedule("on-authorized-operation-event");
    now++;
    await scheduler.tick();
    const admitted = scheduler
      .inspect(restored.id)
      ?.occurrences.find((row) => row.state === "admitted");
    if (!admitted)
      throw new Error("The authorized source event did not start a workflow.");
    const child = await host.control.lookup(`automation:${admitted.id}`);
    if (!child?.job)
      throw new Error("Runner did not accept the authorized workflow.");
    const childId = child.job.id;
    await vi.waitFor(async () => {
      expect(await runner.request({ op: "result", id: childId })).toMatchObject(
        {
          state: "completed",
          result: { result: { passed: true } },
        },
      );
    });
    expect(scheduler.inspect(initial.id)?.occurrences).toContainEqual(
      expect.objectContaining({ id: revoked?.id, state: "skipped" }),
    );
    expect(await runner.request({ op: "list" })).toMatchObject({
      jobs: [{ id: parent.job.id }, { id: childId }],
    });
  },
  35_000,
);

test.skipIf(!binary || !irCli || !sentinelPython)(
  "retains a supervised Runner control through terminal observations and automation feedback",
  async () => {
    if (!irCli || !sentinelPython)
      throw new Error("Configure Runner, Workflow IR, and Sentinel.");
    const root = await scratch();
    const sentinel = await startSentinel(root);
    functionExit.push(sentinel.close);
    execFileSync(sentinelPython, [
      "-c",
      `
import sys
from sentinel import Sentinel
sentinel = Sentinel(sys.argv[1])
for operation in ("supervision.wake", "supervision.workflow_intervention", "workflow.intervention_cancel"):
    policy = {
        "schema_version": 1, "id": "fixture-" + operation.replace(".", "-"),
        "operation": operation, "scope": {"type": "project", "id": "fixture-project"},
        "rules": [{"id": "exact-control", "effect": "ALLOW", "reason": "Approve the isolated workflow control.",
                   "when": {"field": "resource_id", "op": "exists"}}],
    }
    draft = sentinel.save_draft(policy, expected_generation=0)
    sentinel.publish(policy["id"], expected_generation=draft["draft_generation"])
`,
      join(root, "sentinel.sqlite3"),
    ]);
    const policy = new SentinelPolicy({
      url: sentinel.url,
      actor: "fixture-actor",
      project: "fixture-project",
      token: sentinel.client,
    });
    const scope = "workspace:workflow-control-lineage";
    const directory = join(root, "journal");
    const definitionDirectory = join(root, "definitions");
    const definitions = openLocalWorkflowDefinitions({
      directory: definitionDirectory,
      scope,
      irCliPath: irCli,
    });
    close.push(() => definitions.close());
    const publish = async (name: string) =>
      (
        await definitions.publish({
          definitionId: name,
          source: JSON.stringify({
            ir_version: "0.1",
            name,
            inputs: {},
            body: { kind: "sequence", steps: [] },
            outputs: {},
          }),
        })
      ).reference;
    const parent = await publish("parent");
    const child = await publish("child");
    const workflow = await prepareSubworkflows(
      {
        schema: "aixand.workflow-composition/v3",
        root: parent,
        definitions: [
          {
            reference: parent,
            calls: [
              {
                id: "hold-for-human",
                child,
                humanWait: {
                  prompt: "Allow the child?",
                  responder: "local-operator",
                  timeoutMs: 120_000,
                },
                arguments: [],
                results: [],
              },
            ],
          },
          { reference: child, calls: [] },
        ],
      },
      definitions,
      localAuthoring(irCli),
    );
    const runner = await start(join(root, "runner"), {
      RUNNER_WORKFLOW_DEFINITIONS_HOME: definitionDirectory,
      RUNNER_WORKFLOW_DEFINITIONS_SCOPE: scope,
    });
    let controls = 0;
    const route = {
      id: "runner-control-lineage",
      async request(request: Parameters<typeof runner.request>[0]) {
        const result = await runner.request(request);
        if (request.op === "job_control" && ++controls === 1)
          throw new RunnerTransportError(
            "Drop the accepted control reply.",
            "connection_lost",
          );
        return result;
      },
    };
    const receipts = new Map<string, ConversationOperation>();
    const conversations: ConstructorParameters<
      typeof SupervisionService
    >[0]["conversations"] = {
      inspect: async (id) => ({ conversation_id: id }),
      inspectOperation: async (id) => {
        const receipt = receipts.get(id);
        if (!receipt)
          throw new SupervisionError("not_found", "No accepted turn.");
        return receipt;
      },
      result: async () => {
        throw new SupervisionError(
          "not_found",
          "The evaluation is still open.",
        );
      },
      start: async () => {
        throw new Error("Use the attached evaluator.");
      },
      control: async () => {
        throw new Error("Only the workflow is controlled.");
      },
      send: async ({ operationId, conversationId }) => {
        const receipt: ConversationOperation = {
          operationId,
          conversationId,
          ownerOperationId: operationId,
          ownerAttemptId: null,
          turnId: `turn-${receipts.size + 1}`,
          status: "accepted",
          kind: "send",
          launch: null,
          executionId: null,
          parentConversationId: null,
          resourceSnapshotRef: null,
          memberOperationIds: null,
          error: null,
        };
        receipts.set(operationId, receipt);
        return receipt;
      },
    };
    let now = 1_000;
    const open = () => {
      const journal = new OperationJournal(directory);
      const control = new WorkflowControl({
        scope,
        journal,
        route,
        definitions,
        policy,
      });
      const supervision = new SupervisionService({
        directory,
        scope,
        conversations,
        policy,
        workflowIntervention: supervisionWorkflowIntervention(control),
        observationOwners: { workflows: control },
      });
      const operations = new OperationManagement({
        directory,
        scope,
        sources: [workflowOperations(control)],
      });
      const scheduler = new AutomationService({
        directory,
        scope,
        now: () => now,
        pollMs: 1,
        targets: {
          supervision: scheduledSupervision(supervision, "fixture:monitor"),
        },
        sources: {
          "workflow-settlement": workflowSettlementSource(control, route.id),
          "conductor-operation": operationEventSource(operations),
        },
      });
      return {
        control,
        supervision,
        operations,
        scheduler,
        close() {
          scheduler.close();
          operations.close();
          supervision.close();
          journal.close();
        },
      };
    };
    let services = open();
    close.unshift(() => services.close());
    const { reference } = await services.control.submit({
      key: "independent-job",
      workflow,
    });
    if (!reference.jobId) throw new Error("Expected the native Runner job.");
    const jobId = reference.jobId;
    await vi.waitFor(async () =>
      expect(
        await runner.request({ op: "human_waits", id: jobId }),
      ).toMatchObject({
        waits: [{ wait: { state: "pending" } }],
      }),
    );
    const view = services.operations.list({ kind: "workflow" }).operations[0];
    if (!view) throw new Error("Expected the workflow operation.");
    const watch = { kind: "workflow_job" as const, key: reference.key, jobId };
    const mandate = {
      title: "Review exact job",
      instruction: "Control the watched workflow.",
      supervisor: { conversationId: "supervisor" },
      workflowActions: ["cancel" as const],
      watches: [watch],
      evaluateOnCreate: false,
    };
    const { monitor } = await services.supervision.create({
      key: "cancel-on-wake",
      mandate,
    });
    const target = {
      kind: "supervision",
      reference: monitor.id,
      input: { expectedRevision: monitor.revision },
    };
    const schedule = services.scheduler.create({
      key: "wake-to-cancel",
      target,
      timing: { at: now },
    });
    await services.scheduler.tick();
    await services.supervision.tick();
    const { evaluation } = services.supervision.inspect(monitor.id);
    if (!evaluation?.conversationId || !evaluation.turnId)
      throw new Error("Expected the active review.");
    const actor = {
      monitorId: monitor.id,
      evaluationId: evaluation.id,
      conversationId: evaluation.conversationId,
      turnId: evaluation.turnId,
    };
    const request = {
      kind: "workflow_intervention" as const,
      key: "cancel",
      workflowKey: reference.key,
      jobId,
      action: "cancel" as const,
    };
    await expect(
      services.supervision.interveneWorkflow(actor, request),
    ).rejects.toMatchObject({ code: "connection_lost" });
    expect(controls).toBe(1);
    services.close();
    services = open();
    const terminal = await vi.waitFor(async () => {
      const result = await services.control.result(reference.key);
      expect(result).toMatchObject({
        state: "cancelled",
        control_sequence: expect.any(Number),
      });
      return result;
    });
    expect(
      await services.control.workflowObservationOrigin(reference.key, terminal),
    ).toMatchObject({ scheduleId: schedule.id, lineage: [schedule.id] });
    expect(controls).toBe(1);
    expect(
      (await services.supervision.interveneWorkflow(actor, request)).receipt,
    ).toMatchObject({
      status: "completed",
      result: {
        applied: true,
        cancel_requested: true,
        status_sequence: terminal.control_sequence,
      },
    });

    const lateSchedule = randomUUID();
    const late = await services.control.intervene(
      reference.key,
      { operationId: "late-cancel", jobId, action: "cancel" },
      () => true,
      {
        scope,
        scheduleId: lateSchedule,
        occurrenceId: randomUUID(),
        revision: 1,
        lineage: [lateSchedule],
      },
    );
    expect(late).toMatchObject({ applied: false, state: "cancelled" });
    expect(await services.control.result(reference.key)).toMatchObject({
      control_sequence: terminal.control_sequence,
    });
    expect(await services.operations.inspect(view.id)).toMatchObject({
      phase: "cancelled",
      eventLineage: [schedule.id],
    });
    const { monitor: observer } = await services.supervision.create({
      key: "observe-cancelled-workflow",
      mandate: { ...mandate, supervisor: { conversationId: "observer" } },
    });
    await services.supervision.tick();
    expect(
      services.supervision.inspect(observer.id).monitor.evaluationOrigin
        ?.lineage,
    ).toEqual([schedule.id]);

    const feedback = {
      source: {
        kind: "workflow-settlement",
        reference: reference.key,
        input: { jobId },
      },
    };
    services.scheduler.revise({
      id: schedule.id,
      expectedRevision: schedule.revision,
      timing: null,
      event: feedback,
    });
    const independent = services.scheduler.create({
      key: "independent-settlement",
      target,
      event: feedback,
    });
    const projected = services.scheduler.create({
      key: "projected-settlement",
      target,
      event: {
        source: { kind: "conductor-operation", reference: view.id },
        where: [{ op: "equals", path: ["phase"], value: "cancelled" }],
      },
    });
    now++;
    await services.scheduler.tick();
    expect(
      services.scheduler
        .inspect(schedule.id)
        ?.occurrences.find((item) => item.event),
    ).toMatchObject({
      state: "skipped",
      receipt: { reason: "event_feedback_loop" },
      event: { lineage: [schedule.id] },
    });
    expect(
      services.scheduler.inspect(independent.id)?.occurrences[0],
    ).toMatchObject({ state: "admitted" });
    expect(
      services.scheduler
        .inspect(projected.id)
        ?.occurrences.find((item) => item.state === "admitted"),
    ).toMatchObject({ state: "admitted", event: { lineage: [schedule.id] } });
  },
  65_000,
);

test.skipIf(!binary || !irCli || !sentinelPython)(
  "carries a monitor wake through a published Runner launch and stops its settlement feedback",
  async () => {
    if (!irCli) throw new Error("Configure the IR CLI.");
    const root = await scratch();
    const sentinel = await startSentinel(root);
    functionExit.push(sentinel.close);
    const scope = "workspace:supervised-runner-lineage";
    const directory = join(root, "state");
    const definitionDirectory = join(root, "definitions");
    const definitions = openLocalWorkflowDefinitions({
      directory: definitionDirectory,
      scope,
      irCliPath: irCli,
    });
    close.push(() => definitions.close());
    const { reference } = await definitions.publish({
      definitionId: "supervised",
      source: JSON.stringify(await fixture("verify")),
    });
    const runner = await start(join(root, "runner"), {
      RUNNER_WORKFLOW_DEFINITIONS_HOME: definitionDirectory,
      RUNNER_WORKFLOW_DEFINITIONS_SCOPE: scope,
    });
    const route = { id: "supervised-runner", socket: runner.socket };
    const inputs = await fixture("inputs");
    const openHost = () =>
      openLocalWorkflowControl({
        directory,
        scope,
        route,
        definitions,
        policy: new SentinelPolicy({
          url: sentinel.url,
          token: sentinel.client,
          actor: "fixture-actor",
          project: "fixture-project",
        }),
      });
    let host = openHost();
    close.unshift(() => host.close());
    const receipts = new Map<string, ConversationOperation>();
    const conversations: ConstructorParameters<
      typeof SupervisionService
    >[0]["conversations"] = {
      inspect: async (id) => ({ conversation_id: id }),
      inspectOperation: async (id) => {
        const receipt = receipts.get(id);
        if (!receipt)
          throw new SupervisionError("not_found", "No accepted turn.");
        return receipt;
      },
      result: async () => {
        throw new SupervisionError(
          "not_found",
          "The evaluator is still running.",
        );
      },
      start: async () => {
        throw new Error("Use the attached supervisor.");
      },
      control: async () => {
        throw new Error("Use the existing turn.");
      },
      send: async (
        { operationId, conversationId },
        _admit,
        automationOrigin,
      ) => {
        const receipt: ConversationOperation = {
          operationId,
          conversationId,
          automationOrigin,
          ownerOperationId: operationId,
          ownerAttemptId: null,
          turnId: "fixture-turn",
          status: "accepted",
          kind: "send",
          launch: null,
          executionId: null,
          parentConversationId: null,
          resourceSnapshotRef: null,
          memberOperationIds: null,
          error: null,
        };
        receipts.set(operationId, receipt);
        return receipt;
      },
    };
    const openMonitor = () =>
      new SupervisionService({
        directory,
        scope,
        conversations,
        observationOwners: { workflows: host.control },
        workflowLaunch: localWorkflowLaunch(
          host.control,
          definitions,
          scope,
          route.id,
        ),
      });
    let supervision = openMonitor();
    close.unshift(() => supervision.close());
    let now = 100;
    const openScheduler = () =>
      new AutomationService({
        directory,
        scope,
        now: () => now,
        pollMs: 1,
        targets: {
          supervision: scheduledSupervision(supervision, "fixture:monitor"),
        },
        sources: {
          "workflow-settlement": workflowSettlementSource(
            host.control,
            route.id,
          ),
        },
      });
    let scheduler = openScheduler();
    close.unshift(() => scheduler.close());
    const { monitor } = await supervision.create({
      key: "launch-from-wake",
      mandate: {
        title: "Evaluate and launch",
        instruction: "Run the authorized workflow.",
        supervisor: { conversationId: "supervisor" },
        workflowGrants: [
          {
            reference,
            runnerRoute: route.id,
            title: "Verify",
            projectId: null,
          },
        ],
        evaluateOnCreate: false,
      },
    });
    const target = {
      kind: "supervision",
      reference: monitor.id,
      input: { expectedRevision: monitor.revision },
    };
    const schedule = scheduler.create({
      key: "wake-before-launch",
      target,
      timing: { at: now },
    });
    await scheduler.tick();
    await supervision.tick();
    const { evaluation } = supervision.inspect(monitor.id);
    if (!evaluation?.turnId || !evaluation.conversationId)
      throw new Error("Expected an admitted evaluation.");
    const request = {
      kind: "workflow_launch" as const,
      key: "launch",
      reference,
      inputs,
    };
    const actor = {
      monitorId: monitor.id,
      evaluationId: evaluation.id,
      turnId: evaluation.turnId,
      conversationId: evaluation.conversationId,
    };
    const launched = await supervision.launchWorkflow(actor, request);
    const { receipt } = launched;
    if (receipt?.kind !== "workflow_launch")
      throw new Error("Expected the Runner launch receipt.");
    const occurrenceId = scheduler.inspect(schedule.id)?.occurrences[0]?.id;
    const origin = {
      scheduleId: schedule.id,
      lineage: [schedule.id],
      occurrenceId,
    };
    expect(host.control.automationOrigin(receipt.key)).toMatchObject(origin);
    const { job } = (await host.control.lookup(receipt.key)) ?? {};
    expect(job?.submission.metadata["conductor.automation"]).toMatchObject(
      origin,
    );
    await vi.waitFor(async () =>
      expect(
        await runner.request({ op: "result", id: receipt.jobId }),
      ).toMatchObject({ state: "completed" }),
    );

    scheduler.close();
    supervision.close();
    host.close();
    host = openHost();
    supervision = openMonitor();
    scheduler = openScheduler();
    expect(await supervision.launchWorkflow(actor, request)).toEqual(launched);
    const event = {
      source: {
        kind: "workflow-settlement",
        reference: receipt.key,
        input: { jobId: receipt.jobId },
      },
    };
    scheduler.revise({
      id: schedule.id,
      expectedRevision: schedule.revision,
      timing: null,
      event,
    });
    const independent = scheduler.create({
      key: "observe-runner",
      target,
      event,
    });
    now++;
    await scheduler.tick();
    expect(scheduler.inspect(schedule.id)?.occurrences[1]).toMatchObject({
      state: "skipped",
      receipt: { reason: "event_feedback_loop" },
      event: { lineage: [schedule.id] },
    });
    expect(scheduler.inspect(independent.id)?.occurrences[0]).toMatchObject({
      state: "admitted",
    });
    expect(await runner.request({ op: "list" })).toMatchObject({
      jobs: [{ id: receipt.jobId }],
    });
  },
  55_000,
);

test.skipIf(!binary || !irCli || !sentinelPython)(
  "preserves ancestry through Runner settlement and operation events across restart",
  async () => {
    if (!irCli) throw new Error("Configure the IR CLI.");
    const root = await scratch();
    const sentinel = await startSentinel(root);
    functionExit.push(sentinel.close);
    await installScheduleReview(root);
    const runner = await start(join(root, "runner"));
    const scope = "workspace:automation-event-lineage";
    const route = { id: "local-lineage", socket: runner.socket };
    const policyOptions = {
      url: sentinel.url,
      token: sentinel.client,
      actor: "fixture-actor",
      project: "fixture-project",
    };
    const policy = new SentinelPolicy(policyOptions);
    const directory = join(root, "state");
    const definitions = openLocalWorkflowDefinitions({
      directory: join(root, "definitions"),
      scope,
      irCliPath: irCli,
    });
    close.push(() => definitions.close());
    const { reference } = await definitions.publish({
      definitionId: "approved",
      source: JSON.stringify(await fixture("verify")),
    });
    const inputs = await fixture("inputs");
    const target = {
      kind: "workflow",
      reference: reference.definitionId,
      input: { definition: reference, inputs },
    };
    const openHost = () =>
      openLocalWorkflowControl({
        directory,
        scope,
        route,
        definitions,
        policy,
      });
    let host = openHost();
    close.unshift(() => host.close());
    const openOperations = () =>
      new OperationManagement({
        directory,
        scope,
        sources: [workflowOperations(host.control)],
        accessPolicy: policy,
      });
    let operations = openOperations();
    close.unshift(() => operations.close());
    let now = 1_000;
    const openScheduler = (authority = policy) =>
      new AutomationService({
        directory,
        scope,
        now: () => now,
        pollMs: 1,
        policy: authority,
        targets: {
          workflow: scheduledWorkflow({
            control: host.control,
            scope,
            route: route.id,
          }),
        },
        sources: {
          "conductor-operation": operationEventSource(operations),
          "workflow-settlement": workflowSettlementSource(
            host.control,
            route.id,
          ),
        },
      });
    let scheduler = openScheduler();
    close.unshift(() => scheduler.close());
    const ancestor = await scheduler.createAuthorized({
      key: "ancestor",
      timing: { at: now },
      target,
    });
    await scheduler.tick();
    const settle = async (scheduleId: string) => {
      const admitted = scheduler
        .inspect(scheduleId)
        ?.occurrences.find(({ state }) => state === "admitted");
      if (!admitted) throw new Error("Expected an admitted occurrence.");
      const key = `automation:${admitted.id}`;
      const accepted = await host.control.lookup(key);
      if (!accepted?.job) throw new Error("Expected a native Runner job.");
      const jobId = accepted.job.id;
      await vi.waitFor(async () => {
        expect(await runner.request({ op: "result", id: jobId })).toMatchObject(
          {
            state: "completed",
          },
        );
      });
      return { key, jobId, occurrenceId: admitted.id };
    };
    const parent = await settle(ancestor.id);
    expect(host.control.automationOrigin(parent.key)).toMatchObject({
      scheduleId: ancestor.id,
      occurrenceId: parent.occurrenceId,
      lineage: [ancestor.id],
    });
    await expect(
      host.control.submit({
        key: "manually-asserted-origin",
        reference,
        inputs,
        metadata: {
          "conductor.automation": host.control.automationOrigin(parent.key),
        },
      }),
    ).rejects.toMatchObject({ code: "request" });

    const descendant = await scheduler.createAuthorized({
      key: "descendant",
      target,
      event: {
        source: {
          kind: "workflow-settlement",
          reference: parent.key,
          input: { jobId: parent.jobId },
        },
        where: [{ op: "equals", path: ["state"], value: "completed" }],
      },
    });
    now++;
    await scheduler.tick();
    const child = await settle(descendant.id);
    const view = (
      await operations.readList({ kind: "workflow" })
    ).operations.find(({ key }) => key === child.key);
    if (!view) throw new Error("Expected the child's projected operation.");
    expect(await operations.inspect(view.id)).toMatchObject({
      phase: "completed",
      automationOrigin: { lineage: [ancestor.id, descendant.id] },
    });

    scheduler.close();
    operations.close();
    host.close();
    host = openHost();
    operations = openOperations();
    scheduler = openScheduler();
    const feedbackEvent = {
      source: { kind: "conductor-operation", reference: view.id },
      where: [{ op: "equals" as const, path: ["phase"], value: "completed" }],
    };
    const revision = {
      id: ancestor.id,
      expectedRevision: ancestor.revision,
      timing: null,
      event: feedbackEvent,
    };
    const review = await scheduler
      .reviseAuthorized(revision)
      .catch((error) => error);
    expect(review).toMatchObject({ code: "policy_approval_required" });
    const headers = { authorization: `Bearer ${sentinel.operator}` };
    const approvalUrl = `${sentinel.url}/v1/approvals/${review.decision.approval_id}`;
    const approvalResponse = await fetch(approvalUrl, { headers });
    expect(approvalResponse.status).toBe(200);
    const approval = await approvalResponse.json();
    expect(approval.request.parameters).toMatchObject({
      target_changed: false,
      workflow_digest: reference.digest,
      previous_workflow_digest: reference.digest,
      trigger_may_expand: true,
      event_may_expand: true,
      event_source_kind: "conductor-operation",
      event_filter_count: 1,
      previous_timed: true,
      timed: false,
    });
    expect(
      (
        await fetch(`${approvalUrl}/review`, {
          method: "POST",
          headers: { ...headers, "content-type": "application/json" },
          body: JSON.stringify({ resolution: "approved" }),
        })
      ).status,
    ).toBe(200);
    const reviewed = openScheduler(
      new SentinelPolicy({
        ...policyOptions,
        approval: {
          operationKey: approval.request.parameters.operation_key,
          approvalId: approval.approval_id,
        },
      }),
    );
    try {
      await reviewed.reviseAuthorized(revision);
    } finally {
      reviewed.close();
    }
    const independent = await scheduler.createAuthorized({
      key: "independent",
      target,
      event: feedbackEvent,
    });
    now++;
    await scheduler.tick();
    const rejected = scheduler
      .inspect(ancestor.id)
      ?.occurrences.filter(({ event }) => event !== undefined);
    expect(rejected?.length).toBeGreaterThan(0);
    for (const item of rejected ?? []) {
      expect(item).toMatchObject({
        state: "skipped",
        receipt: { reason: "event_feedback_loop" },
        event: { lineage: [ancestor.id, descendant.id] },
      });
      expect(
        scheduler.inspectOccurrence(item.id)?.policyDecisionId,
      ).toBeUndefined();
    }
    const unrelated = await settle(independent.id);
    expect(host.control.automationOrigin(unrelated.key)?.lineage).toEqual([
      ancestor.id,
      descendant.id,
      independent.id,
    ]);
    // A formerly permitted revision can lose its grant after scheduling.
    const blocked = await scheduler.createAuthorized({
      key: "revoked-before-dispatch",
      target,
      timing: { at: now + 1 },
    });
    if (!sentinelPython) throw new Error("Configure Sentinel.");
    execFileSync(sentinelPython, [
      "-c",
      `import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
policy = {"schema_version": 1, "id": "revoke-scheduled-digest", "operation": "automation.dispatch",
          "scope": {"type": "project", "id": "fixture-project"},
          "rules": [{"id": "revoke-revision", "effect": "DENY",
                     "reason": "This published workflow revision has been withdrawn.",
                     "when": {"field": "context.workflow_digest", "op": "eq", "value": sys.argv[2]}}]}
draft = s.save_draft(policy)
s.publish(policy["id"], expected_generation=draft["draft_generation"])`,
      join(root, "sentinel.sqlite3"),
      reference.digest,
    ]);
    now++;
    await scheduler.tick();
    expect(scheduler.inspect(blocked.id)?.occurrences).toMatchObject([
      { state: "failed", detail: "deny_rule_matched" },
    ]);
    const list = await runner.request({ op: "list" });
    expect(list).toEqual({
      jobs: [
        expect.objectContaining({ id: parent.jobId }),
        expect.objectContaining({ id: child.jobId }),
        expect.objectContaining({ id: unrelated.jobId }),
      ],
    });
  },
  45_000,
);

test
  .skipIf(!binary || !irCli || !sentinelPython)
  .each(["automation.dispatch", "workflow.submit"] as const)(
  "rechecks a Runner settlement grant after %s approval",
  async (operation) => {
    if (!sentinelPython || !irCli)
      throw new Error("Configure Sentinel and the IR CLI.");
    const root = await scratch();
    const sentinel = await startSentinel(root);
    functionExit.push(sentinel.close);
    const runner = await start(join(root, "runner"), {
      ...effectSettings(sentinel),
      RUNNER_SENTINEL_WORKFLOW_ACCESS: "1",
    });
    const directory = join(root, "state");
    const scope = "suite";
    const route = "local";
    const definitions = openLocalWorkflowDefinitions({
      directory: join(root, "definitions"),
      scope,
      irCliPath: irCli,
    });
    close.push(() => definitions.close());
    const { reference } = await definitions.publish({
      definitionId: "approved",
      source: JSON.stringify(await fixture("verify")),
    });
    const policy = new SentinelPolicy({
      url: sentinel.url,
      token: sentinel.client,
      actor: "fixture-actor",
      project: "fixture-project",
    });
    const host = openLocalWorkflowControl({
      directory,
      scope,
      route: { id: route, socket: runner.socket },
      definitions,
      policy,
    });
    close.unshift(host.close);
    const key = "settlement-parent";
    const inputs = await fixture("inputs");
    const parent = await host.control.submit({ key, reference, inputs });
    await vi.waitFor(async () => {
      expect(await host.control.lookup(key)).toMatchObject({
        job: { state: "completed" },
      });
    });
    const digest = createHash("sha256")
      .update(JSON.stringify(parent.job.submission.key))
      .digest("hex");
    const configure = (effect: "ALLOW" | "DENY", generation: number) => {
      execFileSync(sentinelPython, [
        "-c",
        `
import sys
from sentinel import Sentinel
sentinel = Sentinel(sys.argv[1])
policy = {
    "schema_version": 1, "id": "fixture-settlement-lookup", "operation": "runner.workflow.lookup",
    "scope": {"type": "project", "id": "fixture-project"},
    "rules": [{"id": "source-lookup", "effect": sys.argv[2], "reason": "Set the source lookup grant.",
               "when": {"field": "context.query.submission_key_digest", "op": "eq", "value": sys.argv[4]}}],
}
draft = sentinel.save_draft(policy, expected_generation=int(sys.argv[3]))
sentinel.publish(policy["id"], expected_generation=draft["draft_generation"])
`,
        join(root, "sentinel.sqlite3"),
        effect,
        String(generation),
        `sha256:${digest}`,
      ]);
    };
    configure("DENY", 0);
    let revoke = true;
    const authorize = policy.authorize.bind(policy);
    vi.spyOn(policy, "authorize").mockImplementation(
      async (request, options) => {
        const decision = await authorize(request, options);
        if (revoke && request.operation === operation) {
          expect(decision).toEqual(expect.any(String));
          revoke = false;
          configure("DENY", 2);
        }
        return decision;
      },
    );
    let now = 1_000;
    const scheduler = new AutomationService({
      directory,
      scope,
      pollMs: 1,
      now: () => now,
      sources: {
        "workflow-settlement": workflowSettlementSource(host.control, route),
      },
      targets: {
        workflow: scheduledWorkflow({ control: host.control, scope, route }),
      },
      policy,
    });
    close.unshift(() => scheduler.close());
    const schedule = (name: string) =>
      scheduler.createAuthorized({
        key: name,
        target: {
          kind: "workflow",
          reference: reference.definitionId,
          input: { definition: reference, inputs },
        },
        event: {
          source: {
            kind: "workflow-settlement",
            reference: key,
            input: { jobId: parent.job.id },
          },
        },
      });
    const initial = await schedule("initial-settlement");
    expect(await scheduler.tick()).toBe(0);
    expect(scheduler.inspect(initial.id)).toMatchObject({
      sourceDetail: "policy_denied",
      occurrences: [],
    });

    configure("ALLOW", 1);
    now++;
    await scheduler.tick();
    expect(revoke).toBe(false);
    expect(scheduler.inspect(initial.id)?.occurrences).toMatchObject([
      {
        state: "skipped",
        detail: "event_source_revoked",
        event: { data: { jobId: parent.job.id, state: "completed" } },
      },
    ]);
    expect(await runner.request({ op: "list" })).toMatchObject({
      jobs: [{ id: parent.job.id }],
    });

    configure("ALLOW", 3);
    const restored = await schedule("restored-settlement");
    now++;
    await scheduler.tick();
    const [child] = scheduler.inspect(restored.id)?.occurrences ?? [];
    expect(child).toMatchObject({ state: "admitted" });
    await vi.waitFor(async () => {
      expect(
        await host.control.lookup(`automation:${child?.id}`),
      ).toMatchObject({
        job: { state: "completed" },
      });
    });
    expect(scheduler.inspect(initial.id)?.occurrences).toMatchObject([
      { state: "skipped", detail: "event_source_revoked" },
    ]);
    expect(await runner.request({ op: "list" })).toMatchObject({
      jobs: [{ id: parent.job.id }, expect.any(Object)],
    });
  },
  35_000,
);

test.skipIf(!binary || !irCli || !sentinelPython)(
  "shares project automation capacity across native Runner and supervision after an interrupted settlement",
  async () => {
    if (!irCli || !sentinelPython)
      throw new Error("Configure IR and Sentinel.");
    const root = await scratch();
    const sentinel = await startSentinel(root);
    functionExit.push(sentinel.close);
    const configure = (...args: string[]) =>
      execFileSync(sentinelPython, [
        "-m",
        "sentinel.cli",
        "--db",
        join(root, "sentinel.sqlite3"),
        ...args,
      ]);
    configure(
      "budget",
      "automation-capacity",
      "set",
      "fixture-project",
      "--maximum",
      "1",
      "--reason",
      "Share one slot across the project routes.",
    );
    execFileSync(sentinelPython, [
      "-c",
      `
import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
for operation in ("automation.create", "automation.dispatch", "supervision.wake"):
    policy = {"schema_version": 1, "id": "capacity-" + operation.replace(".", "-"), "operation": operation,
              "scope": {"type": "project", "id": "fixture-project"},
              "rules": [{"id": "allow", "effect": "ALLOW", "reason": "Allow the exact fixture route.",
                         "when": {"field": "resource_id", "op": "exists"}}]}
    draft = s.save_draft(policy)
    s.publish(policy["id"], expected_generation=draft["draft_generation"])
`,
      join(root, "sentinel.sqlite3"),
    ]);
    const inspectCapacity = async () => {
      const response = await fetch(`${sentinel.url}/v1/automation-capacity`, {
        headers: { authorization: `Bearer ${sentinel.operator}` },
      });
      expect(response.status).toBe(200);
      return response.json();
    };
    const credentials = {
      url: sentinel.url,
      token: sentinel.client,
      actor: "fixture-actor",
      project: "fixture-project",
    };
    const policy = new SentinelPolicy(credentials);
    const reserve = policy.reserveAutomationCapacity.bind(policy);
    vi.spyOn(policy, "reserveAutomationCapacity").mockImplementationOnce(
      async (decision) => {
        expect(await reserve(decision)).toBe("reserved");
        throw new SentinelPolicyError(
          "policy_unavailable",
          "The capacity reply was lost.",
        );
      },
    );
    const settle = policy.settleAutomationCapacity.bind(policy);
    const settlement = vi
      .spyOn(policy, "settleAutomationCapacity")
      .mockRejectedValue(
        new SentinelPolicyError(
          "policy_unavailable",
          "Sentinel is unavailable for settlement.",
        ),
      );
    const directory = join(root, "workflows");
    const scope = "workspace:capacity-runner";
    const socket = join(root, "effects.sock");
    let finish = false;
    await effectOwner(socket, ({ op, args }) => ({
      ok: true,
      data:
        op === "start" || op === "inspect"
          ? finish
            ? { state: "completed", result: { report: "Finished" } }
            : { state: "running" }
          : {
              valid: true,
              acknowledged: true,
              ...workflowStopReceipt(op, args),
            },
    }));
    const runner = await start(join(root, "runner"), {}, [
      "--suite-socket",
      socket,
    ]);
    const definitions = openLocalWorkflowDefinitions({
      directory: join(root, "definitions"),
      scope,
      irCliPath: irCli,
    });
    close.push(() => definitions.close());
    const { reference } = await definitions.publish({
      definitionId: "approved",
      source: JSON.stringify(await fixture("verify")),
    });
    const route = { id: "capacity:runner", socket: runner.socket };
    const host = openLocalWorkflowControl({
      directory,
      definitions,
      scope,
      route,
    });
    close.unshift(host.close);
    let now = 1_000;
    const open = (admission = policy) =>
      new AutomationService({
        directory,
        scope,
        now: () => now,
        pollMs: 1,
        policy: admission,
        targets: {
          workflow: scheduledWorkflow({
            control: host.control,
            scope,
            route: route.id,
          }),
        },
      });
    let automation = open();
    close.unshift(() => automation.close());
    const workflow = await automation.createAuthorized({
      key: "capacity-workflow",
      timing: { at: now },
      target: {
        kind: "workflow",
        reference: reference.definitionId,
        input: { definition: reference, inputs: await fixture("inputs") },
      },
    });
    const otherDirectory = join(root, "supervision");
    const otherScope = "workspace:capacity-monitor";
    const monitorPolicy = new SentinelPolicy(credentials);
    const unused = async () => {
      throw new Error("The test only wakes the retained monitor.");
    };
    const supervision = new SupervisionService({
      directory: otherDirectory,
      scope: otherScope,
      policy: monitorPolicy,
      conversations: {
        inspect: async (id) => ({ conversation_id: id }),
        inspectOperation: unused,
        result: unused,
        start: unused,
        control: unused,
        send: unused,
      },
    });
    close.unshift(() => supervision.close());
    const { monitor } = await supervision.create({
      key: "capacity-monitor",
      mandate: {
        title: "Watch capacity",
        instruction: "Wait for capacity.",
        supervisor: { conversationId: "supervisor" },
        watches: [],
        evaluateOnCreate: false,
      },
    });
    const monitors = new AutomationService({
      directory: otherDirectory,
      scope: otherScope,
      now: () => now,
      pollMs: 1,
      policy: monitorPolicy,
      targets: {
        supervision: scheduledSupervision(supervision, "capacity:supervisor"),
      },
    });
    close.unshift(() => monitors.close());
    const wake = await monitors.createAuthorized({
      key: "capacity-wake",
      timing: { at: now },
      target: {
        kind: "supervision",
        reference: monitor.id,
        input: { expectedRevision: monitor.revision },
      },
    });

    await automation.tick();
    const pending = automation.inspect(workflow.id)?.occurrences[0];
    expect(pending).toMatchObject({
      state: "pending",
      detail: "policy_unavailable",
    });
    expect(await runner.request({ op: "list" })).toMatchObject({ jobs: [] });
    expect(await inspectCapacity()).toMatchObject({
      active: [{ operation_key: `automation:${pending?.id}` }],
    });
    await monitors.tick();
    const waiting = monitors.inspect(wake.id)?.occurrences[0];
    expect(waiting).toMatchObject({
      state: "pending",
      detail: "automation_capacity_waiting",
    });
    automation.close();
    automation = open(new SentinelPolicy({ ...credentials, mode: "observe" }));
    now += 1_100;
    await automation.tick();
    expect(automation.inspect(workflow.id)?.occurrences).toMatchObject([
      { id: pending?.id, state: "pending", detail: "policy_unavailable" },
    ]);
    expect(await runner.request({ op: "list" })).toMatchObject({ jobs: [] });
    automation.close();
    automation = open();
    now += 1_100;
    await automation.tick();
    expect(automation.inspect(workflow.id)?.occurrences).toMatchObject([
      { id: pending?.id, state: "admitted", ownerState: "active" },
    ]);
    await monitors.tick();
    expect(monitors.inspect(wake.id)?.occurrences).toMatchObject([
      { id: waiting?.id, state: "pending" },
    ]);

    finish = true;
    await vi.waitFor(
      async () => {
        now += 10;
        await automation.tick();
        expect(automation.inspect(workflow.id)?.occurrences).toMatchObject([
          { id: pending?.id, state: "admitted", ownerState: "settled" },
        ]);
      },
      { timeout: 8_000 },
    );
    expect(await inspectCapacity()).toMatchObject({
      active: [{ operation_key: `automation:${pending?.id}` }],
    });
    automation.close();
    automation = open();
    settlement
      .mockReset()
      .mockImplementation(settle)
      .mockImplementationOnce(async (decision) => {
        await settle(decision);
        throw new SentinelPolicyError(
          "policy_unavailable",
          "The settlement response was lost.",
        );
      });
    now += 5_000;
    await automation.tick();
    expect(settlement).toHaveBeenCalledTimes(2);
    await monitors.tick();
    expect(monitors.inspect(wake.id)?.occurrences).toMatchObject([
      { id: waiting?.id, state: "admitted", ownerState: "settled" },
    ]);
    expect(await inspectCapacity()).toMatchObject({ maximum: 1, active: [] });
    expect(await runner.request({ op: "list" })).toMatchObject({
      jobs: [expect.any(Object)],
    });
  },
  process.platform === "win32" ? 100_000 : 50_000,
);

test.skipIf(!binary || !irCli || !sentinelPython)(
  "expires scheduled workflow admissions across restart without cancelling Runner receipts",
  async () => {
    if (!irCli) throw new Error("Configure the IR CLI.");
    const root = await scratch();
    const initial = Date.now();
    const marker = join(root, "advance-expiry");
    const sentinel = await startSentinel(root, undefined, {
      jobQueue: { limit: 1, timeout: 60 },
      clock: {
        before: new Date(initial).toISOString(),
        after: new Date(initial + 6_000).toISOString(),
        marker,
      },
    });
    functionExit.push(sentinel.close);
    const scope = "workspace:pending-budget-queue";
    const route = "queue-runner";
    const socket = join(root, "effects.sock");
    let finish = false;
    await effectOwner(socket, ({ op, args }) => {
      if (op === "start" || op === "inspect")
        return {
          ok: true,
          data: finish
            ? { state: "completed", result: { report: "Finished" } }
            : { state: "running" },
        };
      return {
        ok: true,
        data: {
          valid: true,
          acknowledged: true,
          ...workflowStopReceipt(op, args),
        },
      };
    });
    const runner = await start(join(root, "runner"), {}, [
      "--suite-socket",
      socket,
    ]);
    const policy = new SentinelPolicy({
      url: sentinel.url,
      token: sentinel.client,
      actor: "fixture-actor",
      project: "fixture-project",
    });
    const directory = join(root, "state");
    const definitions = openLocalWorkflowDefinitions({
      directory: join(root, "definitions"),
      scope,
      irCliPath: irCli,
    });
    close.push(() => definitions.close());
    const { reference } = await definitions.publish({
      definitionId: "approved",
      source: JSON.stringify(await fixture("verify")),
    });
    const openHost = () =>
      openLocalWorkflowControl({
        directory,
        scope,
        route: { id: route, socket: runner.socket },
        definitions,
        jobBudget: { policy, heartbeatSeconds: 30 },
      });
    let host = openHost();
    close.unshift(() => host.close());
    const held = await host.control.submit({
      key: "hold-expiry-capacity",
      workflow: {
        format: "aixand.chat-workflow",
        version: 1,
        name: "Leave one job active",
        profile: "work",
        project_id: "00000000-0000-4000-8000-000000000020",
        origin_chat_id: "00000000-0000-4000-8000-000000000010",
        steps: [{ id: "wait", title: "Wait", instruction: "Wait." }],
        delivery_step: "wait",
      },
    });
    let now = initial;
    let loseOwnerReply = false;
    const open = () => {
      const owner = scheduledWorkflow({ control: host.control, scope, route });
      return new AutomationService({
        directory,
        scope,
        policy,
        now: () => now,
        pollMs: 20,
        targets: {
          workflow: {
            ...owner,
            async admit(invocation, authority) {
              const receipt = await owner.admit(invocation, authority);
              if (loseOwnerReply)
                throw new Error(
                  "The fixture lost the accepted Runner receipt.",
                );
              return receipt;
            },
          },
        },
      });
    };
    let scheduler = open();
    close.unshift(() => scheduler.close());
    const target = {
      kind: "workflow",
      reference: reference.definitionId,
      input: { definition: reference, inputs: await fixture("inputs") },
    };
    const schedule = (key: string, seconds: number) =>
      scheduler.createAuthorized({
        key,
        timing: { at: now },
        target,
        admissionTimeoutSeconds: seconds,
      });
    const queue = async () => {
      const response = await fetch(`${sentinel.url}/v1/job-queue`, {
        headers: { authorization: `Bearer ${sentinel.operator}` },
      });
      expect(response.status).toBe(200);
      return response.json();
    };
    const known = await schedule("expire-queued", 3);
    await scheduler.tick();
    const queued = scheduler.inspect(known.id)?.occurrences[0];
    expect(queued).toMatchObject({
      state: "pending",
      detail: "budget_queue_waiting",
      admissionDeadline: initial + 3_000,
    });
    expect(await queue()).toMatchObject({ pending: 1 });

    scheduler.close();
    host.close();
    now = initial + 3_000;
    host = openHost();
    scheduler = open();
    await scheduler.tick();
    expect(scheduler.inspect(known.id)?.occurrences).toMatchObject([
      {
        id: queued?.id,
        state: "skipped",
        detail: "admission_expired",
        receipt: { deadline: now },
      },
    ]);
    expect(await host.control.lookup(`automation:${queued?.id}`)).toMatchObject(
      { cancellationRequested: true, job: null },
    );
    expect(await queue()).toMatchObject({ pending: 0 });

    const reserve = policy.reserveJob.bind(policy);
    let lostTicket: string | undefined;
    const discardReply = vi
      .spyOn(policy, "reserveJob")
      .mockImplementation(async (...args) => {
        try {
          return await reserve(...args);
        } catch (error) {
          if (
            error instanceof SentinelPolicyError &&
            error.decision?.job_queue
          ) {
            lostTicket = error.decision.job_queue.id;
            throw new SentinelPolicyError(
              "policy_unavailable",
              "The fixture lost the pending budget response.",
            );
          }
          throw error;
        }
      });
    const lost = await schedule("expire-lost-ticket", 3);
    try {
      await scheduler.tick();
    } finally {
      discardReply.mockRestore();
    }
    expect(await queue()).toMatchObject({ pending: 1 });
    if (!lostTicket) throw new Error("Expected a Sentinel queue ticket.");
    const pending = scheduler.inspect(lost.id)?.occurrences[0];
    expect(pending).toMatchObject({
      state: "uncertain",
      detail: "policy_unavailable",
    });
    now = initial + 6_000;
    await writeFile(marker, "advance");
    await scheduler.tick();
    expect(scheduler.inspect(lost.id)?.occurrences).toMatchObject([
      { id: pending?.id, state: "skipped", detail: "admission_expired" },
    ]);
    expect(await policy.inspectJobQueue(lostTicket)).toMatchObject({
      state: "expired",
    });
    expect(await runner.request({ op: "list" })).toMatchObject({
      jobs: [{ id: held.job.id }],
    });

    finish = true;
    const heldDecision = held.reference.runDecisionId;
    if (!heldDecision)
      throw new Error("The held workflow did not retain its budget.");
    await vi.waitFor(
      async () => {
        await host.control.reconcileJobBudgets();
        expect(
          await runner.request({ op: "result", id: held.job.id }),
        ).toMatchObject({ state: "completed" });
        expect(await policy.inspectRun(heldDecision)).toMatchObject({
          status: "succeeded",
        });
      },
      { timeout: 10_000 },
    );
    const accepted = await schedule("retain-accepted", 10);
    loseOwnerReply = true;
    await scheduler.tick();
    const uncertain = scheduler.inspect(accepted.id)?.occurrences[0];
    expect(uncertain).toMatchObject({ state: "uncertain" });
    const acceptedJob = (
      await host.control.lookup(`automation:${uncertain?.id}`)
    )?.job;
    if (!acceptedJob) throw new Error("Runner did not retain the acceptance.");
    now += 10_000;
    scheduler.close();
    scheduler = open();
    await scheduler.tick();
    expect(scheduler.inspect(accepted.id)?.occurrences).toMatchObject([
      {
        id: uncertain?.id,
        state: "admitted",
        receipt: { reference: { jobId: acceptedJob.id } },
      },
    ]);
    expect(await runner.request({ op: "list" })).toMatchObject({
      jobs: [{ id: held.job.id }, { id: acceptedJob.id }],
    });
  },
  75_000,
);

test.skipIf(!binary || !irCli || !sentinelPython).each([
  { review: "pending", queued: true },
  { review: "approved", queued: false },
] as const)(
  "expires a $review scheduled workflow budget review while Conductor is offline",
  async ({ review, queued }) => {
    if (!irCli) throw new Error("Configure the IR CLI.");
    const root = await scratch();
    const initial = Date.now();
    const deadline = initial + 5_000;
    const marker = join(root, "advance-review-deadline");
    const sentinel = await startSentinel(root, undefined, {
      ...(queued && { jobQueue: { limit: 2, timeout: 60 } }),
      clock: {
        before: new Date(initial).toISOString(),
        after: new Date(deadline).toISOString(),
        marker,
      },
    });
    functionExit.push(sentinel.close);
    const runner = await start(join(root, "runner"));
    const route = "fixture-controlled-root";
    const scope = "workspace:scheduled-review-deadline";
    const directory = join(root, "state");
    const definitions = openLocalWorkflowDefinitions({
      directory: join(root, "definitions"),
      scope,
      irCliPath: irCli,
    });
    close.push(() => definitions.close());
    const { reference } = await definitions.publish({
      definitionId: "approved",
      source: JSON.stringify(await fixture("verify")),
    });
    const policy = new SentinelPolicy({
      url: sentinel.url,
      token: sentinel.client,
      actor: "fixture-actor",
      project: "fixture-project",
    });
    const openHost = () =>
      openLocalWorkflowControl({
        directory,
        scope,
        route: { id: route, socket: runner.socket },
        definitions,
        jobBudget: { policy, heartbeatSeconds: 30 },
      });
    let now = initial;
    let host = openHost();
    const openScheduler = () =>
      new AutomationService({
        directory,
        scope,
        policy,
        now: () => now,
        pollMs: 20,
        targets: {
          workflow: scheduledWorkflow({ control: host.control, scope, route }),
        },
      });
    let scheduler = openScheduler();
    close.unshift(
      () => host.close(),
      () => scheduler.close(),
    );
    const schedule = await scheduler.createAuthorized({
      key,
      timing: { at: initial },
      target: {
        kind: "workflow",
        reference: reference.definitionId,
        input: { definition: reference, inputs: await fixture("inputs") },
      },
      admissionTimeoutSeconds: 5,
    });
    const reserve = policy.reserveJob.bind(policy);
    let approval: string | undefined;
    let ticket: string | undefined;
    const capture = vi
      .spyOn(policy, "reserveJob")
      .mockImplementation(async (...args) => {
        try {
          return await reserve(...args);
        } catch (error) {
          if (error instanceof SentinelPolicyError) {
            approval = error.decision?.approval_id;
            ticket = error.decision?.job_queue?.id;
          }
          throw error;
        }
      });
    try {
      await scheduler.tick();
    } finally {
      capture.mockRestore();
    }
    const occurrence = scheduler.inspect(schedule.id)?.occurrences[0];
    expect(occurrence).toMatchObject({ admissionDeadline: deadline });
    if (!approval || !occurrence)
      throw new Error("Expected a scheduled budget review.");
    if (queued) expect(ticket).toEqual(expect.any(String));
    const path = `${sentinel.url}/v1/approvals/${approval}`;
    const operator = { authorization: `Bearer ${sentinel.operator}` };
    const getApproval = async () =>
      (await fetch(path, { headers: operator })).json();
    const approve = () =>
      fetch(`${path}/review`, {
        method: "POST",
        headers: { ...operator, "content-type": "application/json" },
        body: JSON.stringify({ resolution: "approved" }),
      });
    const awaiting = await getApproval();
    expect(awaiting.status).toBe("pending");
    expect(Date.parse(awaiting.expires_at)).toBe(deadline);
    if (review === "approved") expect((await approve()).status).toBe(200);
    scheduler.close();
    host.close();
    now = deadline;
    await writeFile(marker, "advance");
    expect(await getApproval()).toMatchObject({ status: "expired" });
    expect((await approve()).status).toBe(409);
    if (ticket)
      expect(await policy.inspectJobQueue(ticket)).toMatchObject({
        state: "expired",
      });
    expect(await runner.request({ op: "list" })).toMatchObject({ jobs: [] });

    host = openHost();
    scheduler = openScheduler();
    await scheduler.tick();
    expect(scheduler.inspect(schedule.id)?.occurrences).toMatchObject([
      { id: occurrence.id, state: "skipped", detail: "admission_expired" },
    ]);
    expect(
      await host.control.lookup(`automation:${occurrence.id}`),
    ).toMatchObject({
      cancellationRequested: true,
      job: null,
    });
  },
  35_000,
);

test
  .skipIf(!binary || !irCli || !sentinelPython)
  .each(["workflow.submit", "automation.dispatch"] as const)(
  "reconciles scheduled %s approval before its deadline and expires it offline",
  async (operation) => {
    if (!irCli || !sentinelPython)
      throw new Error("Configure IR and Sentinel.");
    const root = await scratch();
    const initial = Date.now();
    const marker = join(root, "advance-policy-review-deadline");
    const sentinel = await startSentinel(root, undefined, {
      clock: {
        before: new Date(initial).toISOString(),
        after: new Date(initial + 6_000).toISOString(),
        marker,
      },
    });
    functionExit.push(sentinel.close);
    execFileSync(sentinelPython, [
      "-c",
      `import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
policy = {"schema_version": 1, "id": "scheduled-approval", "operation": sys.argv[2],
    "scope": {"type": "project", "id": "fixture-project"},
    "rules": [{"id": "review", "effect": "REQUIRE_APPROVAL", "reason": "Review scheduled work",
               "independent_reviewer": True, "when": {"field": "resource_id", "op": "exists"}}]}
draft = s.save_draft(policy)
s.publish(policy["id"], expected_generation=draft["draft_generation"])`,
      join(root, "sentinel.sqlite3"),
      operation,
    ]);
    const runner = await start(join(root, "runner"));
    const scope = "workspace:scheduled-policy-review";
    const route = "reviewed-schedule-runner";
    const directory = join(root, "state");
    const definitions = openLocalWorkflowDefinitions({
      directory: join(root, "definitions"),
      scope,
      irCliPath: irCli,
    });
    close.push(() => definitions.close());
    const { reference } = await definitions.publish({
      definitionId: "approved",
      source: JSON.stringify(await fixture("verify")),
    });
    const policy = new SentinelPolicy({
      url: sentinel.url,
      token: sentinel.client,
      actor: "fixture-actor",
      project: "fixture-project",
    });
    const authorize = policy.authorize.bind(policy);
    const reviews = new Map<string, string>();
    let dropGrantFor: string | undefined;
    vi.spyOn(policy, "authorize").mockImplementation(async (...args) => {
      const request = args[0];
      try {
        const decision = await authorize(...args);
        if (
          decision &&
          request.operation === operation &&
          request.operationKey === dropGrantFor
        ) {
          dropGrantFor = undefined;
          throw new SentinelPolicyError(
            "policy_unavailable",
            "The fixture lost the approval redemption reply.",
          );
        }
        return decision;
      } catch (error) {
        if (
          request.operation === operation &&
          error instanceof SentinelPolicyError &&
          error.decision?.approval_id
        )
          reviews.set(request.operationKey, error.decision.approval_id);
        throw error;
      }
    });
    const openHost = () =>
      openLocalWorkflowControl({
        directory,
        scope,
        route: { id: route, socket: runner.socket },
        definitions,
        policy,
      });
    let now = initial;
    let host = openHost();
    const openScheduler = () =>
      new AutomationService({
        directory,
        scope,
        policy,
        now: () => now,
        pollMs: 20,
        targets: {
          workflow: scheduledWorkflow({ control: host.control, scope, route }),
        },
      });
    let scheduler = openScheduler();
    close.unshift(
      () => host.close(),
      () => scheduler.close(),
    );
    const reopen = () => {
      scheduler.close();
      host.close();
      host = openHost();
      scheduler = openScheduler();
    };
    const inputs = await fixture("inputs");
    const schedule = async (key: string) => {
      const deadline = now + 5_000;
      const configured = await scheduler.createAuthorized({
        key,
        timing: { at: now },
        target: {
          kind: "workflow",
          reference: reference.definitionId,
          input: { definition: reference, inputs },
        },
        admissionTimeoutSeconds: 5,
      });
      await scheduler.tick();
      const occurrence = scheduler.inspect(configured.id)?.occurrences[0];
      const occurrenceKey = `automation:${occurrence?.id}`;
      const approval = reviews.get(occurrenceKey);
      if (!occurrence || !approval)
        throw new Error("Expected a scheduled operation policy review.");
      const path = `${sentinel.url}/v1/approvals/${approval}`;
      const operator = { authorization: `Bearer ${sentinel.operator}` };
      const inspect = async () =>
        (await fetch(path, { headers: operator })).json();
      const approve = () =>
        fetch(`${path}/review`, {
          method: "POST",
          headers: { ...operator, "content-type": "application/json" },
          body: JSON.stringify({ resolution: "approved" }),
        });
      const pending = await inspect();
      expect(pending.status).toBe("pending");
      expect(Date.parse(pending.expires_at)).toBe(deadline);
      return { id: configured.id, occurrenceKey, inspect, approve };
    };

    const early = await schedule("before-review-cutoff");
    expect((await early.approve()).status).toBe(200);
    dropGrantFor = early.occurrenceKey;
    now += 20;
    await scheduler.tick();
    expect(dropGrantFor).toBeUndefined();
    expect((await early.inspect()).status).toBe("redeemed");
    expect(await runner.request({ op: "list" })).toMatchObject({ jobs: [] });
    reopen();
    now += 20;
    await scheduler.tick();
    expect(scheduler.inspect(early.id)?.occurrences).toMatchObject([
      {
        state: "admitted",
        receipt: { reference: { jobId: expect.any(String) } },
      },
    ]);

    const late = await schedule("after-review-cutoff");
    scheduler.close();
    host.close();
    now = initial + 6_000;
    await writeFile(marker, "advance");
    expect((await late.inspect()).status).toBe("expired");
    expect((await late.approve()).status).toBe(409);
    host = openHost();
    scheduler = openScheduler();
    await scheduler.tick();
    expect(scheduler.inspect(late.id)?.occurrences).toMatchObject([
      { state: "skipped", detail: "admission_expired" },
    ]);
    expect(await runner.request({ op: "list" })).toMatchObject({
      jobs: [expect.any(Object)],
    });
  },
  40_000,
);

test.skipIf(!binary || !irCli || !sentinelPython).each([
  { phase: "dispatch review", operation: "automation.dispatch" },
  { phase: "submission review", operation: "workflow.submit" },
  { phase: "submission authority change", operation: "workflow.submit" },
  { phase: "delayed dispatch evaluation", operation: "automation.dispatch" },
  { phase: "accepted handoff", operation: "automation.dispatch" },
] as const)(
  "retires a cancelled schedule during $phase",
  async ({ phase, operation }) => {
    if (!irCli || !sentinelPython)
      throw new Error("Configure IR and Sentinel.");
    const root = await scratch();
    const sentinel = await startSentinel(root);
    functionExit.push(sentinel.close);
    execFileSync(sentinelPython, [
      "-c",
      `import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
for operation, effect in ((sys.argv[2], "REQUIRE_APPROVAL"), ("automation.cancel", "ALLOW")):
    policy = {"schema_version": 1, "id": "test-" + operation, "operation": operation,
              "scope": {"type": "project", "id": "fixture-project"},
              "rules": [{"id": "admit", "effect": effect, "reason": "Test schedule cancellation",
                         "when": {"field": "resource_id", "op": "exists"}}]}
    draft = s.save_draft(policy)
    s.publish(policy["id"], expected_generation=draft["draft_generation"])`,
      join(root, "sentinel.sqlite3"),
      operation,
    ]);
    const runner = await start(join(root, "runner"));
    const scope = "workspace:cancelled-schedule-review";
    const route = "reviewed-cancellation-runner";
    const directory = join(root, "state");
    const definitions = openLocalWorkflowDefinitions({
      directory: join(root, "definitions"),
      scope,
      irCliPath: irCli,
    });
    close.push(() => definitions.close());
    const { reference } = await definitions.publish({
      definitionId: "approved",
      source: JSON.stringify(await fixture("verify")),
    });
    const policy = new SentinelPolicy({
      url: sentinel.url,
      token: sentinel.client,
      actor: "fixture-actor",
      project: "fixture-project",
    });
    const authorize = policy.authorize.bind(policy);
    const reached = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    let approvalId: string | undefined;
    let lateDecision: string | undefined;
    vi.spyOn(policy, "authorize").mockImplementation(async (...args) => {
      if (
        phase === "delayed dispatch evaluation" &&
        args[0].operation === operation
      ) {
        reached.resolve();
        await release.promise;
      }
      try {
        return await authorize(...args);
      } catch (error) {
        if (
          args[0].operation === operation &&
          error instanceof SentinelPolicyError
        ) {
          approvalId = error.decision?.approval_id;
          lateDecision = error.decision?.reason;
        }
        throw error;
      }
    });
    const originalClose = policy.closeAdmissionReviews.bind(policy);
    const retirement = vi.spyOn(policy, "closeAdmissionReviews");
    const openHost = (submissionPolicy = policy) =>
      openLocalWorkflowControl({
        directory,
        scope,
        route: { id: route, socket: runner.socket },
        definitions,
        policy: submissionPolicy,
      });
    let now = Date.now();
    let host = openHost();
    let dropOwnerReceipt = false;
    const openScheduler = () => {
      const owner = scheduledWorkflow({ control: host.control, scope, route });
      return new AutomationService({
        directory,
        scope,
        policy,
        now: () => now,
        pollMs: 20,
        targets: {
          workflow: {
            ...owner,
            async admit(...args) {
              const receipt = await owner.admit(...args);
              if (dropOwnerReceipt) {
                dropOwnerReceipt = false;
                throw new Error(
                  "The fixture lost the accepted workflow receipt.",
                );
              }
              return receipt;
            },
          },
        },
      });
    };
    let scheduler = openScheduler();
    close.unshift(
      () => scheduler.close(),
      () => host.close(),
    );
    const schedule = await scheduler.createAuthorized({
      key,
      timing: { at: now },
      target: {
        kind: "workflow",
        reference: reference.definitionId,
        input: { definition: reference, inputs: await fixture("inputs") },
      },
    });
    if (phase === "delayed dispatch evaluation") {
      const pending = scheduler.tick();
      try {
        await reached.promise;
        await scheduler.cancelAuthorized(schedule.id, schedule.revision);
      } finally {
        release.resolve();
        await pending;
      }
      expect(lateDecision).toBe("admission_review_closed");
      expect(approvalId).toBeUndefined();
      expect(await runner.request({ op: "list" })).toMatchObject({ jobs: [] });
      return;
    }
    await scheduler.tick();
    if (!approvalId) throw new Error("The fixture did not open a review.");
    const review = () =>
      fetch(`${sentinel.url}/v1/approvals/${approvalId}/review`, {
        method: "POST",
        headers: {
          authorization: `Bearer ${sentinel.operator}`,
          "content-type": "application/json",
        },
        body: JSON.stringify({ resolution: "approved" }),
      });
    if (phase === "accepted handoff") {
      expect((await review()).status).toBe(200);
      dropOwnerReceipt = true;
      now += 20;
      await scheduler.tick();
    } else {
      let loseClosure = true;
      retirement.mockImplementation(async (target) => {
        if (target.operation === operation && loseClosure) {
          loseClosure = false;
          if (phase === "submission review") await originalClose(target);
          throw new SentinelPolicyError(
            "policy_unavailable",
            "The fixture lost the review closure.",
          );
        }
        await originalClose(target);
      });
    }
    now += 20;
    await scheduler.cancelAuthorized(schedule.id, schedule.revision);
    scheduler.close();
    host.close();
    if (phase === "submission authority change") {
      const actor = "replacement-submitter";
      const token = execFileSync(
        sentinelPython,
        [
          "-c",
          `import sys
from sentinel import Sentinel
print(Sentinel(sys.argv[1]).issue_credential("fixture-project", sys.argv[2], "client")["token"])`,
          join(root, "sentinel.sqlite3"),
          actor,
        ],
        { encoding: "utf8" },
      ).trim();
      const replacement = new SentinelPolicy({
        url: sentinel.url,
        token,
        actor,
        project: "fixture-project",
      });
      const unexpectedClosure = vi.spyOn(replacement, "closeAdmissionReviews");
      host = openHost(replacement);
      scheduler = openScheduler();
      now += 50;
      await scheduler.tick();
      expect(unexpectedClosure).not.toHaveBeenCalled();
      expect(await policy.inspectApprovalStatus(approvalId)).toBe("pending");
      scheduler.close();
      host.close();
    }
    host = openHost();
    scheduler = openScheduler();
    now += 50;
    await scheduler.tick();
    if (phase === "accepted handoff") {
      expect(scheduler.inspect(schedule.id)?.occurrences).toMatchObject([
        {
          state: "admitted",
          receipt: { reference: { jobId: expect.any(String) } },
        },
      ]);
      expect(retirement).not.toHaveBeenCalled();
      expect(await policy.inspectApprovalStatus(approvalId)).toBe("redeemed");
      return;
    }
    expect(scheduler.inspect(schedule.id)?.occurrences).toMatchObject([
      { state: "skipped" },
    ]);
    expect(retirement).toHaveBeenCalledWith(
      expect.objectContaining({ operation }),
    );
    expect(await policy.inspectApprovalStatus(approvalId)).toBe("closed");
    expect((await review()).status).toBe(409);
    expect(await runner.request({ op: "list" })).toMatchObject({ jobs: [] });
  },
  35_000,
);

test.skipIf(!binary || !irCli || !sentinelPython).each([
  { boundary: "window", operation: "automation.dispatch" },
  { boundary: "window", operation: "workflow.submit" },
  { boundary: "window", operation: "job.run" },
  { boundary: "source", operation: "automation.dispatch" },
  { boundary: "source", operation: "workflow.submit" },
] as const)(
  "retires the $operation review after a $boundary denial across restart",
  async ({ boundary, operation }) => {
    if (!irCli || !sentinelPython)
      throw new Error("Configure IR and Sentinel.");
    const root = await scratch();
    const budgetReview = operation === "job.run";
    const sentinel = await startSentinel(
      root,
      undefined,
      budgetReview
        ? { jobLimit: 1, jobQueue: { limit: 1, timeout: 120 } }
        : undefined,
    );
    functionExit.push(sentinel.close);
    const runner = await start(join(root, "runner"), {
      ...effectSettings(sentinel),
      ...(boundary === "source" && { RUNNER_SENTINEL_WORKFLOW_ACCESS: "1" }),
    });
    const initial = Date.parse("2026-06-22T09:59:50Z");
    let now = initial;
    const directory = join(root, "state");
    const scope = "workspace:retired-schedule-review";
    const route = "local";
    const definitions = openLocalWorkflowDefinitions({
      directory: join(root, "definitions"),
      scope,
      irCliPath: irCli,
    });
    close.push(() => definitions.close());
    const { reference } = await definitions.publish({
      definitionId: "approved",
      source: JSON.stringify(await fixture("verify")),
    });
    const policy = new SentinelPolicy({
      url: sentinel.url,
      token: sentinel.client,
      actor: "fixture-actor",
      project: "fixture-project",
    });
    const openHost = (withBudget = budgetReview) =>
      openLocalWorkflowControl({
        directory,
        scope,
        route: { id: route, socket: runner.socket },
        definitions,
        policy,
        ...(withBudget && { jobBudget: { policy, heartbeatSeconds: 30 } }),
      });
    let host = openHost(false);
    close.unshift(() => host.close());
    const inputs = await fixture("inputs");
    const parentKey = "review-source";
    const parent = await host.control.submit({
      key: parentKey,
      reference,
      inputs,
    });
    await vi.waitFor(async () => {
      expect(await host.control.lookup(parentKey)).toMatchObject({
        job: { state: "completed" },
      });
    });
    if (budgetReview) {
      host.close();
      host = openHost();
    }
    const setPolicy = (
      governed: string,
      effect: "ALLOW" | "DENY" | "REQUIRE_APPROVAL",
      generation: number,
      field = "resource_id",
      match?: string,
    ) =>
      execFileSync(sentinelPython, [
        "-c",
        `import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
operation, effect, generation, field, match = sys.argv[2:]
condition = {"field": field, "op": "eq", "value": match} if match else {"field": field, "op": "exists"}
policy = {"schema_version": 1, "id": "retirement-" + operation, "operation": operation,
          "scope": {"type": "project", "id": "fixture-project"},
          "rules": [{"id": "gate", "effect": effect, "reason": "Exercise the exact retirement boundary",
                     "when": condition}]}
draft = s.save_draft(policy, expected_generation=int(generation))
s.publish(policy["id"], expected_generation=draft["draft_generation"])`,
        join(root, "sentinel.sqlite3"),
        governed,
        effect,
        String(generation),
        field,
        match ?? "",
      ]);
    const sourceDigest =
      "sha256:" +
      createHash("sha256")
        .update(JSON.stringify(parent.job.submission.key))
        .digest("hex");
    const sourceGrant = (effect: "ALLOW" | "DENY", generation: number) =>
      setPolicy(
        "runner.workflow.lookup",
        effect,
        generation,
        "context.query.submission_key_digest",
        sourceDigest,
      );
    if (boundary === "source") sourceGrant("ALLOW", 0);
    setPolicy(operation, "REQUIRE_APPROVAL", 0);
    const authorize = policy.authorize.bind(policy);
    let reviewed: Parameters<typeof authorize>[0] | undefined;
    let approvalId: string | undefined;
    let ticket: string | undefined;
    let budgetRequest: Parameters<SentinelPolicy["reserveJob"]> | undefined;
    const reserve = policy.reserveJob.bind(policy);
    const closeBudget = policy.closeWorkflowAdmission.bind(policy);
    if (budgetReview)
      vi.spyOn(policy, "reserveJob").mockImplementation(async (...args) => {
        try {
          return await reserve(...args);
        } catch (error) {
          if (error instanceof SentinelPolicyError) {
            budgetRequest = args;
            reviewed = { ...args[0], operation };
            approvalId = error.decision?.approval_id;
            ticket = error.decision?.job_queue?.id;
          }
          throw error;
        }
      });
    vi.spyOn(policy, "authorize").mockImplementation(
      async (request, options) => {
        try {
          return await authorize(request, options);
        } catch (error) {
          if (
            request.operation === operation &&
            error instanceof SentinelPolicyError
          ) {
            reviewed = request;
            approvalId = error.decision?.approval_id;
          }
          throw error;
        }
      },
    );
    const originalClose = policy.closeAdmissionReviews.bind(policy);
    let failClosure = true;
    const interruptClosure = () => {
      failClosure = false;
      throw new SentinelPolicyError(
        "policy_unavailable",
        "The fixture is temporarily offline.",
      );
    };
    if (budgetReview)
      vi.spyOn(policy, "closeWorkflowAdmission").mockImplementation(
        async (key) => {
          if (failClosure) interruptClosure();
          return closeBudget(key);
        },
      );
    const retirement = vi
      .spyOn(policy, "closeAdmissionReviews")
      .mockImplementation(async (target) => {
        if (target.operation === operation && failClosure) {
          interruptClosure();
        }
        await originalClose(target);
      });
    const openScheduler = () =>
      new AutomationService({
        directory,
        scope,
        policy,
        now: () => now,
        pollMs: 20,
        targets: {
          workflow: scheduledWorkflow({ control: host.control, scope, route }),
        },
        sources: {
          "workflow-settlement": workflowSettlementSource(host.control, route),
        },
      });
    let scheduler = openScheduler();
    close.unshift(() => scheduler.close());
    const schedule = await scheduler.createAuthorized({
      key,
      target: {
        kind: "workflow",
        reference: reference.definitionId,
        input: { definition: reference, inputs },
      },
      ...(boundary === "window"
        ? {
            timing: { at: now },
            activeWindow: { timeZone: "UTC", start: "09:55", end: "10:00" },
          }
        : {
            event: {
              source: {
                kind: "workflow-settlement",
                reference: parentKey,
                input: { jobId: parent.job.id },
              },
            },
          }),
    });
    await scheduler.tick();
    if (!approvalId || !reviewed)
      throw new Error("The scheduled occurrence did not open its review.");
    const approve = () =>
      fetch(`${sentinel.url}/v1/approvals/${approvalId}/review`, {
        method: "POST",
        headers: {
          authorization: `Bearer ${sentinel.operator}`,
          "content-type": "application/json",
        },
        body: JSON.stringify({ resolution: "approved" }),
      });
    const approveBeforeDenial = operation === "workflow.submit";
    if (approveBeforeDenial) expect((await approve()).status).toBe(200);
    const retainedStatus = approveBeforeDenial ? "approved" : "pending";
    const reason =
      boundary === "window" ? "schedule_window_closed" : "event_source_revoked";
    if (boundary === "source") sourceGrant("DENY", 1);
    now += 20_000;
    await scheduler.tick();
    expect(failClosure).toBe(false);
    expect(await policy.inspectApprovalStatus(approvalId)).toBe(retainedStatus);
    expect(scheduler.inspect(schedule.id)?.occurrences).toMatchObject([
      { detail: reason },
    ]);
    scheduler.close();
    host.close();
    if (boundary === "window" && operation === "automation.dispatch") {
      const previous = openPrivateDatabase(directory, "automation.sqlite3");
      try {
        // Reopen an occurrence skipped by the previous scheduler schema.
        previous.exec(
          "ALTER TABLE automation_admission_attempts DROP COLUMN retirement_reason",
        );
      } finally {
        previous.close();
      }
    }
    if (boundary === "source") sourceGrant("ALLOW", 2);
    now = initial + 24 * 60 * 60 * 1000;
    host = openHost();
    scheduler = openScheduler();
    await scheduler.tick();
    expect(scheduler.inspect(schedule.id)).toMatchObject({
      schedule: { revision: schedule.revision, enabled: true },
      occurrences: [{ state: "skipped", detail: reason, receipt: { reason } }],
    });
    expect(await policy.inspectApprovalStatus(approvalId)).toBe("closed");
    expect((await approve()).status).toBe(409);
    if (budgetReview) {
      if (!ticket || !budgetRequest)
        throw new Error(
          "The budget fixture did not queue the original admission.",
        );
      expect(await policy.inspectJobQueue(ticket)).toMatchObject({
        state: "withdrawn",
      });
      await expect(reserve(...budgetRequest)).rejects.toMatchObject({
        decision: { reason: "budget_admission_closed" },
      });
    } else {
      await expect(authorize(reviewed)).rejects.toMatchObject({
        decision: { reason: "admission_review_closed" },
      });
    }
    const closures = retirement.mock.calls.length;
    now += 20;
    await scheduler.tick();
    expect(retirement).toHaveBeenCalledTimes(closures);
    expect(await runner.request({ op: "list" })).toMatchObject({
      jobs: [{ id: parent.job.id }],
    });
  },
  50_000,
);

test
  .skipIf(!binary || !irCli || !sentinelPython)
  .each(["window", "settlement", "webhook"] as const)(
  "closes a %s review while native Runner capacity is full",
  async (boundary) => {
    if (!irCli || !sentinelPython)
      throw new Error("Configure IR and Sentinel.");
    const root = await scratch();
    const sentinel = await startSentinel(root);
    functionExit.push(sentinel.close);
    const socket = join(root, "effects.sock");
    const started = new Set<string>();
    await effectOwner(socket, ({ op, args }) => {
      const id = args.job_id;
      if (op === "start") started.add(id);
      if (op === "start" || op === "inspect")
        return { ok: true, data: { state: "running" } };
      return {
        ok: true,
        data: {
          valid: true,
          acknowledged: true,
          ...workflowStopReceipt(op, args),
        },
      };
    });
    const runner = await start(
      join(root, "runner"),
      boundary === "settlement"
        ? {
            ...effectSettings(sentinel),
            RUNNER_SENTINEL_WORKFLOW_ACCESS: "1",
          }
        : {},
      ["--suite-socket", socket, "--workers", "1"],
    );
    const directory = join(root, "state");
    const scope = "workspace:window-capacity-review";
    const route = "local";
    const initial = Date.parse("2026-06-22T09:59:50Z");
    let now = initial;
    const webhookKey = randomBytes(32);
    let credential = webhookKey;
    const inbox =
      boundary === "webhook"
        ? new WebhookInbox({
            directory,
            scope,
            now: () => now,
            channels: () => ({ "reviewed-hook": credential.toString("hex") }),
          })
        : undefined;
    if (inbox) close.push(() => inbox.close());
    const definitions = openLocalWorkflowDefinitions({
      directory: join(root, "definitions"),
      scope,
      irCliPath: irCli,
    });
    close.push(() => definitions.close());
    const source = JSON.stringify(await fixture("verify"));
    const { reference: reviewed } = await definitions.publish({
      definitionId: "reviewed-window",
      source,
    });
    const { reference: busy } = await definitions.publish({
      definitionId: "approved",
      source,
    });
    const policy = new SentinelPolicy({
      url: sentinel.url,
      token: sentinel.client,
      actor: "fixture-actor",
      project: "fixture-project",
    });
    const openHost = () =>
      openLocalWorkflowControl({
        directory,
        scope,
        route: { id: route, socket: runner.socket },
        definitions,
        policy,
      });
    let host = openHost();
    close.unshift(() => host.close());
    const inputs = await fixture("inputs");
    const parent =
      boundary === "settlement"
        ? await host.control.submit({
            key: "capacity-source-parent",
            reference: busy,
            inputs,
          })
        : undefined;
    if (parent)
      await vi.waitFor(async () => {
        expect(await host.control.lookup(parent.reference.key)).toMatchObject({
          job: { state: "completed" },
        });
      });
    const sourceGrant = (effect: "ALLOW" | "DENY", generation: number) => {
      if (!parent) return;
      const digest = createHash("sha256")
        .update(JSON.stringify(parent.job.submission.key))
        .digest("hex");
      execFileSync(sentinelPython, [
        "-c",
        `import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
policy = {"schema_version": 1, "id": "capacity-source-grant", "operation": "runner.workflow.lookup",
          "scope": {"type": "project", "id": "fixture-project"},
          "rules": [{"id": "source", "effect": sys.argv[2], "reason": "Set the retained source grant.",
                     "when": {"field": "context.query.submission_key_digest", "op": "eq", "value": sys.argv[4]}}]}
draft = s.save_draft(policy, expected_generation=int(sys.argv[3]))
s.publish(policy["id"], expected_generation=draft["draft_generation"])`,
        join(root, "sentinel.sqlite3"),
        effect,
        String(generation),
        `sha256:${digest}`,
      ]);
    };
    sourceGrant("ALLOW", 0);
    const blocker = await host.control.submit({
      key: "busy-runner-worker",
      workflow: {
        format: "aixand.chat-workflow",
        version: 1,
        name: "Runner capacity fixture",
        profile: "work",
        project_id: "00000000-0000-4000-8000-000000000020",
        origin_chat_id: "00000000-0000-4000-8000-000000000010",
        steps: [
          { id: "run", title: "Run", instruction: "Keep this attempt active." },
        ],
        delivery_step: "run",
      },
      inputs: {},
    });
    await vi.waitFor(() => expect(started.has(blocker.job.id)).toBe(true));
    execFileSync(sentinelPython, [
      "-c",
      `import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
policy = {"schema_version": 1, "id": "review-schedule-at-capacity", "operation": "automation.dispatch",
          "scope": {"type": "project", "id": "fixture-project"},
          "rules": [{"id": "review", "effect": "REQUIRE_APPROVAL", "reason": "Review this workflow launch.",
                     "when": {"field": "resource_id", "op": "eq", "value": "reviewed-window"}}]}
draft = s.save_draft(policy)
s.publish(policy["id"], expected_generation=draft["draft_generation"])`,
      join(root, "sentinel.sqlite3"),
    ]);
    let approvalId: string | undefined;
    const authorize = policy.authorize.bind(policy);
    vi.spyOn(policy, "authorize").mockImplementation(
      async (request, options) => {
        try {
          return await authorize(request, options);
        } catch (error) {
          if (
            request.operation === "automation.dispatch" &&
            request.target === reviewed.definitionId &&
            error instanceof SentinelPolicyError
          )
            approvalId = error.decision?.approval_id;
          throw error;
        }
      },
    );
    const closure = vi
      .spyOn(policy, "closeAdmissionReviews")
      .mockRejectedValueOnce(
        new SentinelPolicyError(
          "policy_unavailable",
          "The fixture lost the cleanup request.",
        ),
      );
    const openScheduler = () =>
      new AutomationService({
        directory,
        scope,
        policy,
        now: () => now,
        pollMs: 20,
        targetLimits: { workflow: 1 },
        targets: {
          workflow: scheduledWorkflow({ control: host.control, scope, route }),
        },
        sources: {
          "workflow-settlement": workflowSettlementSource(host.control, route),
          ...(inbox && { webhook: inbox.source() }),
        },
      });
    let scheduler = openScheduler();
    close.unshift(() => scheduler.close());
    const trigger = parent
      ? {
          event: {
            source: {
              kind: "workflow-settlement",
              reference: parent.reference.key,
              input: { jobId: parent.job.id },
            },
          },
        }
      : inbox
        ? {
            event: { source: { kind: "webhook", reference: "reviewed-hook" } },
          }
        : {
            timing: { at: now },
            activeWindow: { timeZone: "UTC", start: "09:55", end: "10:00" },
          };
    const schedule = async (definition: typeof reviewed, scheduleKey: string) =>
      scheduler.createAuthorized({
        key: scheduleKey,
        ...(definition === reviewed ? trigger : { timing: { at: now } }),
        target: {
          kind: "workflow",
          reference: definition.definitionId,
          input: { definition, inputs },
        },
      });
    const pending = await schedule(reviewed, "review-in-window");
    if (inbox) {
      const body = Buffer.from(
        JSON.stringify({
          version: 1,
          id: "capacity-reviewed-event",
          type: "start",
          payload: null,
        }),
      );
      const timestamp = String(Math.floor(now / 1000));
      const signature = createHmac("sha256", webhookKey)
        .update(`conductor.webhook.v1\nreviewed-hook\n${timestamp}\n`)
        .update(body)
        .digest("hex");
      inbox.accept("reviewed-hook", timestamp, `v1=${signature}`, body);
    }
    await scheduler.tick();
    if (!approvalId) throw new Error("Expected the review to remain pending.");
    const occupied = await schedule(busy, "runner-capacity-in-use");
    await scheduler.tick();
    const [accepted] = scheduler.inspect(occupied.id)?.occurrences ?? [];
    expect(accepted).toMatchObject({ state: "admitted", ownerState: "active" });
    const incumbent = await host.control.lookup(`automation:${accepted?.id}`);
    expect(incumbent?.job).toMatchObject({ state: "queued" });

    sourceGrant("DENY", 1);
    if (inbox) credential = randomBytes(32);
    now += 20_000;
    await scheduler.tick();
    expect(closure).toHaveBeenCalledOnce();
    expect(await policy.inspectApprovalStatus(approvalId)).toBe("pending");
    expect(scheduler.inspect(pending.id)?.occurrences).toMatchObject([
      {
        state: "skipped",
        detail:
          boundary === "window"
            ? "schedule_window_closed"
            : "event_source_revoked",
      },
    ]);
    scheduler.close();
    host.close();
    sourceGrant("ALLOW", 2);
    credential = webhookKey;
    now = initial + 24 * 60 * 60 * 1000;
    host = openHost();
    scheduler = openScheduler();
    await scheduler.tick();
    expect(await policy.inspectApprovalStatus(approvalId)).toBe("closed");
    const waiting = await schedule(busy, "still-awaits-native-capacity");
    await scheduler.tick();
    expect(scheduler.inspect(waiting.id)?.occurrences).toMatchObject([
      { state: "pending" },
    ]);
    expect(scheduler.inspect(occupied.id)?.occurrences).toMatchObject([
      { id: accepted?.id, state: "admitted", ownerState: "active" },
    ]);
    expect(await runner.request({ op: "list" })).toMatchObject({
      jobs: [
        ...(parent ? [{ id: parent.job.id }] : []),
        { id: blocker.job.id },
        { id: incumbent?.job?.id },
      ],
    });
  },
  45_000,
);

test.skipIf(!binary || !irCli || !sentinelPython)(
  "applies each missed timer policy across restart with native Runner",
  async () => {
    if (!irCli || !sentinelPython)
      throw new Error("Configure Sentinel and the IR CLI.");
    const root = await scratch();
    const sentinel = await startSentinel(root);
    functionExit.push(sentinel.close);
    execFileSync(sentinelPython, [
      "-c",
      `
import sys
from sentinel import Sentinel
sentinel = Sentinel(sys.argv[1])
policy = {
    "schema_version": 1, "id": "fixture-missed-admission", "operation": "automation.dispatch",
    "scope": {"type": "project", "id": "fixture-project"},
    "rules": [{"id": "block-one-replay", "effect": "DENY", "reason": "Deny one exact replay.",
               "when": {"field": "context.due_at", "op": "eq", "value": 121000}}],
}
draft = sentinel.save_draft(policy)
sentinel.publish(policy["id"], expected_generation=draft["draft_generation"])
`,
      join(root, "sentinel.sqlite3"),
    ]);
    const runner = await start(join(root, "runner"));
    const directory = join(root, "state");
    const scope = "suite:missed-timers";
    const route = "local";
    const definitions = openLocalWorkflowDefinitions({
      directory: join(root, "definitions"),
      scope,
      irCliPath: irCli,
    });
    close.push(() => definitions.close());
    const { reference } = await definitions.publish({
      definitionId: "approved",
      source: JSON.stringify(await fixture("verify")),
    });
    const host = openLocalWorkflowControl({
      directory,
      scope,
      route: { id: route, socket: runner.socket },
      definitions,
    });
    close.unshift(host.close);
    const policy = new SentinelPolicy({
      url: sentinel.url,
      token: sentinel.client,
      actor: "fixture-actor",
      project: "fixture-project",
    });
    const authorize = vi.spyOn(policy, "authorize");
    close.unshift(() => authorize.mockRestore());
    let now = 0;
    const open = () =>
      new AutomationService({
        directory,
        scope,
        now: () => now,
        pollMs: 1,
        targets: {
          workflow: scheduledWorkflow({ control: host.control, scope, route }),
        },
        policy,
      });
    let scheduler = open();
    close.unshift(() => scheduler.close());
    const target = {
      kind: "workflow",
      reference: reference.definitionId,
      input: { definition: reference, inputs: await fixture("inputs") },
    };
    const base = { at: 1_000, intervalSeconds: 30 };
    const combined = await scheduler.createAuthorized({
      key: "coalesced",
      timing: base,
      target,
    });
    const skipped = await scheduler.createAuthorized({
      key: "skip-backlog",
      timing: { ...base, missed: { mode: "skip", graceSeconds: 2 } },
      target,
    });
    const replay = await scheduler.createAuthorized({
      key: "replay-two",
      timing: { ...base, missed: { mode: "replay", limit: 2 } },
      target,
    });
    scheduler.close();
    now = 156_000;
    scheduler = open();
    expect(await scheduler.tick(1)).toBe(1);
    const retained = scheduler
      .inspect(replay.id)
      ?.occurrences.map(({ id }) => id);
    expect(retained).toHaveLength(3);
    scheduler.close();
    now++;
    scheduler = open();
    const skipRow = (count: number) => ({
      state: "skipped",
      detail: "missed_occurrences",
      receipt: { reason: "missed_occurrences", count },
    });
    await vi.waitFor(
      async () => {
        await scheduler.tick();
        now++;
        expect(scheduler.inspect(combined.id)?.occurrences).toMatchObject([
          {
            dueAt: 1_000,
            coalesced: 5,
            state: "admitted",
            ownerState: "settled",
          },
        ]);
        expect(scheduler.inspect(skipped.id)?.occurrences).toMatchObject([
          skipRow(6),
        ]);
        expect(scheduler.inspect(replay.id)?.occurrences).toMatchObject([
          skipRow(4),
          {
            dueAt: 121_000,
            state: "failed",
            detail: "deny_rule_matched",
          },
          {
            dueAt: 151_000,
            state: "admitted",
            ownerState: "settled",
          },
        ]);
      },
      { timeout: 12_000 },
    );
    expect(authorize.mock.calls.map(([request]) => request)).toContainEqual(
      expect.objectContaining({
        operation: "automation.dispatch",
        context: expect.objectContaining({
          due_at: 121_000,
          missed_occurrences: { mode: "replay", limit: 2 },
        }),
      }),
    );
    const before = scheduler.inspect(replay.id)?.occurrences;
    expect(before?.map(({ id }) => id)).toEqual(retained);
    for (const occurrence of before?.slice(1) ?? []) {
      expect(scheduler.inspectOccurrence(occurrence.id)).toMatchObject({
        policyDecisionId: expect.any(String),
      });
    }
    scheduler.close();
    scheduler = open();
    await scheduler.tick();
    expect(scheduler.inspect(replay.id)?.occurrences).toEqual(before);
    expect(await runner.request({ op: "list" })).toMatchObject({
      jobs: [expect.any(Object), expect.any(Object)],
    });
  },
  65_000,
);

test.skipIf(!binary || !irCli || !sentinelPython)(
  "enforces an automation time window before native Runner handoff",
  async () => {
    if (!irCli) throw new Error("Configure the IR CLI.");
    const root = await scratch();
    const sentinel = await startSentinel(root);
    functionExit.push(sentinel.close);
    const runner = await start(join(root, "runner"));
    const directory = join(root, "state");
    const scope = "suite:automation-window";
    const route = "local";
    const policy = new SentinelPolicy({
      url: sentinel.url,
      token: sentinel.client,
      actor: "fixture-actor",
      project: "fixture-project",
    });
    const end = Date.parse("2026-11-01T07:00:00Z");
    let now = end - 1;
    let ownerCloseAt: number | undefined;
    const definitions = openLocalWorkflowDefinitions({
      directory: join(root, "definitions"),
      scope,
      irCliPath: irCli,
    });
    close.push(() => definitions.close());
    const { reference } = await definitions.publish({
      definitionId: "approved",
      source: JSON.stringify(await fixture("verify")),
    });
    const host = openLocalWorkflowControl({
      directory,
      scope,
      route: { id: route, socket: runner.socket },
      definitions,
      policy: {
        async authorize(request) {
          const decision = await policy.authorize(request);
          if (
            ownerCloseAt !== undefined &&
            request.operation === "workflow.submit"
          )
            now = ownerCloseAt;
          return decision;
        },
      },
    });
    close.unshift(host.close);
    const inputs = await fixture("inputs");
    const parentKey = "window-source";
    const parent = await host.control.submit({
      key: parentKey,
      reference,
      inputs,
    });
    await vi.waitFor(async () => {
      expect(await host.control.result(parentKey)).toMatchObject({
        state: "completed",
      });
    });
    const observed = vi.spyOn(policy, "authorize");
    close.unshift(() => observed.mockRestore());
    const activeWindow = {
      timeZone: "America/New_York",
      start: "01:00",
      end: "02:00",
    };
    let crossEnd = true;
    const scheduler = new AutomationService({
      directory,
      scope,
      now: () => now,
      pollMs: 1,
      targets: {
        workflow: scheduledWorkflow({ control: host.control, scope, route }),
      },
      sources: {
        "workflow-settlement": workflowSettlementSource(host.control, route),
      },
      policy: {
        async authorize(request) {
          const decision = await policy.authorize(request);
          if (crossEnd && request.operation === "automation.dispatch") {
            crossEnd = false;
            now = end;
          }
          return decision;
        },
      },
    });
    close.unshift(() => scheduler.close());
    const target = {
      kind: "workflow",
      reference: reference.definitionId,
      input: { definition: reference, inputs },
    };
    const timed = await scheduler.createAuthorized({
      key: "timed-with-window",
      timing: { at: now },
      activeWindow,
      target,
    });
    await scheduler.tick();
    expect(scheduler.inspect(timed.id)).toMatchObject({
      schedule: { activeWindow },
      occurrences: [{ state: "skipped", detail: "schedule_window_closed" }],
    });
    expect(observed.mock.calls.map(([request]) => request)).toContainEqual(
      expect.objectContaining({
        operation: "automation.dispatch",
        context: expect.objectContaining({ active_window: activeWindow }),
      }),
    );
    expect(await runner.request({ op: "list" })).toMatchObject({
      jobs: [{ id: parent.job.id }],
    });

    now = Date.parse("2026-11-02T06:30:00Z");
    const triggered = await scheduler.createAuthorized({
      key: "event-with-window",
      activeWindow,
      target,
      event: {
        source: {
          kind: "workflow-settlement",
          reference: parentKey,
          input: { jobId: parent.job.id },
        },
      },
    });
    await scheduler.tick();
    const [accepted] = scheduler.inspect(triggered.id)?.occurrences ?? [];
    expect(accepted).toMatchObject({ state: "admitted" });
    await vi.waitFor(async () => {
      expect(
        await host.control.result(`automation:${accepted?.id}`),
      ).toMatchObject({ state: "completed" });
    });
    now = Date.parse("2026-11-02T07:00:00Z");
    await scheduler.tick();
    expect(scheduler.inspect(triggered.id)?.occurrences).toMatchObject([
      { id: accepted?.id, state: "admitted", ownerState: "settled" },
    ]);

    ownerCloseAt = Date.parse("2026-11-03T07:00:00Z");
    now = ownerCloseAt - 1;
    const lateOwner = await scheduler.createAuthorized({
      key: "window-closes-at-runner-admission",
      timing: { at: now },
      activeWindow,
      target,
    });
    await scheduler.tick();
    expect(scheduler.inspect(lateOwner.id)?.occurrences).toMatchObject([
      { state: "skipped", detail: "schedule_window_closed" },
    ]);
    expect(await runner.request({ op: "list" })).toMatchObject({
      jobs: [{ id: parent.job.id }, expect.any(Object)],
    });
  },
  50_000,
);

function requireEmergencyCancellation(
  root: string,
  policyId: "runner-workflow-control-cancel" | "workflow-cancel",
  target: string,
) {
  if (!sentinelPython) throw new Error("Configure the Sentinel fixture.");
  execFileSync(sentinelPython, [
    "-c",
    `import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
policy = s.get_policy(sys.argv[3])
document = policy["draft"]
document["rules"].append({
    "id": "incident", "effect": "REQUIRE_APPROVAL", "independent_reviewer": True,
    "reason": "Review emergency cancellation of this job.",
    "emergency_review": {"reviewer_ids": ["fixture-reviewer"], "expires_in_seconds": 90},
    "when": {"field": "resource_id", "op": "eq", "value": sys.argv[2]},
})
draft = s.save_draft(document, expected_generation=policy["draft_generation"])
s.publish(document["id"], expected_generation=draft["draft_generation"])`,
    join(root, "sentinel.sqlite3"),
    target,
    policyId,
  ]);
}

test.skipIf(!binary || !sentinelPython)(
  "enforces Sentinel submission and cancellation through the MCP and native Runner",
  async () => {
    const root = await scratch();
    const home = join(root, "runner");
    await start(home);
    const sentinel = await startSentinel(root);
    functionExit.push(sentinel.close);
    const env = {
      CONDUCTOR_STATE_DIR: join(root, "operations"),
      CONDUCTOR_WORKFLOW_SCOPE: "workspace:governed",
      WORKFLOW_RUNNER_HOME: home,
      CONDUCTOR_SENTINEL_URL: sentinel.url,
      CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
      CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
      CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
    };
    const client = await workflowMcp(env);
    const workflow = await fixture("verify");
    const inputs = await fixture("inputs");
    const submit = (target: string) => ({
      name: "submit_workflow",
      arguments: { key: target, workflow, inputs },
    });

    expect(await client.callTool(submit("denied-workflow"))).toMatchObject({
      isError: true,
      structuredContent: {
        code: "policy_denied",
        decisionId: expect.any(String),
      },
    });
    const allowed = await client.callTool(submit(key));
    expect(allowed).toMatchObject({
      structuredContent: {
        reference: { policyDecisionId: expect.any(String) },
        job: { id: expect.stringMatching(/^JOB-/u) },
      },
    });
    expect(await client.callTool(submit(key))).toMatchObject({
      structuredContent: {
        reference: allowed.structuredContent?.reference,
        replayed: true,
      },
    });
    const cancel = {
      name: "cancel_workflow",
      arguments: { key: "protected-cancel" },
    };
    const deniedCancellation = await client.callTool(cancel);
    expect(deniedCancellation).toMatchObject({
      isError: true,
      structuredContent: {
        code: "policy_approval_required",
        approvalId: expect.any(String),
      },
    });
    const approvalId = String(deniedCancellation.structuredContent?.approvalId);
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
    const reviewer = await workflowMcp({
      ...env,
      CONDUCTOR_SENTINEL_APPROVAL_ID: approvalId,
      CONDUCTOR_SENTINEL_APPROVAL_OPERATION: "protected-cancel",
    });
    expect(await reviewer.callTool(cancel)).toMatchObject({
      structuredContent: { job: null, reference: { key: "protected-cancel" } },
    });
    expect(await client.callTool(submit("protected-cancel"))).toMatchObject({
      isError: true,
      structuredContent: { code: "cancelled" },
    });

    const target = "incident-cancel";
    requireEmergencyCancellation(root, "workflow-cancel", target);
    const incident = { ...cancel, arguments: { key: target } };
    const pending = await client.callTool(incident);
    expect(pending).toMatchObject({
      isError: true,
      structuredContent: {
        code: "policy_approval_required",
        approvalId: expect.any(String),
      },
    });
    const emergencyId = String(pending.structuredContent?.approvalId);
    const approval = await fetch(
      `${sentinel.url}/v1/approvals/${emergencyId}/review`,
      {
        method: "POST",
        headers: {
          authorization: `Bearer ${sentinel.operator}`,
          "content-type": "application/json",
        },
        body: JSON.stringify({
          resolution: "approved",
          emergency_reason: "Prevent dispatch for INC-42",
        }),
      },
    );
    expect(approval.status).toBe(200);
    expect(await approval.json()).toMatchObject({
      request: { operation: "workflow.cancel", resource_id: target },
      reasons: expect.arrayContaining([
        expect.objectContaining({
          emergency_review: {
            reviewer_ids: ["fixture-reviewer"],
            expires_in_seconds: 90,
          },
        }),
      ]),
    });
    const responder = await workflowMcp({
      ...env,
      CONDUCTOR_SENTINEL_APPROVAL_ID: emergencyId,
      CONDUCTOR_SENTINEL_APPROVAL_OPERATION: target,
    });
    expect(
      await responder.callTool({ ...cancel, arguments: { key: "other-job" } }),
    ).toMatchObject({
      isError: true,
      structuredContent: { code: "policy_approval_required" },
    });
    for (let attempt = 0; attempt < 2; attempt++) {
      expect(await responder.callTool(incident)).toMatchObject({
        structuredContent: { job: null, reference: { key: target } },
      });
    }
    expect(await client.callTool(submit(target))).toMatchObject({
      isError: true,
      structuredContent: { code: "cancelled" },
    });
  },
  20_000,
);

test.skipIf(!binary || !sentinelPython)(
  "retains a trusted usage estimate after an ambiguous admission and releases it at settlement",
  async () => {
    const root = await scratch();
    const sentinel = await startSentinel(root, 10, {
      jobLimit: 3,
      tokenEstimateRequired: true,
    });
    functionExit.push(sentinel.close);
    const runner = await start(join(root, "runner"));
    const state = join(root, "operations");
    const journal = new OperationJournal(state);
    close.push(() => journal.close());
    const scope = "workspace:estimated-budget";
    const route = { id: "runner", request: runner.request };
    const settings = {
      url: sentinel.url,
      token: sentinel.client,
      project: "fixture-project",
      actor: "fixture-actor",
    };
    const policy = new SentinelPolicy(settings);
    const reserve = policy.reserveJob.bind(policy);
    let retainedDecision: string | undefined;
    vi.spyOn(policy, "reserveJob").mockImplementationOnce(
      async (...parameters) => {
        retainedDecision = await reserve(...parameters);
        throw new SentinelPolicyError(
          "policy_unavailable",
          "Simulated lost admission reply",
        );
      },
    );
    const input = {
      key: "estimated-run",
      workflow: await fixture("verify"),
      inputs: await fixture("inputs"),
    };
    const first = new WorkflowControl({
      scope,
      route,
      journal,
      jobBudget: { policy, heartbeatSeconds: 30, usageEstimate: { tokens: 8 } },
    });
    await expect(first.submit(input)).rejects.toMatchObject({
      code: "policy_unavailable",
    });
    expect(retainedDecision).toEqual(expect.any(String));
    expect(await runner.request({ op: "list" })).toMatchObject({ jobs: [] });

    const reopened = new OperationJournal(state);
    close.push(() => reopened.close());
    const makeControl = (tokens: number) =>
      new WorkflowControl({
        scope,
        route,
        journal: reopened,
        jobBudget: {
          policy: new SentinelPolicy(settings),
          heartbeatSeconds: 30,
          usageEstimate: { tokens },
        },
      });
    await expect(
      makeControl(3).submit({ ...input, key: "would-overbook" }),
    ).rejects.toMatchObject({
      code: "policy_denied",
      decision: {
        reason: "budget_usage_exhausted",
        usage_budgets: [
          { metric: "tokens", used: "0", reserved: "8", estimated: "3" },
        ],
      },
    });
    const recovered = makeControl(6);
    expect(await recovered.submit(input)).toMatchObject({
      reference: { runDecisionId: retainedDecision },
    });
    await vi.waitFor(async () =>
      expect(await recovered.result(input.key)).toMatchObject({
        state: "completed",
      }),
    );
    expect(await policy.inspectRun(String(retainedDecision))).toMatchObject({
      status: "succeeded",
    });
    expect(
      await makeControl(10).submit({ ...input, key: "after-release" }),
    ).toMatchObject({ reference: { runDecisionId: expect.any(String) } });
  },
  10_000,
);

test.skipIf(!binary || !sentinelPython)(
  "recovers an abandoned reservation before passing the same workflow key to Runner",
  async () => {
    const root = await scratch();
    const runner = await start(join(root, "runner"));
    const sentinel = await startSentinel(root);
    functionExit.push(sentinel.close);
    let firstAdmission: string | undefined;
    class LosingReservation extends SentinelPolicy {
      override async reserveJob(
        ...args: Parameters<SentinelPolicy["reserveJob"]>
      ) {
        const decision = await super.reserveJob(...args);
        if (!firstAdmission) {
          firstAdmission = decision;
          expect(await this.abandonRunAdmission(decision)).toBe(true);
        }
        return decision;
      }
    }
    const policy = new LosingReservation({
      url: sentinel.url,
      token: sentinel.client,
      project: "fixture-project",
      actor: "fixture-actor",
    });
    const local = openLocalWorkflowControl({
      scope: "workspace:governed",
      directory: join(root, "operations"),
      route: { id: "runner", socket: runner.socket },
      jobBudget: { policy, heartbeatSeconds: 3 },
    });
    close.push(local.close);
    const launched = await local.control.submit({
      key,
      workflow: await fixture("verify"),
      inputs: await fixture("inputs"),
    });
    expect(launched.reference.runDecisionId).toEqual(expect.any(String));
    expect(launched.reference.runDecisionId).not.toBe(firstAdmission);
    expect(await policy.inspectRun(String(firstAdmission))).toBeUndefined();
    expect(await runner.request({ op: "list" })).toMatchObject({
      jobs: [{ id: launched.job.id }],
    });
  },
);

test.skipIf(!binary || !sentinelPython).each([
  { mode: "with a queue", queued: true },
  { mode: "with immediate admission", queued: false },
])(
  "obtains a fresh workflow review when policy changes between reservation and start $mode",
  async ({ queued }) => {
    const python = sentinelPython;
    if (!python) throw new Error("Configure the Sentinel fixture.");
    const root = await scratch();
    const runner = await start(join(root, "runner"));
    const sentinel = await startSentinel(root, 20, {
      jobLimit: 1,
      ...(queued ? { jobQueue: { limit: 4, timeout: 120 } } : {}),
    });
    functionExit.push(sentinel.close);
    const scope = "workspace:review-at-handoff";
    const publishReviewPolicy = (generation: number) =>
      execFileSync(python, [
        "-c",
        `import sys
from sentinel import Sentinel
sentinel = Sentinel(sys.argv[1])
policy = {
    "schema_version": 1,
    "id": "review-workflow-at-handoff",
    "operation": "job.run",
    "scope": {"type": "project", "id": "fixture-project"},
    "rules": [{
        "id": "review-current-dispatch",
        "effect": "REQUIRE_APPROVAL",
        "independent_reviewer": True,
        "reason": "Review the current workflow dispatch policy, update " + sys.argv[3] + ".",
        "guard": {"field": "context.conductor_scope", "op": "exists"},
        "when": {"field": "context.conductor_scope", "op": "eq", "value": sys.argv[2]},
    }],
}
draft = sentinel.save_draft(policy, expected_generation=int(sys.argv[3]))
sentinel.publish(policy["id"], expected_generation=draft["draft_generation"])`,
        join(root, "sentinel.sqlite3"),
        scope,
        String(generation),
      ]);
    let firstAdmission: string | undefined;
    class PublishingPolicy extends SentinelPolicy {
      override async reserveJob(
        ...args: Parameters<SentinelPolicy["reserveJob"]>
      ) {
        const decision = await super.reserveJob(...args);
        if (!firstAdmission) {
          firstAdmission = decision;
          publishReviewPolicy(0);
        }
        return decision;
      }
    }
    const policy = new PublishingPolicy({
      url: sentinel.url,
      token: sentinel.client,
      project: "fixture-project",
      actor: "fixture-actor",
    });
    const directory = join(root, "operations");
    const open = () =>
      openLocalWorkflowControl({
        scope,
        directory,
        route: { id: "runner", socket: runner.socket },
        jobBudget: {
          policy,
          heartbeatSeconds: 30,
          usageEstimate: { tokens: 15 },
        },
      });
    let local = open();
    close.push(() => local.close());
    const input = {
      key,
      workflow: await fixture("verify"),
      inputs: await fixture("inputs"),
    };
    const pendingReview = async () => {
      const blocked = await local.control
        .submit(input)
        .catch((error: unknown) => error);
      expect(blocked).toMatchObject({
        code: "policy_approval_required",
        decision: { approval_id: expect.any(String) },
      });
      return (blocked as { decision: { approval_id: string } }).decision
        .approval_id;
    };
    const approve = async (approval: string) => {
      const review = await fetch(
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
      expect(review.status).toBe(200);
    };
    const approval = await pendingReview();
    expect(firstAdmission).toEqual(expect.any(String));
    expect(await policy.inspectRun(String(firstAdmission))).toBeUndefined();
    expect(await runner.request({ op: "list" })).toMatchObject({ jobs: [] });
    const clientAudit = await fetch(`${sentinel.url}/v1/audit`, {
      headers: { authorization: `Bearer ${sentinel.operator}` },
    });
    expect(clientAudit.status).toBe(200);
    expect(await clientAudit.json()).toContainEqual(
      expect.objectContaining({
        kind: "job_admission_abandoned",
        reference: firstAdmission,
      }),
    );
    await approve(approval);
    if (queued) {
      publishReviewPolicy(1);
      const replacement = await pendingReview();
      expect(replacement).not.toBe(approval);
      await approve(replacement);
    }
    local.close();
    local = open();
    const accepted = await local.control.submit(input);
    expect(accepted.reference.runDecisionId).toEqual(expect.any(String));
    expect(accepted.reference.runDecisionId).not.toBe(firstAdmission);
    await vi.waitFor(async () => {
      expect(await local.control.result(input.key)).toMatchObject({
        state: "completed",
      });
    });
    expect(await local.control.submit(input)).toMatchObject({
      reference: accepted.reference,
      replayed: true,
    });
    expect(await runner.request({ op: "list" })).toMatchObject({
      jobs: [{ id: accepted.job.id }],
    });
  },
  30_000,
);

test.skipIf(!binary || !sentinelPython)(
  "applies reviewed policy publication and rollback to native workflow admission",
  async () => {
    const python = sentinelPython;
    if (!python) throw new Error("Configure the Sentinel fixture.");
    const root = await scratch();
    const home = join(root, "runner");
    const runner = await start(home);
    const sentinel = await startSentinel(root, undefined, { jobLimit: 1 });
    functionExit.push(sentinel.close);
    const scope = "workspace:reviewed-publication";
    const policyId = "workflow-publication-fixture";
    const cli = (args: string[], document?: object) =>
      JSON.parse(
        execFileSync(
          python,
          [
            "-m",
            "sentinel.cli",
            "--db",
            join(root, "sentinel.sqlite3"),
            ...args,
          ],
          {
            encoding: "utf8",
            ...(document ? { input: JSON.stringify(document) } : {}),
          },
        ),
      );
    const policy = (effect: "DENY" | "ALLOW") => ({
      schema_version: 1,
      id: policyId,
      operation: "job.run",
      scope: { type: "project", id: "fixture-project" },
      rules: [
        {
          id: "workflow-scope",
          effect,
          reason: `Review test outcome ${effect}`,
          guard: { field: "context.conductor_scope", op: "exists" },
          when: { field: "context.conductor_scope", op: "eq", value: scope },
        },
      ],
    });
    cli(["policy", "draft", "-"], policy("DENY"));
    cli(["policy", "publish", policyId, "--expected-generation", "1"]);
    cli([
      "policy",
      "require-review",
      policyId,
      "--project",
      "fixture-project",
      "--reason",
      "Review workflow changes",
    ]);
    cli(
      ["policy", "draft", "-", "--expected-generation", "1"],
      policy("ALLOW"),
    );

    const host = openLocalWorkflowControl({
      scope,
      directory: join(root, "operations"),
      route: { id: "runner", socket: runner.socket },
      jobBudget: {
        policy: new SentinelPolicy({
          url: sentinel.url,
          token: sentinel.client,
          project: "fixture-project",
          actor: "fixture-actor",
        }),
        heartbeatSeconds: 30,
      },
    });
    close.push(host.close);
    const input = {
      key,
      workflow: await fixture("verify"),
      inputs: await fixture("inputs"),
    };
    const api = async (
      path: string,
      body?: object,
      token = sentinel.client,
    ) => {
      const response = await fetch(`${sentinel.url}/v1/${path}`, {
        method: body ? "POST" : "GET",
        headers: {
          authorization: `Bearer ${token}`,
          "content-type": "application/json",
        },
        body: body ? JSON.stringify(body) : undefined,
      });
      const result = await response.json();
      expect(response.status, JSON.stringify(result)).toBe(200);
      return result;
    };
    const propose = (effect: "ALLOW" | "DENY", rollback?: number) =>
      api("policy-changes", {
        policy_id: policyId,
        change_key: rollback ? "restore-original" : "publish-candidate",
        expected_generation: 2,
        expected_active_revision: rollback ? 2 : 1,
        ...(rollback ? { rollback_revision: rollback } : {}),
        reason: "Check this exact workflow scope before publication",
        cases: [
          {
            id: "guarded-workflow",
            expected_effect: effect,
            request: {
              schema_version: 1,
              operation: "job.run",
              actor_id: "fixture-actor",
              resource_id: "example-workflow",
              context: {
                conductor_scope: scope,
                conductor_operation: "workflow.submit",
              },
            },
          },
        ],
      });
    const authorize = async (proposal: { approval_id: string; id: string }) => {
      await api(
        `approvals/${proposal.approval_id}/review`,
        { resolution: "approved" },
        sentinel.operator,
      );
      return api(`policy-changes/${proposal.id}/apply`, {});
    };

    const permissive = await propose("ALLOW");
    await expect(host.control.submit(input)).rejects.toMatchObject({
      code: "policy_denied",
    });
    expect(await runner.request({ op: "list" })).toMatchObject({ jobs: [] });
    expect(await authorize(permissive)).toMatchObject({
      published_revision: 2,
    });
    const accepted = await host.control.submit(input);
    await vi.waitFor(async () => {
      expect(await host.control.result(key)).toMatchObject({
        state: "completed",
      });
    });

    const rollback = await propose("DENY", 1);
    const restored = await authorize(rollback);
    expect(restored).toMatchObject({
      published_revision: 3,
      rollback_revision: 1,
    });
    expect(await api(`policy-changes/${rollback.id}/apply`, {})).toEqual(
      restored,
    );
    await expect(
      host.control.submit({ ...input, key: "after-reviewed-rollback" }),
    ).rejects.toMatchObject({ code: "policy_denied" });
    expect(await host.control.submit(input)).toMatchObject({
      reference: accepted.reference,
      replayed: true,
    });
    expect(await runner.request({ op: "list" })).toMatchObject({
      jobs: [{ id: accepted.job.id }],
    });
  },
  30_000,
);

test.skipIf(!binary || !sentinelPython)(
  "observes a proposed policy on native workflow submission without enforcing it",
  async () => {
    const python = sentinelPython;
    if (!python) throw new Error("Configure the Sentinel fixture.");
    const root = await scratch();
    const runner = await start(join(root, "runner"));
    const sentinel = await startSentinel(root);
    let pythonClosed = false;
    functionExit.push(async () => {
      if (!pythonClosed) await sentinel.close();
    });
    const scope = "workspace:shadow-observation";
    const policyId = "reviewed-workflow-shadow";
    const cli = (args: string[], document?: object) =>
      execFileSync(
        python,
        ["-m", "sentinel.cli", "--db", join(root, "sentinel.sqlite3"), ...args],
        { ...(document ? { input: JSON.stringify(document) } : {}) },
      );
    cli(["policy", "draft", "-"], {
      schema_version: 1,
      id: policyId,
      operation: "workflow.submit",
      scope: { type: "project", id: "fixture-project" },
      rules: [
        {
          id: "release-evidence",
          effect: "DENY",
          reason: "Require the release evidence for this workspace.",
          guard: { field: "context.conductor_scope", op: "eq", value: scope },
          when: { field: "context.release_evidence", op: "eq", value: "hold" },
        },
      ],
    });
    cli([
      "policy",
      "require-review",
      policyId,
      "--project",
      "fixture-project",
      "--reason",
      "Observe the rollout before reviewing it",
    ]);
    const proposal = await fetch(`${sentinel.url}/v1/policy-changes`, {
      method: "POST",
      headers: {
        authorization: `Bearer ${sentinel.client}`,
        "content-type": "application/json",
      },
      body: JSON.stringify({
        policy_id: policyId,
        change_key: "observe-workflow-rollout",
        expected_generation: 1,
        expected_active_revision: null,
        reason: "Check the pending workflow gate.",
        cases: [
          {
            id: "release-is-on-hold",
            expected_effect: "DENY",
            request: {
              schema_version: 1,
              operation: "workflow.submit",
              actor_id: "fixture-actor",
              resource_id: "example-workflow",
              context: { conductor_scope: scope, release_evidence: "hold" },
            },
          },
        ],
      }),
    });
    expect(proposal.status).toBe(200);
    const { id } = (await proposal.json()) as { id: string };
    const witness = vi
      .spyOn(console, "error")
      .mockImplementation(() => undefined);
    close.push(() => witness.mockRestore());
    const policy = openSentinelPolicy({
      CONDUCTOR_SENTINEL_URL: sentinel.url,
      CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
      CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
      CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
      CONDUCTOR_SENTINEL_MODE: "observe",
      CONDUCTOR_SENTINEL_OBSERVE_CHANGE: id,
      CONDUCTOR_SENTINEL_OBSERVE_OPERATION: "workflow.submit",
    });
    const host = openLocalWorkflowControl({
      scope,
      directory: join(root, "operations"),
      policy,
      route: { id: "runner", socket: runner.socket },
    });
    close.push(host.close);
    const input = {
      key,
      workflow: await fixture("verify"),
      inputs: await fixture("inputs"),
    };
    const accepted = await host.control.submit(input);
    expect(await host.control.submit(input)).toMatchObject({
      reference: accepted.reference,
      replayed: true,
    });
    const audit = await fetch(`${sentinel.url}/v1/audit?reference=${id}`, {
      headers: { authorization: `Bearer ${sentinel.operator}` },
    });
    expect(audit.status).toBe(200);
    const observed = (
      (await audit.json()) as { kind: string; payload: unknown }[]
    ).filter((entry) => entry.kind === "policy_change_observed");
    expect(observed).toMatchObject([
      {
        payload: {
          effect_changed: true,
          active: { effect: "ALLOW" },
          candidate: {
            effect: "DENY",
            reason: "invalid_request_context",
            context_issues: [
              { code: "missing_field", field: "context.release_evidence" },
            ],
          },
        },
      },
    ]);
    await sentinel.close();
    pythonClosed = true;
    const offline = await host.control.submit({
      ...input,
      key: "observe-during-outage",
    });
    const diagnostics = witness.mock.calls.map(([text]) =>
      JSON.parse(String(text)),
    );
    expect(diagnostics).toContainEqual(
      expect.objectContaining({
        kind: "sentinel_preview_unavailable",
        operation: "workflow.submit",
        policyChangeId: id,
      }),
    );
    expect(await runner.request({ op: "list" })).toMatchObject({
      jobs: [{ id: accepted.job.id }, { id: offline.job.id }],
    });
  },
  30_000,
);

const qualificationCases = [
  "denial",
  "approval",
  "owner rejection",
  "exact replay",
] as const;
const qualificationBinding = process.env.CONDUCTOR_POLICY_QUALIFICATION_BINDING;
const qualificationProposal =
  process.env.CONDUCTOR_POLICY_QUALIFICATION_PROPOSAL;

for (const scenario of qualificationCases) {
  test.skipIf(
    !binary ||
      !sentinelPython ||
      !qualificationBinding ||
      !qualificationProposal,
  )(
    `policy promotion ${qualificationBinding} ${scenario}`,
    async () => {
      if (!sentinelPython || !qualificationProposal)
        throw new Error("Configure the qualification fixture.");
      const inputProposal = JSON.parse(
        await readFile(qualificationProposal, "utf8"),
      );
      expect(inputProposal.qualification_binding).toBe(qualificationBinding);
      const candidate = inputProposal.candidate_policy;
      expect(candidate).toMatchObject({
        operation: "workflow.submit",
        scope: { type: "project", id: "fixture-project" },
      });
      const root = await scratch();
      const sentinel = await startSentinel(root);
      functionExit.push(sentinel.close);
      const db = join(root, "sentinel.sqlite3");
      execFileSync(
        sentinelPython,
        ["-m", "sentinel.cli", "--db", db, "policy", "draft", "-"],
        { input: JSON.stringify(candidate) },
      );
      execFileSync(sentinelPython, [
        "-m",
        "sentinel.cli",
        "--db",
        db,
        "policy",
        "publish",
        candidate.id,
        "--expected-generation",
        "1",
      ]);
      const runner = await start(join(root, "runner"));
      const journal = new OperationJournal(join(root, "operations"));
      close.push(() => journal.close());
      let submissions = 0;
      const input = {
        key: `qualification-${scenario.replaceAll(" ", "-")}`,
        workflow: await fixture("verify"),
        inputs: scenario === "owner rejection" ? {} : await fixture("inputs"),
      };
      const host = (approvalId?: string) =>
        new WorkflowControl({
          scope: "workspace:policy-qualification",
          journal,
          route: {
            id: "runner",
            request: async (message) => {
              if (message.op === "submit") submissions++;
              return runner.request(message);
            },
          },
          policy: new SentinelPolicy({
            url: sentinel.url,
            token: sentinel.client,
            project: "fixture-project",
            actor: "fixture-actor",
            ...(approvalId
              ? { approval: { approvalId, operationKey: input.key } }
              : {}),
          }),
        });
      const control = host();
      if (scenario === "denial") {
        await expect(control.submit(input)).rejects.toMatchObject({
          code: "policy_denied",
        });
        expect(submissions).toBe(0);
        expect(await runner.request({ op: "list" })).toMatchObject({
          jobs: [],
        });
      } else if (scenario === "owner rejection") {
        await expect(control.submit(input)).rejects.toMatchObject({
          code: "missing_input",
        });
        expect(submissions).toBe(1);
        expect(await runner.request({ op: "list" })).toMatchObject({
          jobs: [],
        });
      } else if (scenario === "approval") {
        const pending = await control
          .submit(input)
          .catch((error: unknown) => error);
        expect(pending).toMatchObject({
          code: "policy_approval_required",
          decision: { approval_id: expect.any(String) },
        });
        expect(submissions).toBe(0);
        const approval =
          (pending as SentinelPolicyError).decision?.approval_id ?? "";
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
        const accepted = await host(approval).submit(input);
        expect(submissions).toBe(1);
        expect(await runner.request({ op: "list" })).toMatchObject({
          jobs: [{ id: accepted.job.id }],
        });
      } else {
        const accepted = await control.submit(input);
        expect(await control.submit(input)).toMatchObject({
          reference: accepted.reference,
          replayed: true,
        });
        expect(submissions).toBe(1);
        expect(await runner.request({ op: "list" })).toMatchObject({
          jobs: [{ id: accepted.job.id }],
        });
      }
    },
    20_000,
  );
}

test.skipIf(!binary || !sentinelPython)(
  "promotes a project policy only after native qualification passes",
  async () => {
    const python = sentinelPython;
    if (!python) throw new Error("Configure the Sentinel fixture.");
    const root = await scratch();
    const sentinel = await startSentinel(root);
    functionExit.push(sentinel.close);
    const db = join(root, "sentinel.sqlite3");
    const policyId = "staged-workflow-promotion";
    const cli = (args: string[], document?: object) =>
      execFileSync(python, ["-m", "sentinel.cli", "--db", db, ...args], {
        encoding: "utf8",
        ...(document ? { input: JSON.stringify(document) } : {}),
      });
    cli(["policy", "draft", "-"], {
      schema_version: 1,
      id: policyId,
      operation: "workflow.submit",
      scope: { type: "project", id: "fixture-project" },
      rules: [
        {
          id: "deny",
          effect: "DENY",
          reason: "Deny the blocked workflow.",
          when: {
            field: "resource_id",
            op: "eq",
            value: "qualification-denial",
          },
        },
        {
          id: "review",
          effect: "REQUIRE_APPROVAL",
          independent_reviewer: true,
          reason: "Review the protected workflow.",
          when: {
            field: "resource_id",
            op: "eq",
            value: "qualification-approval",
          },
        },
      ],
    });
    cli([
      "policy",
      "require-review",
      policyId,
      "--project",
      "fixture-project",
      "--require-qualification",
      "--reason",
      "Start with a qualified project rollout",
    ]);
    const api = (path: string, body: object, token = sentinel.client) =>
      fetch(`${sentinel.url}/v1/${path}`, {
        method: "POST",
        headers: {
          authorization: `Bearer ${token}`,
          "content-type": "application/json",
        },
        body: JSON.stringify(body),
      });
    const proposed = await api("policy-changes", {
      policy_id: policyId,
      change_key: "promote-workflow-policy",
      expected_generation: 1,
      expected_active_revision: null,
      reason: "Promote verified workflow controls.",
      cases: [
        { id: "denial", resource: "qualification-denial", effect: "DENY" },
        {
          id: "approval",
          resource: "qualification-approval",
          effect: "REQUIRE_APPROVAL",
        },
        {
          id: "allow",
          resource: "qualification-exact-replay",
          effect: "ALLOW",
        },
      ].map(({ id, resource, effect }) => ({
        id,
        expected_effect: effect,
        request: {
          schema_version: 1,
          operation: "workflow.submit",
          actor_id: "fixture-actor",
          resource_id: resource,
        },
      })),
    });
    expect(proposed.status).toBe(200);
    const change = (await proposed.json()) as {
      id: string;
      approval_id: string;
      qualification_binding: string;
    };
    expect(change.qualification_binding).toMatch(/^[0-9a-f]{64}$/u);
    expect(
      (
        await api(
          `approvals/${change.approval_id}/review`,
          { resolution: "approved" },
          sentinel.operator,
        )
      ).status,
    ).toBe(200);
    const path = `policy-changes/${change.id}/apply`;
    const withheld = await api(path, {});
    expect(withheld.status).toBe(409);
    expect(await withheld.json()).toMatchObject({
      error: expect.stringContaining("requires passing denial"),
    });

    const proposal = join(root, "proposal.json");
    const report = join(root, "qualification.json");
    await writeFile(proposal, JSON.stringify(change));
    await promisify(execFile)(
      process.execPath,
      [
        "node_modules/vitest/vitest.mjs",
        "run",
        "tests/workflow-control.test.ts",
        "-t",
        `policy promotion ${change.qualification_binding}`,
        "--maxWorkers=1",
        "--reporter=json",
        "--outputFile",
        report,
      ],
      {
        env: {
          ...process.env,
          CONDUCTOR_POLICY_QUALIFICATION_BINDING: change.qualification_binding,
          CONDUCTOR_POLICY_QUALIFICATION_PROPOSAL: proposal,
        },
        timeout: 60_000,
      },
    ).catch(async (error: unknown) => {
      const data = await readFile(report, "utf8").catch(() => undefined);
      if (data) {
        const result = JSON.parse(data) as {
          testResults: { assertionResults: { failureMessages: string[] }[] }[];
        };
        const failures = result.testResults.flatMap(({ assertionResults }) =>
          assertionResults.flatMap(({ failureMessages }) => failureMessages),
        );
        if (failures.length) throw new Error(failures.join("\n"));
      }
      throw error;
    });
    const proof = JSON.parse(cli(["policy", "qualify", change.id, report]));
    expect(proof.tests).toHaveLength(4);
    const published = await api(path, {});
    expect(published.status).toBe(200);
    expect(await published.json()).toMatchObject({
      published_revision: 1,
      qualification: proof,
    });
    const runner = await start(join(root, "runner"));
    const host = openLocalWorkflowControl({
      scope: "workspace:policy-qualification",
      directory: join(root, "operations"),
      route: { id: "runner", socket: runner.socket },
      policy: new SentinelPolicy({
        url: sentinel.url,
        token: sentinel.client,
        project: "fixture-project",
        actor: "fixture-actor",
      }),
    });
    close.push(host.close);
    await expect(
      host.control.submit({
        key: "qualification-denial",
        workflow: await fixture("verify"),
        inputs: await fixture("inputs"),
      }),
    ).rejects.toMatchObject({ code: "policy_denied" });
    expect(await runner.request({ op: "list" })).toMatchObject({ jobs: [] });
  },
  80_000,
);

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
    const definitionsHome = join(root, "definitions");
    const definitions = openLocalWorkflowDefinitions({
      directory: definitionsHome,
      scope: "suite",
      irCliPath: irCli,
    });
    close.push(() => definitions.close());
    const runner = await start(join(root, "runner"), {
      RUNNER_WORKFLOW_DEFINITIONS_HOME: definitionsHome,
      RUNNER_WORKFLOW_DEFINITIONS_SCOPE: "suite",
    });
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
                    timeoutMs: 60_000,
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
    const sentinel =
      version === 3 && sentinelPython
        ? await startSentinel(root, 5)
        : undefined;
    if (sentinel) functionExit.push(sentinel.close);
    if (sentinel && sentinelPython) {
      const home = join(root, "native-wait-runner");
      const settings = {
        ...effectSettings(sentinel),
        RUNNER_WORKFLOW_DEFINITIONS_HOME: definitionsHome,
        RUNNER_WORKFLOW_DEFINITIONS_SCOPE: "suite",
        RUNNER_SENTINEL_WORKFLOW_CONTROLS: "1",
      };
      const native = await start(home, settings);
      const openWait = async (key: string, workflow = snapshot) => {
        const { job } = (await native.request({
          op: "submit",
          submission: {
            key,
            workflow,
            inputs: { text: "exact" },
            metadata: {},
          },
        })) as { job: { id: string } };
        return vi.waitFor(async () => {
          const { waits } = (await native.request({
            op: "human_waits",
            id: job.id,
          })) as {
            waits: {
              wait: { id: string; state: string; expires_at: number };
            }[];
          };
          expect(waits[0]?.wait.state).toBe("pending");
          return {
            jobId: job.id,
            waitId: waits[0].wait.id,
            expiresAt: waits[0].wait.expires_at,
          };
        });
      };
      const legacy = await openWait("native-wait");
      const pendingKey = "protected-wait";
      const pending = await openWait(pendingKey);
      const request = {
        op: "answer_human_wait",
        id: legacy.jobId,
        wait_id: legacy.waitId,
        answer: {
          key: "owner-confirmed",
          responder: "local-operator",
          decision: "approve",
          comment: "Private operator note.",
        },
      };
      await reviewNativeControl(sentinel, () => native.request(request));
      await expect(
        native.request({
          ...request,
          answer: { ...request.answer, decision: "reject" },
        }),
      ).rejects.toMatchObject({ code: "conflict" });
      const receipt = await vi.waitFor(
        async () => {
          const result = await native.request(request);
          expect(result).toMatchObject({
            id: legacy.waitId,
            state: "approved",
            request: { prompt: "Release the child?" },
            answer: { comment: request.answer.comment },
          });
          return result;
        },
        { timeout: 3_500 },
      );
      await expect(native.request(request)).resolves.toEqual(receipt);

      const shortWait = structuredClone(snapshot);
      const narrowDeadline = shortWait.definitions.find(
        (definition) => definition.calls[0]?.humanWait,
      )?.calls[0]?.humanWait;
      if (!narrowDeadline) throw new Error("Expected a prepared human wait");
      narrowDeadline.timeoutMs = 5_000;
      const expiring = await openWait("expiring-native-wait", shortWait);
      const lateAnswer = {
        ...request,
        id: expiring.jobId,
        wait_id: expiring.waitId,
        answer: { ...request.answer, key: "review-before-the-deadline" },
      };
      await expect(
        native.request({
          ...lateAnswer,
          answer: { ...lateAnswer.answer, responder: "unassigned-operator" },
        }),
      ).rejects.toMatchObject({ code: "responder" });
      const pendingAnswer = await native
        .request(lateAnswer)
        .catch((error) => error);
      expect(pendingAnswer).toMatchObject({
        code: "policy_approval_required",
        details: { approval_id: expect.any(String) },
      });
      const approval = `${sentinel.url}/v1/approvals/${pendingAnswer.details.approval_id}`;
      const approvalView = async () => {
        const response = await fetch(approval, {
          headers: { authorization: `Bearer ${sentinel.operator}` },
        });
        expect(response.status).toBe(200);
        return response.json();
      };
      const expiringReview = await approvalView();
      expect(expiringReview.status).toBe("pending");
      expect(Date.parse(expiringReview.expires_at)).toBe(expiring.expiresAt);
      await stop(native.child);
      await vi.waitFor(
        async () =>
          expect(await approvalView()).toMatchObject({ status: "expired" }),
        { timeout: 8_000 },
      );
      expect(
        await fetch(`${approval}/review`, {
          method: "POST",
          headers: {
            authorization: `Bearer ${sentinel.operator}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({ resolution: "approved" }),
        }),
      ).toMatchObject({ status: 409 });
      const restarted = await start(home, settings);
      await expect(restarted.request(lateAnswer)).rejects.toMatchObject({
        code: "wait_closed",
      });
      await vi.waitFor(async () => {
        expect(
          await restarted.request({ op: "inspect", id: expiring.jobId }),
        ).toMatchObject({
          state: "failed",
          error: { code: "human_wait_expired" },
        });
      });
      expect(
        await restarted.request({ op: "events", id: expiring.jobId }),
      ).toMatchObject({
        events: expect.arrayContaining([
          expect.objectContaining({
            kind: "human_wait_expired",
            data: expect.objectContaining({
              wait_id: expiring.waitId,
              state: "expired",
            }),
          }),
        ]),
      });
      await stop(restarted.child);

      const protectedSettings = {
        ...settings,
        RUNNER_SENTINEL_WORKFLOW_ACCESS: "1",
      };
      const protectedRunner = await start(home, protectedSettings);
      const withheld = {
        state: "approved",
        request: null,
        answer: null,
        wait_payload_withheld: true,
      };
      for (const job of [legacy, pending]) {
        await expect(
          protectedRunner.request({ op: "human_waits", id: job.jobId }),
        ).rejects.toMatchObject({ code: "policy_denied" });
      }
      await expect(protectedRunner.request(request)).resolves.toMatchObject({
        ...withheld,
        id: legacy.waitId,
        job_id: legacy.jobId,
      });
      const operationDirectory = join(root, "protected-wait-operations");
      const host = openLocalWorkflowControl({
        directory: operationDirectory,
        scope: "suite",
        route: {
          id: "local",
          socket: protectedRunner.socket,
          preserveSubmissionKeys: true,
        },
      });
      close.push(() => host.close());
      await host.control.adoptRetained({
        key: pendingKey,
        jobId: pending.jobId,
      });
      const mcp = await workflowMcp({
        CONDUCTOR_STATE_DIR: operationDirectory,
        CONDUCTOR_WORKFLOW_SCOPE: "suite",
        CONDUCTOR_WORKFLOW_ROUTE: "local",
        CONDUCTOR_WORKFLOW_RESPONDER: request.answer.responder,
        WORKFLOW_RUNNER_HOME: home,
      });
      const answer = {
        name: "answer_workflow_human_wait",
        arguments: {
          key: pendingKey,
          waitId: pending.waitId,
          responseKey: request.answer.key,
          decision: request.answer.decision,
          comment: request.answer.comment,
        },
      };
      const nativeAnswer = {
        ...request,
        id: pending.jobId,
        wait_id: pending.waitId,
      };
      const review = await mcp.callTool(answer);
      expect(review).toMatchObject({
        isError: true,
        structuredContent: {
          code: "policy_approval_required",
          details: { approval_id: expect.any(String) },
        },
      });
      await reviewNativeControl(sentinel, () =>
        protectedRunner.request(nativeAnswer),
      );
      const accepted = await vi.waitFor(
        async () => {
          const reply = await mcp.callTool(answer);
          expect(reply).toMatchObject({
            structuredContent: {
              ...withheld,
              id: pending.waitId,
              job_id: pending.jobId,
            },
          });
          return reply.structuredContent;
        },
        { timeout: 5_000 },
      );
      await stop(protectedRunner.child);
      const reopened = await start(home, protectedSettings);
      await expect(reopened.request(nativeAnswer)).resolves.toEqual(accepted);
      const read = {
        name: "read_workflow_human_waits",
        arguments: { key: pendingKey },
      };
      expect(await mcp.callTool(read)).toMatchObject({
        isError: true,
        structuredContent: { code: "policy_denied" },
      });
      const publish = spawn(
        sentinelPython,
        [
          "-c",
          `
from sentinel import Sentinel
import sys
sentinel = Sentinel(sys.argv[1])
policy = {
    "schema_version": 1, "id": "review-human-wait-history", "operation": "runner.workflow.human_waits",
    "scope": {"type": "project", "id": "fixture-project"},
    "rules": [{"id": "exact-page", "effect": "REQUIRE_APPROVAL", "independent_reviewer": True,
               "reason": "Review release of the exact wait history page.",
               "when": {"field": "context.page_digest", "op": "exists"}}],
}
draft = sentinel.save_draft(policy, expected_generation=0)
sentinel.publish(policy["id"], expected_generation=draft["draft_generation"])
`,
          join(root, "sentinel.sqlite3"),
        ],
        { stdio: "inherit" },
      );
      expect(await once(publish, "exit")).toEqual([0, null]);
      await reviewNativeControl(sentinel, () =>
        reopened.request({ op: "human_waits", id: pending.jobId }),
      );
      await vi.waitFor(
        async () => {
          expect(await mcp.callTool(read)).toMatchObject({
            structuredContent: {
              waits: [
                {
                  wait: {
                    id: pending.waitId,
                    state: "approved",
                    request: {
                      prompt: "Release the child?",
                      responder: request.answer.responder,
                    },
                    answer: request.answer,
                  },
                },
              ],
            },
          });
        },
        { timeout: 5_000 },
      );
    }
    const sentinelPolicy =
      sentinel &&
      new SentinelPolicy({
        url: sentinel.url,
        token: sentinel.client,
        project: "fixture-project",
        actor: "fixture-actor",
      });
    const consumer = openLocalWorkflowControl({
      directory: join(root, "operations"),
      scope: "suite",
      humanResponder: "local-operator",
      route,
      definitions,
      policy: sentinelPolicy,
      jobBudget: sentinelPolicy
        ? { policy: sentinelPolicy, heartbeatSeconds: 3 }
        : undefined,
    });
    const other = openLocalWorkflowControl({
      directory: join(root, "operations"),
      scope: "outside",
      route,
    });
    const withoutRegistry = openLocalWorkflowControl({
      directory: join(root, "operations"),
      scope: "suite",
      route,
    });
    close.push(consumer.close, other.close, withoutRegistry.close);
    expect(await consumer.control.health()).toMatchObject({
      capabilities: {
        workflow_composition: [1, 2, 3],
        workflow_human_wait: [1],
        workflow_definition_admission: [1],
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
    await expect(withoutRegistry.control.submit(input)).rejects.toMatchObject({
      code: "definition_unavailable",
    });
    const renamedChild = { ...child, definitionId: "unpublished-child" };
    const unpublished = structuredClone(snapshot);
    for (const definition of unpublished.definitions) {
      if (definition.reference.definitionId === child.definitionId)
        definition.reference = renamedChild;
      for (const call of definition.calls) call.child = renamedChild;
    }
    await expect(
      consumer.control.submit({
        ...input,
        key: "unpublished",
        workflow: unpublished,
      }),
    ).rejects.toMatchObject({ code: "definition_not_found" });
    expect(await runner.request({ op: "list" })).toMatchObject({ jobs: [] });
    const submitted = await consumer.control.submit(input);
    expect(submitted.job.submission.workflow).toEqual(snapshot);
    if (version === 3) {
      const continuationTarget = await publish("continuation-target");
      const registration = {
        key: "pending-definition",
        target: {
          key: "pending-child",
          reference: continuationTarget,
          inputs: { text: "deferred" },
        },
      };
      const registered = await consumer.control.continue(
        input.key,
        registration,
      );
      expect(registered.continuation).toMatchObject({ state: "waiting" });
      await definitions.retire({
        reference: continuationTarget,
        reason: "Retire the target before the pending continuation can start.",
      });
      const decisionId = submitted.reference.runDecisionId;
      const next = {
        key: "queued-by-budget",
        workflow: await fixture("verify"),
        inputs: await fixture("inputs"),
      };
      if (sentinelPolicy) {
        expect(decisionId).toEqual(expect.any(String));
        expect(
          await sentinelPolicy.inspectRun(String(decisionId)),
        ).toMatchObject({ status: "running" });
        await expect(consumer.control.submit(next)).rejects.toMatchObject({
          code: "policy_denied",
          decision: { reason: "budget_concurrency_exhausted" },
        });
        expect(await consumer.control.lookup(next.key)).toMatchObject({
          job: null,
        });
        await vi.waitFor(
          async () => {
            expect(
              (await sentinelPolicy.inspectRun(String(decisionId)))
                ?.last_sequence,
            ).toBeGreaterThan(1);
          },
          { timeout: 3_000 },
        );
      }
      const opened = await vi.waitFor(async () => {
        const [first] = (await consumer.control.humanWaits(input.key)).waits;
        expect(first?.wait.state).toBe("pending");
        return first?.wait.id ?? "";
      });
      await definitions.retire({
        reference: child,
        reason: "Replace child after this run.",
      });
      await expect(
        consumer.control.submit({ ...input, key: "retired-child" }),
      ).rejects.toMatchObject({ code: "definition_retired" });
      await expect(
        runner.request({
          op: "submit",
          submission: { ...input, key: "raw-retired-child" },
        }),
      ).rejects.toMatchObject({ code: "definition_retired" });
      await expect(
        runner.request({
          op: "submit",
          submission: {
            key: "false-pin",
            workflow: await fixture("verify"),
            inputs: await fixture("inputs"),
            metadata: { "conductor.definition_ref": parent },
          },
        }),
      ).rejects.toMatchObject({ code: "definition_digest_mismatch" });
      await expect(consumer.control.submit(input)).resolves.toMatchObject({
        replayed: true,
        reference: submitted.reference,
      });
      await expect(
        withoutRegistry.control.submit(input),
      ).resolves.toMatchObject({
        replayed: true,
        reference: { jobId: submitted.job.id },
      });
      const answer = { key: "human-confirmed", decision: "approve" } as const;
      const mcpEnv = {
        CONDUCTOR_STATE_DIR: join(root, "operations"),
        CONDUCTOR_WORKFLOW_SCOPE: "suite",
        CONDUCTOR_WORKFLOW_ROUTE: route.id,
        WORKFLOW_RUNNER_HOME: join(root, "runner"),
        ...(sentinel
          ? {
              CONDUCTOR_SENTINEL_URL: sentinel.url,
              CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
              CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
              CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
              CONDUCTOR_SENTINEL_WORKFLOW_HEARTBEAT_SECONDS: "3",
            }
          : {}),
      };
      const observer = await workflowMcp(mcpEnv);
      expect(
        await observer.callTool({
          name: "submit_workflow",
          arguments: { ...input, key: "unverified-composition" },
        }),
      ).toMatchObject({
        isError: true,
        structuredContent: { code: "definition_unavailable" },
      });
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
        request: null,
        answer: null,
        wait_payload_withheld: true,
      });
      expect(
        (await consumer.control.humanWaits(input.key)).waits[0]?.wait.answer,
      ).toMatchObject({
        ...answer,
        responder: "local-operator",
      });
      const checkJournal = new OperationJournal(mcpEnv.CONDUCTOR_STATE_DIR);
      close.push(() => checkJournal.close());
      const inconsistent = new WorkflowControl({
        scope: "suite",
        humanResponder: "local-operator",
        journal: checkJournal,
        route: {
          id: route.id,
          request: async (message) => {
            const result = await runner.request(message);
            if (message.op !== "answer_human_wait") return result;
            return { ...(result as object), state: "rejected" };
          },
        },
      });
      await expect(
        inconsistent.answerHumanWait(input.key, opened, answer),
      ).rejects.toMatchObject({ code: "owner_conflict" });
      await vi.waitFor(async () => {
        const retained = await consumer.control.continue(
          input.key,
          registration,
        );
        expect(retained).toMatchObject({
          operationId: registered.operationId,
          continuation: {
            id: registered.continuation.id,
            state: "blocked",
            child_id: null,
            error: { code: "definition_retired" },
          },
        });
      });
      if (sentinelPolicy && sentinel) {
        await vi.waitFor(
          async () => {
            expect(
              await sentinelPolicy.inspectRun(String(decisionId)),
            ).toMatchObject({ status: "succeeded" });
          },
          { timeout: 3_000 },
        );
        const invalid = {
          key: "invalid-plan",
          workflow: await fixture("research-explicit"),
          inputs: { task: "Fixture" },
        };
        await expect(consumer.control.submit(invalid)).rejects.toMatchObject({
          code: "missing_binding",
        });
        expect(await consumer.control.lookup(invalid.key)).toMatchObject({
          job: null,
        });
        await expect(consumer.control.submit(invalid)).rejects.toMatchObject({
          code: "cancelled",
        });
        const afterSettlement = await consumer.control.submit(next);
        expect(afterSettlement).toMatchObject({
          reference: { runDecisionId: expect.any(String) },
        });
        const nextDecision = afterSettlement.reference.runDecisionId;
        await vi.waitFor(async () => {
          await consumer.control.lookup(next.key);
          expect(
            await sentinelPolicy.inspectRun(String(nextDecision)),
          ).toMatchObject({
            status: "succeeded",
          });
        });
        const receipt = await fetch(`${sentinel.url}/v1/token-usage`, {
          method: "POST",
          headers: {
            authorization: `Bearer ${sentinel.meter}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({
            schema_version: 1,
            decision_id: decisionId,
            receipt_id: "late-workflow-tokens",
            input_tokens: 3,
            output_tokens: 2,
          }),
        });
        expect(receipt.status).toBe(200);
        const spent = { ...next, key: "blocked-by-daily-usage" };
        await expect(consumer.control.submit(spent)).rejects.toMatchObject({
          code: "policy_denied",
          decision: {
            reason: "budget_usage_exhausted",
            usage_budgets: [{ metric: "tokens", used: "5", limit: "5" }],
          },
        });
        expect(await consumer.control.lookup(spent.key)).toMatchObject({
          job: null,
        });
      }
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
  30_000,
);

async function stop(child: ChildProcess) {
  if (child.exitCode !== null || child.signalCode !== null) return;
  const exited = once(child, "exit");
  child.kill("SIGTERM");
  await exited;
}

async function start(
  home: string,
  env: Record<string, string> = {},
  args: string[] = [],
) {
  if (!binary)
    throw new Error(
      "Set CONDUCTOR_RUNNER_BINARY to run native IPC integration tests",
    );
  const child = spawn(binary, ["--home", home, "serve", ...args], {
    stdio: ["ignore", "ignore", "pipe"],
    env: { ...process.env, ...env },
  });
  let error = "";
  child.stderr?.on("data", (chunk) => {
    error += chunk;
  });
  child.stderr?.on("error", (cause) => {
    error += cause.message;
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

function effectSettings(sentinel: Awaited<ReturnType<typeof startSentinel>>) {
  return {
    RUNNER_SENTINEL_URL: sentinel.url,
    RUNNER_SENTINEL_TOKEN: sentinel.client,
    RUNNER_SENTINEL_PROJECT: "fixture-project",
    RUNNER_SENTINEL_ACTOR: "fixture-actor",
    RUNNER_SENTINEL_SCOPE: "suite",
    RUNNER_SENTINEL_ROUTE: "native-effect-test",
  };
}

const queueBudgetWorkflow = {
  format: "aixand.workflow-graph",
  version: 2,
  context: {},
  groups: { step: ["step"] },
  dependencies: { step: [] },
  workflow: {
    name: "Queue budget fixture",
    ir_version: "0.1",
    inputs: {},
    body: {
      kind: "sequence",
      steps: [
        {
          kind: "operation",
          id: "step",
          operation: { id: "workflow.value", version: "1.0.0" },
          inputs: { value: { kind: "literal", value: "ran" } },
        },
      ],
    },
    outputs: {},
  },
};

function publishWorkflowPolicy(python: string, root: string, document: string) {
  execFileSync(
    python,
    [
      "-c",
      `import json, sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
doc = json.load(sys.stdin)
draft = s.save_draft(doc)
s.publish(doc["id"], expected_generation=draft["draft_generation"])`,
      join(root, "sentinel.sqlite3"),
    ],
    { input: document },
  );
}

test
  .skipIf(!binary || !irCli || !sentinelPython)
  .each(["submit", "budget", "native"])(
  "limits a resolved nested composition before %s dispatch",
  async (owner) => {
    if (!irCli || !sentinelPython)
      throw new Error("Configure Runner, IR and Sentinel.");
    const root = await scratch();
    const sentinel = await startSentinel(root, 100, { jobLimit: 5 });
    functionExit.push(sentinel.close);
    const scope = "suite";
    const directory = join(root, "definitions");
    const definitions = openLocalWorkflowDefinitions({
      directory,
      scope,
      irCliPath: irCli,
    });
    const journal = new OperationJournal(join(root, "journal"));
    close.push(
      () => definitions.close(),
      () => journal.close(),
    );
    const publish = async (name: string) =>
      (
        await definitions.publish({
          definitionId: name === "root" ? "head" : "budget-child",
          source: JSON.stringify({
            name,
            ir_version: "0.1",
            inputs: {},
            body: { kind: "sequence", steps: [] },
            outputs: {},
          }),
        })
      ).reference;
    const head = await publish("root");
    const branch = await publish("branch");
    const leaf = await publish("leaf");
    const mapped = (child: typeof branch, maxItems: number) => ({
      id: "map",
      child,
      arguments: [],
      results: [],
      forEach: {
        collection: { source: "literal" as const, value: ["one"] },
        itemType: { kind: "string" as const },
        parallelism: 2,
        maxItems,
      },
    });
    const prepare = (maxItems: number) =>
      prepareSubworkflows(
        {
          schema: "aixand.workflow-composition/v2",
          root: head,
          definitions: [
            {
              reference: head,
              calls: [
                mapped(branch, maxItems),
                { id: "again", child: branch, arguments: [], results: [] },
              ],
            },
            { reference: branch, calls: [mapped(leaf, 2)] },
            { reference: leaf, calls: [] },
          ],
        },
        definitions,
        localAuthoring(irCli),
      );
    const approved = await prepare(3);
    const excessive = await prepare(4);
    expect(compositionBounds(approved)).toEqual({
      schema_version: 1,
      depth: 3,
      max_items: 3,
      max_parallelism: 2,
      iterations: 11,
      child_runs: 12,
    });
    expect(compositionBounds(excessive)).toMatchObject({
      iterations: 14,
      child_runs: 15,
    });
    const native = owner === "native";
    const operations = native
      ? ["job.run", "runner.subworkflow.admit", "runner.child.run"]
      : [owner === "submit" ? "workflow.submit" : "job.run"];
    for (const operation of operations) {
      const child = operation.startsWith("runner.");
      const doc = execFileSync(
        sentinelPython,
        [
          "-m",
          "sentinel.cli",
          "policy",
          "limit-composition",
          "--operation",
          operation,
          "--project",
          "fixture-project",
          "--depth",
          child ? "2" : "3",
          "--max-items",
          child ? "2" : "4",
          "--max-parallelism",
          "2",
          "--iterations",
          child ? "2" : "14",
          "--child-runs",
          child ? "2" : "12",
        ],
        { encoding: "utf8" },
      );
      publishWorkflowPolicy(sentinelPython, root, doc);
    }
    const runner = await start(join(root, "runner"), {
      RUNNER_WORKFLOW_DEFINITIONS_HOME: directory,
      RUNNER_WORKFLOW_DEFINITIONS_SCOPE: scope,
      ...(native
        ? {
            ...effectSettings(sentinel),
            RUNNER_SENTINEL_ROOT_BUDGETS: "1",
            RUNNER_SENTINEL_CHILD_BUDGETS: "1",
          }
        : {}),
    });
    const policy = new SentinelPolicy({
      url: sentinel.url,
      token: sentinel.client,
      actor: "fixture-actor",
      project: "fixture-project",
    });
    const control = new WorkflowControl({
      scope,
      journal,
      definitions,
      route: { id: "native-effect-test", request: runner.request },
      ...(owner === "submit"
        ? { policy }
        : native
          ? {}
          : { jobBudget: { policy, heartbeatSeconds: 3 } }),
    });
    const over = { key: "too-many", workflow: excessive, inputs: {} };
    if (native) {
      const { job } = await control.submit(over);
      await vi.waitFor(
        async () =>
          expect(
            await runner.request({ op: "result", id: job.id }),
          ).toMatchObject({ error: { code: "policy_denied" } }),
        { timeout: 8000 },
      );
      expect(await runner.request({ op: "list" })).toMatchObject({
        jobs: [{ id: job.id }],
      });
    } else {
      await expect(control.submit(over)).rejects.toMatchObject({
        code: "policy_denied",
      });
      expect(await runner.request({ op: "list" })).toMatchObject({ jobs: [] });
    }
    const { job } = await control.submit({
      key: "at-limit",
      workflow: approved,
      inputs: {},
    });
    await vi.waitFor(
      async () =>
        expect(
          await runner.request({ op: "result", id: job.id }),
        ).toMatchObject({ state: "completed" }),
      { timeout: 15000 },
    );
    const result = (await runner.request({ op: "list" })) as {
      jobs: { state: string }[];
    };
    expect(result.jobs.filter((row) => row.state === "completed")).toHaveLength(
      5,
    );
  },
  60000,
);

async function pinWorkflowInputs(
  root: string,
  operation: string,
  route: string,
  submission: { workflow: object; inputs: object; metadata: object },
  scope = "suite",
  review = false,
  queue?: { priority: number; ordinary: object },
) {
  if (!binary || !sentinelPython)
    throw new Error("Configure Runner and Sentinel.");
  const paths = await Promise.all(
    (["workflow", "inputs", "metadata"] as const).map(async (field) => {
      const path = join(root, `${field}.json`);
      await writeFile(path, JSON.stringify(submission[field]));
      return path;
    }),
  );
  const material = JSON.parse(
    execFileSync(
      binary,
      ["fingerprint", paths[0], "--inputs", paths[1], "--metadata", paths[2]],
      { encoding: "utf8" },
    ),
  );
  expect(material).toEqual({
    schema_version: 1,
    workflow_digest: expect.stringMatching(/^sha256:[0-9a-f]{64}$/),
    inputs_digest: expect.stringMatching(/^sha256:[0-9a-f]{64}$/),
    metadata_digest: expect.stringMatching(/^sha256:[0-9a-f]{64}$/),
  });
  const classes: Record<string, string[]> = {
    internal: [material.inputs_digest],
  };
  if (queue) {
    await writeFile(paths[1], JSON.stringify(queue.ordinary));
    classes.ordinary = [
      JSON.parse(
        execFileSync(binary, ["fingerprint", paths[0], "--inputs", paths[1]], {
          encoding: "utf8",
        }),
      ).inputs_digest,
    ];
  }
  const manifest = {
    schema_version: 1,
    classes,
    destinations: [
      {
        actor_id: "fixture-actor",
        scope,
        route,
        workflow_digest: material.workflow_digest,
        metadata_digest: material.metadata_digest,
        allow: queue ? ["ordinary"] : review ? [] : ["internal"],
        review: review ? ["internal"] : [],
      },
    ],
  };
  const document = execFileSync(
    sentinelPython,
    [
      "-m",
      "sentinel.cli",
      "policy",
      "pin-workflow-inputs",
      "-",
      "--project",
      "fixture-project",
      "--operation",
      operation,
      ...(queue ? ["--review-priority", String(queue.priority)] : []),
    ],
    { input: JSON.stringify(manifest), encoding: "utf8" },
  );
  publishWorkflowPolicy(sentinelPython, root, document);
  return material;
}

function reviewedSubmission() {
  const workflow = structuredClone(queueBudgetWorkflow);
  workflow.workflow.inputs = { text: { type: { kind: "string" } } };
  return {
    key: "classified",
    workflow,
    inputs: { text: "private input" },
    metadata: {
      data_class: "public",
      nested: { "2": "two", "10": "ten", "😀": 0.5, π: "value" },
    },
  };
}

test.skipIf(!binary || !sentinelPython).each(["submit", "budget", "native"])(
  "pins workflow inputs and execution settings at %s admission",
  async (owner) => {
    const root = await scratch();
    const sentinel = await startSentinel(root);
    functionExit.push(sentinel.close);
    const native = owner === "native";
    const submission = reviewedSubmission();
    const route = "native-effect-test";
    await pinWorkflowInputs(
      root,
      owner === "submit" ? "workflow.submit" : "job.run",
      route,
      submission,
    );
    const runner = await start(
      join(root, "runner"),
      native
        ? { ...effectSettings(sentinel), RUNNER_SENTINEL_ROOT_BUDGETS: "1" }
        : {},
    );
    const journal = new OperationJournal(join(root, "operations"));
    close.push(() => journal.close());
    const policy = new SentinelPolicy({
      url: sentinel.url,
      token: sentinel.client,
      project: "fixture-project",
      actor: "fixture-actor",
    });
    const control = new WorkflowControl({
      scope: "suite",
      journal,
      route: { id: route, request: runner.request },
      ...(owner === "submit"
        ? { policy }
        : native
          ? {}
          : { jobBudget: { policy, heartbeatSeconds: 3 } }),
    });
    const changed = structuredClone(submission.workflow);
    changed.workflow.body.steps[0].inputs.value.value = "unreviewed";
    for (const invalid of [
      { ...submission, key: "changed-input", inputs: { text: "different" } },
      { ...submission, key: "changed-plan", workflow: changed },
      {
        ...submission,
        key: "changed-settings",
        metadata: { ...submission.metadata, data_class: "self-approved" },
      },
    ]) {
      if (native) {
        const { job } = await control.submit(invalid);
        await vi.waitFor(
          async () =>
            expect(
              await runner.request({ op: "result", id: job.id }),
            ).toMatchObject({ error: { code: "policy_denied" } }),
          { timeout: 8000 },
        );
      } else {
        await expect(control.submit(invalid)).rejects.toMatchObject({
          code: "policy_denied",
        });
      }
    }
    if (!native)
      expect(await runner.request({ op: "list" })).toMatchObject({ jobs: [] });
    if (owner === "submit") {
      const authorize = policy.authorize.bind(policy);
      vi.spyOn(policy, "authorize").mockImplementationOnce(async (...args) => {
        submission.inputs.text = "changed during check";
        submission.metadata.nested["2"] = "tampered";
        submission.workflow.workflow.body.steps[0].inputs.value.value =
          "tampered";
        return authorize(...args);
      });
    }
    const { job } = await control.submit(submission);
    await vi.waitFor(
      async () =>
        expect(
          await runner.request({ op: "inspect", id: job.id }),
        ).toMatchObject({
          state: "completed",
          submission: {
            inputs: { text: "private input" },
            metadata: { nested: { "2": "two" } },
          },
        }),
      { timeout: 8000 },
    );
  },
  40000,
);

test.skipIf(!binary || !sentinelPython)(
  "pins workflow inputs when Runner replaces a held plan",
  async () => {
    const root = await scratch();
    const sentinel = await startSentinel(root);
    functionExit.push(sentinel.close);
    const route = "fixture-controlled-root";
    const runner = await start(join(root, "runner"), {
      ...effectSettings(sentinel),
      RUNNER_SENTINEL_ROUTE: route,
      RUNNER_SENTINEL_ROOT_BUDGETS: "1",
      RUNNER_SENTINEL_WORKFLOW_CONTROLS: "1",
    });
    const submission = reviewedSubmission();
    const { job } = (await runner.request({ op: "submit", submission })) as {
      job: { id: string };
    };
    await vi.waitFor(
      async () =>
        expect(
          await runner.request({ op: "inspect", id: job.id }),
        ).toMatchObject({ root_budget: { approval_id: expect.any(String) } }),
      { timeout: 5000 },
    );
    const hold = { op: "hold", id: job.id };
    await reviewNativeControl(sentinel, () => runner.request(hold));
    await vi.waitFor(
      async () => {
        expect(await runner.request(hold)).toMatchObject({
          held: true,
          revision: 1,
        });
      },
      { timeout: 5000 },
    );
    const workflow = structuredClone(submission.workflow);
    workflow.workflow.body.steps[0].inputs.value.value = "reviewed edit";
    await pinWorkflowInputs(root, "runner.workflow.amend", route, {
      ...submission,
      workflow,
    });
    const amendment = {
      op: "amend",
      id: job.id,
      expected_revision: 1,
      key: "edit",
      workflow,
    };
    await expect(
      runner.request({
        ...amendment,
        key: "wrong",
        workflow: submission.workflow,
      }),
    ).rejects.toMatchObject({ code: "policy_denied" });
    await expect(runner.request(amendment)).resolves.toMatchObject({
      revision: 2,
    });
  },
  30000,
);

test
  .skipIf(!binary || !sentinelPython)
  .each(["runner.continuation.admit", "runner.child.run"])(
  "pins workflow inputs after inheritance at %s",
  async (operation) => {
    const root = await scratch();
    const sentinel = await startSentinel(root);
    functionExit.push(sentinel.close);
    const scope = "workspace:budget-restart";
    const settings = {
      ...effectSettings(sentinel),
      RUNNER_SENTINEL_SCOPE: scope,
      RUNNER_SENTINEL_CHILD_BUDGETS: "1",
    };
    const runner = await start(join(root, "runner"), settings);
    const parent = await submitQueueBudgetWorkflow(runner, "parent");
    await vi.waitFor(
      async () =>
        expect(
          await runner.request({ op: "inspect", id: parent }),
        ).toMatchObject({ state: "completed" }),
      { timeout: 5000 },
    );
    const target = reviewedSubmission();
    await pinWorkflowInputs(
      root,
      operation,
      settings.RUNNER_SENTINEL_ROUTE,
      {
        ...target,
        metadata: {
          ...target.metadata,
          parent_job_id: parent,
          root_job_id: parent,
        },
      },
      scope,
    );
    for (const valid of [false, true]) {
      const { id } = (await runner.request({
        op: "continue",
        id: parent,
        key: valid ? "reviewed" : "other",
        target: {
          ...target,
          inputs: valid ? target.inputs : { text: "different" },
        },
        input_map: {},
      })) as { id: string };
      await vi.waitFor(
        async () => {
          const { continuations } = (await runner.request({
            op: "continuations",
            id: parent,
          })) as { continuations: { id: string; child_id: string | null }[] };
          const item = continuations.find((entry) => entry.id === id);
          if (!valid && operation === "runner.continuation.admit") {
            expect(item).toMatchObject({
              state: "blocked",
              child_id: null,
              error: { code: "policy_denied" },
            });
          } else {
            expect(item?.child_id).toEqual(expect.any(String));
            expect(
              await runner.request({ op: "inspect", id: item?.child_id }),
            ).toMatchObject(
              valid
                ? { state: "completed" }
                : { error: { code: "policy_denied" } },
            );
          }
        },
        { timeout: 7000 },
      );
    }
  },
  30000,
);

test.skipIf(!binary || !sentinelPython)(
  "pins workflow inputs through independent review and exact replay",
  async () => {
    const root = await scratch();
    const sentinel = await startSentinel(root);
    functionExit.push(sentinel.close);
    const submission = reviewedSubmission();
    const material = await pinWorkflowInputs(
      root,
      "workflow.submit",
      "reviewed-route",
      submission,
      "suite",
      true,
    );
    const runner = await start(join(root, "runner"));
    const journal = new OperationJournal(join(root, "operations"));
    close.push(() => journal.close());
    const control = (approvalId?: string) =>
      new WorkflowControl({
        scope: "suite",
        journal,
        route: { id: "reviewed-route", request: runner.request },
        policy: new SentinelPolicy({
          url: sentinel.url,
          token: sentinel.client,
          project: "fixture-project",
          actor: "fixture-actor",
          ...(approvalId
            ? { approval: { operationKey: submission.key, approvalId } }
            : {}),
        }),
      });
    const pending = await control()
      .submit(submission)
      .catch((error: unknown) => error);
    expect(pending).toMatchObject({
      code: "policy_approval_required",
      decision: { approval_id: expect.any(String) },
    });
    const approval =
      (pending as SentinelPolicyError).decision?.approval_id ?? "";
    const url = `${sentinel.url}/v1/approvals/${approval}`;
    const headers = {
      authorization: `Bearer ${sentinel.operator}`,
      "content-type": "application/json",
    };
    const review = await (await fetch(url, { headers })).json();
    expect(review.request.context).toEqual({
      workflow_material: material,
      composition_bounds: {
        schema_version: 1,
        depth: 0,
        max_items: 0,
        max_parallelism: 0,
        iterations: 0,
        child_runs: 0,
      },
      owner_route: "reviewed-route",
      conductor_scope: "suite",
    });
    expect(JSON.stringify(review)).not.toContain(submission.inputs.text);
    expect(
      (
        await fetch(`${url}/review`, {
          method: "POST",
          headers,
          body: JSON.stringify({ resolution: "approved" }),
        })
      ).status,
    ).toBe(200);
    const approved = control(approval);
    await expect(
      approved.submit({ ...submission, inputs: { text: "other" } }),
    ).rejects.toMatchObject({ code: "conflict" });
    expect(await runner.request({ op: "list" })).toMatchObject({ jobs: [] });
    const accepted = await approved.submit(submission);
    expect((await control().submit(submission)).job.id).toBe(accepted.job.id);
    expect(await runner.request({ op: "list" })).toMatchObject({
      jobs: [{ id: accepted.job.id }],
    });
  },
  30000,
);

test.skipIf(!binary || !sentinelPython)(
  "admits independently approved priority inputs ahead of an older ready workflow",
  async () => {
    if (!sentinelPython) throw new Error("Configure Sentinel.");
    const root = await scratch();
    const now = new Date().toISOString();
    const sentinel = await startSentinel(root, 100, {
      jobLimit: 1,
      jobQueue: { limit: 4, timeout: 120 },
      clock: { before: now, after: now, marker: join(root, "unused") },
    });
    functionExit.push(sentinel.close);
    const post = async (
      path: string,
      body: object,
      token = sentinel.client,
    ) => {
      const response = await fetch(`${sentinel.url}/v1/${path}`, {
        method: "POST",
        headers: {
          authorization: `Bearer ${token}`,
          "content-type": "application/json",
        },
        body: JSON.stringify(body),
      });
      const result = await response.json();
      expect(response.status, JSON.stringify(result)).toBe(200);
      return result;
    };
    const held = await post("evaluate", {
      evaluation_key: "hold-capacity",
      start_timeout_seconds: 120,
      request: {
        schema_version: 1,
        operation: "job.run",
        resource_id: "occupy",
        context: { conductor_operation: "workflow.submit" },
      },
    });
    expect(held.started).toBe(true);
    const settings = {
      ...effectSettings(sentinel),
      RUNNER_SENTINEL_ROOT_BUDGETS: "1",
    };
    const target = reviewedSubmission();
    const ordinary = {
      ...target,
      key: "ordinary",
      inputs: { text: "ordinary" },
    };
    await pinWorkflowInputs(
      root,
      "job.run",
      settings.RUNNER_SENTINEL_ROUTE,
      target,
      "suite",
      true,
      { priority: 3, ordinary: ordinary.inputs },
    );
    const older = await start(join(root, "ordinary"), settings);
    const expedited = await start(join(root, "expedited"), settings);
    const queue = async (
      owner: typeof older,
      submission: typeof target,
      review: boolean,
    ) => {
      const { job } = (await owner.request({ op: "submit", submission })) as {
        job: { id: string };
      };
      return vi.waitFor(
        async () => {
          const state = (await owner.request({
            op: "inspect",
            id: job.id,
          })) as { root_budget: { queue_id: string; approval_id: string } };
          expect(state).toMatchObject({
            state: "queued",
            root_budget: {
              queue_id: expect.any(String),
              ...(review ? { approval_id: expect.any(String) } : {}),
            },
          });
          return { job: job.id, ...state.root_budget };
        },
        { timeout: 12000 },
      );
    };
    const regular = await queue(older, ordinary, false);
    const urgent = await queue(expedited, target, true);
    await post(
      `approvals/${urgent.approval_id}/review`,
      { resolution: "approved" },
      sentinel.operator,
    );
    const db = join(root, "sentinel.sqlite3");
    await vi.waitFor(
      () => {
        const ready = JSON.parse(
          execFileSync(
            sentinelPython,
            [
              "-c",
              `import sqlite3,sys
with sqlite3.connect(sys.argv[1]) as db:
    print(db.execute("SELECT ready_budget FROM job_queue_entries WHERE id=?", (sys.argv[2],)).fetchone()[0] or "null")`,
              db,
              urgent.queue_id,
            ],
            { encoding: "utf8" },
          ),
        );
        expect(ready).toMatchObject({
          approval_id: urgent.approval_id,
          reviewed_priority: 3,
        });
      },
      { timeout: 12000, interval: 250 },
    );
    await post("events", {
      schema_version: 1,
      event_id: "release",
      decision_id: held.decision_id,
      kind: "succeeded",
      sequence: 2,
    });
    await vi.waitFor(
      async () => {
        for (const [owner, id] of [
          [older, regular.job],
          [expedited, urgent.job],
        ] as const) {
          expect(await owner.request({ op: "inspect", id })).toMatchObject({
            state: "completed",
          });
        }
      },
      { timeout: 15000 },
    );
    const admitted = JSON.parse(
      execFileSync(
        sentinelPython,
        [
          "-c",
          `import json, sys
from sentinel import Sentinel
print(json.dumps([e["reference"] for e in reversed(Sentinel(sys.argv[1]).audit(limit=100)) if e["kind"]=="job_queue_admitted"]))`,
          db,
        ],
        { encoding: "utf8" },
      ),
    );
    expect(admitted.slice(-2)).toEqual([urgent.queue_id, regular.queue_id]);
  },
  60000,
);

async function submitQueueBudgetWorkflow(
  runner: Awaited<ReturnType<typeof start>>,
  key: string,
) {
  const receipt = (await runner.request({
    op: "submit",
    submission: {
      key,
      workflow: queueBudgetWorkflow,
      inputs: {},
      metadata: {},
    },
  })) as { job: { id: string } };
  return receipt.job.id;
}

test.skipIf(!binary || !sentinelPython).each(["Conductor", "Runner"])(
  "bounds clock rollback and fresh heartbeats for a %s owned workflow",
  async (authority) => {
    if (!sentinelPython) throw new Error("Configure Sentinel.");
    const root = await scratch();
    const marker = join(root, "clock-rollback");
    const sentinel = await startSentinel(root, undefined, {
      clockGuardMarker: marker,
      jobLimit: 1,
    });
    functionExit.push(sentinel.close);
    const scope = "workspace:guarded-clock";
    const effects = join(root, "clock-effects.sock");
    let starts = 0;
    await effectOwner(effects, ({ op, args }) => {
      if (op === "start") starts++;
      return {
        ok: true,
        data:
          op === "start" || op === "inspect"
            ? { state: "running" }
            : {
                valid: true,
                ...workflowStopReceipt(op, args),
              },
      };
    });
    const native = authority === "Runner";
    const runner = await start(
      join(root, "runner"),
      native
        ? {
            ...effectSettings(sentinel),
            RUNNER_SENTINEL_SCOPE: scope,
            RUNNER_SENTINEL_ROOT_BUDGETS: "1",
          }
        : {},
      ["--effect-host", effects],
    );
    const policy = new SentinelPolicy({
      url: sentinel.url,
      token: sentinel.client,
      project: "fixture-project",
      actor: "fixture-actor",
    });
    const journal = new OperationJournal(join(root, "operations"));
    close.push(() => journal.close());
    const control = new WorkflowControl({
      journal,
      scope,
      route: {
        id: "runner",
        request: runner.request,
        preserveSubmissionKeys: native,
      },
      jobBudget: { policy, heartbeatSeconds: 3 },
    });
    const submission = {
      key: "guarded-clock",
      workflow: {
        format: "aixand.chat-workflow",
        version: 2,
        name: "Clock guard",
        profile: "work",
        project_id: "00000000-0000-4000-8000-000000000020",
        origin_chat_id: "00000000-0000-4000-8000-000000000010",
        steps: [{ id: "work", title: "Work", instruction: "Wait." }],
        delivery_step: "work",
      },
    };
    await writeFile(marker, "rewind");
    const reply = await fetch(`${sentinel.url}/v1/approvals`, {
      headers: { authorization: `Bearer ${sentinel.operator}` },
    });
    expect(reply.status).toBe(503);
    expect(await reply.json()).toMatchObject({ code: "clock_unsafe" });
    if (!native)
      await expect(control.submit(submission)).rejects.toMatchObject({
        code: "policy_unavailable",
      });
    const pending = native
      ? ((await runner.request({ op: "submit", submission })) as {
          job: { id: string };
        })
      : undefined;
    await vi.waitFor(
      async () => {
        expect(await readFile(`${marker}.refused`, "utf8")).toMatch(
          /^\/v1\/(evaluate|workflow-admissions\/)/,
        );
      },
      { timeout: 8000 },
    );
    expect(starts).toBe(0);
    await rm(marker);
    if (!native) {
      const quota = (offset: number) =>
        policy.authorize({
          operation: "conversation.start",
          operationKey: "clock-check",
          scope,
          route: "runner",
          target: "test-environment",
          intentDigest: "a".repeat(64),
          context: {
            model: "standard",
            quota_state: "available",
            quota_observed_at: Date.now() / 1000 + offset,
          },
        });
      await expect(quota(-65)).rejects.toMatchObject({
        code: "policy_denied",
        decision: { reason: "quota_observation_expired" },
      });
      await expect(quota(30)).rejects.toMatchObject({
        code: "policy_denied",
        decision: { reason: "quota_observation_future" },
      });
      expect(await quota(0)).toEqual(expect.any(String));
    }
    const accepted = pending ?? (await control.submit(submission));
    await vi.waitFor(() => expect(starts).toBe(1), { timeout: 12000 });
    const run = await vi.waitFor(
      async () => {
        const decision = native
          ? (
              (await runner.request({
                op: "inspect_workflow_budget_job",
                id: accepted.job.id,
              })) as { decision_id: string }
            ).decision_id
          : (await control.lookup(submission.key))?.reference.runDecisionId;
        if (!decision) throw new Error("Waiting for job admission");
        return decision;
      },
      { timeout: 6000 },
    );
    expect(await policy.inspectRun(run)).toMatchObject({
      heartbeat_time_required: true,
      status: "running",
    });
    await vi.waitFor(
      async () => {
        if (!native) await control.reconcileJobBudgets();
        expect((await policy.inspectRun(run))?.last_sequence).toBeGreaterThan(
          1,
        );
      },
      { timeout: 26000, interval: 300 },
    );
    const history = JSON.parse(
      execFileSync(
        sentinelPython,
        [
          "-c",
          "from sentinel import Sentinel; import json,sys;print(json.dumps(Sentinel(sys.argv[1]).list_events(sys.argv[2])))",
          join(root, "sentinel.sqlite3"),
          run,
        ],
        { encoding: "utf8" },
      ),
    );
    expect(history[0]).toMatchObject({
      kind: "heartbeat",
      observed_at_ms: expect.any(Number),
    });
    expect(
      history.filter((e: { kind: string }) => e.kind === "started"),
    ).toHaveLength(1);
    expect(starts).toBe(1);
  },
  60000,
);

test.skipIf(!binary || !sentinelPython)(
  "restricts registered service identities through Conductor and native Runner settlement",
  async () => {
    if (!sentinelPython) throw new Error("Configure the Sentinel fixture.");
    const root = await scratch();
    const sentinel = await startSentinel(root);
    functionExit.push(sentinel.close);
    const db = join(root, "sentinel.sqlite3");
    const project = "fixture-project";
    const service = (
      actor: string,
      grant:
        | {
            role: "client" | "operator";
            api_operations: string[];
            owners: { scope: string; route: string; operations: string[] }[];
          }
        | {
            role: "meter";
            api_operations: string[];
            report_for: string[];
            owners?: { scope: string; route: string; operations: string[] }[];
            token_sources?: string[];
            cost_sources?: string[];
          },
    ) => {
      const spec = {
        schema_version: 1,
        project_id: project,
        service_id: actor,
        actor_id: actor,
        ...grant,
      };
      return execFileSync(
        sentinelPython,
        [
          "-c",
          `from sentinel import Sentinel
import json, sys
s = Sentinel(sys.argv[1])
spec = json.load(sys.stdin)
s.register_service(spec, operator_id="admin")
print(s.issue_credential(spec["project_id"], spec["actor_id"], spec["role"], service_id=spec["service_id"])["token"])`,
          db,
        ],
        { input: JSON.stringify(spec), encoding: "utf8" },
      ).trim();
    };
    const submitToken = service("submitter", {
      role: "client",
      api_operations: ["evaluate"],
      owners: [
        { scope: "suite", route: "runner", operations: ["workflow.submit"] },
      ],
    });
    const runnerToken = service("executor", {
      role: "client",
      api_operations: [
        "evaluate",
        "evaluateRunnerBudgetAdmission",
        "ingestEvent",
        "checkRunDispatchBudget",
        "showRun",
      ],
      owners: [
        {
          scope: "suite",
          route: "native-effect-test",
          operations: ["job.run"],
        },
        { scope: "suite", route: "other-executor", operations: ["job.run"] },
      ],
    });
    const reviewer = (route: string) =>
      service(`review-${route}`, {
        role: "operator",
        api_operations: ["listApprovals", "getApproval", "reviewApproval"],
        owners: [{ scope: "suite", route, operations: ["workflow.submit"] }],
      });
    const release = reviewer("runner");
    const other = reviewer("other");
    execFileSync(sentinelPython, [
      "-c",
      `from sentinel import Sentinel
import sys
s = Sentinel(sys.argv[1])
draft = s.save_draft(dict(schema_version=1, id="registered-reviews",
    scope=dict(type="project", id="fixture-project"), operation="workflow.submit",
    rules=[dict(id="operator", effect="REQUIRE_APPROVAL", independent_reviewer=True,
        reason="Review this submission at its registered route.",
        when=dict(field="actor_id", op="eq", value="submitter"))]))
s.publish("registered-reviews", expected_generation=draft["draft_generation"])`,
      db,
    ]);
    const reporter = (owner: string, route?: string, name = `${owner}-meter`) =>
      service(name, {
        role: "meter",
        api_operations: [
          "recordTokenUsage",
          "recordTokenCheckpoint",
          "recordCost",
          "correctCost",
        ],
        report_for: [owner],
        ...(route && {
          owners: [{ scope: "suite", route, operations: ["job.run"] }],
        }),
        token_sources: ["run_receipt"],
        cost_sources: ["provider_charge"],
      });
    const workflowMeter = reporter("executor", "native-effect-test");
    const otherRouteMeter = reporter(
      "executor",
      "other-executor",
      "paired-meter",
    );
    const submitMeter = reporter("submitter");
    const costAdmin = (...args: string[]) =>
      execFileSync(sentinelPython, [
        "-m",
        "sentinel.cli",
        "--db",
        db,
        "budget",
        "cost",
        ...args,
      ]);
    costAdmin("set", project, "--currency", "USD");
    costAdmin(
      "meter",
      project,
      "--meter",
      "executor-meter",
      "--provider",
      "fixture",
      "--account-id",
      "test-account",
      "--reason",
      "Only verified provider charges.",
    );
    const administer = (...args: string[]) => {
      execFileSync(sentinelPython, [
        "-m",
        "sentinel.cli",
        "--db",
        db,
        "service",
        ...args,
        "--project",
        project,
        "--operator",
        "admin",
      ]);
    };
    administer("require");
    const runner = await start(join(root, "registered"), {
      ...effectSettings(sentinel),
      RUNNER_SENTINEL_ACTOR: "executor",
      RUNNER_SENTINEL_TOKEN: runnerToken,
      RUNNER_SENTINEL_ROOT_BUDGETS: "1",
    });
    const policy = (approvalId?: string) =>
      openSentinelPolicy({
        CONDUCTOR_SENTINEL_URL: sentinel.url,
        CONDUCTOR_SENTINEL_TOKEN: submitToken,
        CONDUCTOR_SENTINEL_PROJECT: project,
        CONDUCTOR_SENTINEL_ACTOR: "submitter",
        CONDUCTOR_SENTINEL_MODE: "enforce",
        ...(approvalId && {
          CONDUCTOR_SENTINEL_APPROVAL_ID: approvalId,
          CONDUCTOR_SENTINEL_APPROVAL_OPERATION: input.key,
        }),
      });
    const control = (route: string, approvalId?: string) => {
      const host = openLocalWorkflowControl({
        scope: "suite",
        directory: join(root, "operations", route),
        policy: policy(approvalId),
        route: { id: route, socket: runner.socket },
      });
      close.push(host.close);
      return host.control;
    };
    const input = {
      key: "registered-workflow",
      workflow: queueBudgetWorkflow,
      inputs: {},
    };
    await expect(control("other").submit(input)).rejects.toMatchObject({
      code: "policy_denied",
    });
    expect(await runner.request({ op: "list" })).toMatchObject({ jobs: [] });
    const held = await control("runner")
      .submit(input)
      .catch((error) => error);
    expect(held).toMatchObject({
      code: "policy_approval_required",
      decision: { approval_id: expect.any(String) },
    });
    const reviewId = held.decision.approval_id;
    const reviews = (token: string, suffix = "", resolve = false) =>
      fetch(`${sentinel.url}/v1/approvals${suffix}`, {
        headers: {
          authorization: `Bearer ${token}`,
          "content-type": "application/json",
        },
        method: resolve ? "POST" : "GET",
        body: resolve ? JSON.stringify({ resolution: "approved" }) : undefined,
      });
    expect(await (await reviews(other)).json()).toEqual([]);
    expect((await reviews(other, `/${reviewId}`)).status).toBe(404);
    expect((await reviews(other, `/${reviewId}/review`, true)).status).toBe(
      404,
    );
    expect(await runner.request({ op: "list" })).toMatchObject({ jobs: [] });
    expect(await (await reviews(release, "?limit=1")).json()).toMatchObject([
      { approval_id: reviewId, status: "pending" },
    ]);
    expect((await reviews(release, `/${reviewId}/review`, true)).status).toBe(
      200,
    );
    const approved = control("runner", reviewId);
    const accepted = await approved.submit(input);
    expect(await (await reviews(release, `/${reviewId}`)).json()).toMatchObject(
      {
        status: "redeemed",
        reviewer_id: "review-runner",
      },
    );
    const id = accepted.job.id;
    const decision = await vi.waitFor(
      async () => {
        const job = (await runner.request({ op: "inspect", id })) as {
          root_budget: { decision_id: string };
        };
        expect(job).toMatchObject({
          state: "completed",
          root_budget: { state: "closed", decision_id: expect.any(String) },
        });
        return job.root_budget.decision_id;
      },
      { timeout: 12000 },
    );
    const run = (token: string) =>
      fetch(`${sentinel.url}/v1/runs/${decision}`, {
        headers: { authorization: `Bearer ${token}` },
      });
    expect(await (await run(runnerToken)).json()).toMatchObject({
      status: "succeeded",
    });
    expect((await run(submitToken)).status).toBe(403);
    expect((await run(sentinel.client)).status).toBe(401);
    const report = (token: string) =>
      fetch(`${sentinel.url}/v1/token-usage`, {
        method: "POST",
        headers: {
          authorization: `Bearer ${token}`,
          "content-type": "application/json",
        },
        body: JSON.stringify({
          schema_version: 1,
          decision_id: decision,
          receipt_id: "native-final",
          input_tokens: 14,
          output_tokens: 8,
        }),
      });
    expect((await report(submitMeter)).status).toBe(403);
    expect((await report(otherRouteMeter)).status).toBe(403);
    const receipt = await (await report(workflowMeter)).json();
    expect(receipt).toMatchObject({
      decision_id: decision,
      reporter_id: "executor-meter",
      input_tokens: 14,
      output_tokens: 8,
    });
    expect(await (await report(workflowMeter)).json()).toEqual(receipt);
    const charge = {
      schema_version: 1,
      receipt_id: "provider-invoice",
      decision_id: decision,
      amount: "0.04",
      currency: "USD",
    };
    const invoice = {
      ...charge,
      provider_charge: {
        provider: "fixture",
        account_id: "test-account",
        charge_id: "charge-one",
      },
    };
    const submitUsage = async (path: string, body: object, status: number) => {
      const response = await fetch(`${sentinel.url}/v1/${path}`, {
        method: "POST",
        headers: {
          authorization: `Bearer ${workflowMeter}`,
          "content-type": "application/json",
        },
        body: JSON.stringify(body),
      });
      const result = await response.json();
      expect(response.status, JSON.stringify(result)).toBe(status);
      return result;
    };
    await submitUsage(
      "token-usage/checkpoints",
      {
        schema_version: 1,
        decision_id: decision,
        sequence: 1,
        source_id: id,
        input_tokens: 14,
        output_tokens: 8,
      },
      403,
    );
    await submitUsage("cost-usage", charge, 403);
    await submitUsage(
      "cost-usage",
      { ...invoice, workflow_source_id: id },
      403,
    );
    await submitUsage(
      "cost-usage",
      {
        ...charge,
        provider_charge: {
          ...invoice.provider_charge,
          account_id: "other-account",
        },
      },
      409,
    );
    const billed = await submitUsage("cost-usage", invoice, 200);
    expect(billed).toMatchObject({
      decision_id: decision,
      amount: "0.04",
      reporter_id: "executor-meter",
    });
    expect(await submitUsage("cost-usage", invoice, 200)).toEqual(billed);
    await submitUsage(
      "cost-usage/corrections",
      {
        ...charge,
        amount: "0.03",
        correction_id: "credit",
        expected_revision: 0,
        source_ref: "credit-one",
        reason: "Apply the verified credit.",
      },
      200,
    );
    expect(await approved.submit(input)).toMatchObject({
      replayed: true,
      job: { id },
    });
    administer("retire", "submitter");
    await expect(
      approved.submit({ ...input, key: "after-retirement" }),
    ).rejects.toMatchObject({
      code: "policy_unavailable",
    });
    expect(await runner.request({ op: "list" })).toMatchObject({
      jobs: [{ id }],
    });
  },
  30_000,
);

test.skipIf(!binary || !sentinelPython)(
  "keeps one queued native Runner budget through scheduled credential rotation",
  async () => {
    const root = await scratch();
    const marker = join(root, "switch");
    const sentinel = await startSentinel(root, undefined, {
      jobQueue: { limit: 1, timeout: 60 },
      clock: {
        before: "2031-01-01T12:00:00Z",
        after: "2031-01-01T12:00:01Z",
        marker,
        rotateClient: true,
      },
    });
    functionExit.push(sentinel.close);
    const next = sentinel.nextClient;
    if (!next) throw new Error("Missing replacement");
    const api = async (token: string, path: string, body?: object) => {
      const response = await fetch(`${sentinel.url}/v1/${path}`, {
        method: body ? "POST" : "GET",
        headers: {
          authorization: `Bearer ${token}`,
          "content-type": "application/json",
        },
        body: body ? JSON.stringify(body) : undefined,
      });
      const result = await response.json();
      expect(response.status, JSON.stringify(result)).toBe(200);
      return result;
    };
    const holder = await api(sentinel.client, "evaluate", {
      request: {
        schema_version: 1,
        operation: "job.run",
        resource_id: "occupied",
        context: { conductor_operation: "workflow.submit" },
      },
      evaluation_key: "occupy-the-slot",
      start_timeout_seconds: 30,
    });
    expect(holder.started).toBe(true);
    const home = join(root, "runner");
    const settings = {
      ...effectSettings(sentinel),
      RUNNER_SENTINEL_ROOT_BUDGETS: "1",
      RUNNER_SENTINEL_NEXT_TOKEN: next,
    };
    const runner = await start(home, settings);
    const id = await submitQueueBudgetWorkflow(runner, "rotating");
    const ticket = await vi.waitFor(
      async () => {
        const job = (await runner.request({ op: "inspect", id })) as {
          root_budget?: { queue_id: string };
        };
        expect(job).toMatchObject({
          state: "queued",
          root_budget: { queue_id: expect.any(String) },
        });
        return job.root_budget?.queue_id;
      },
      { timeout: 12_000 },
    );
    await writeFile(marker, "");
    await api(next, "events", {
      schema_version: 1,
      decision_id: holder.decision_id,
      sequence: 2,
      event_id: "release-the-slot",
      kind: "succeeded",
    });
    const decision = await vi.waitFor(
      async () => {
        const item = await api(next, `job-queue/${ticket}`);
        expect(item).toMatchObject({
          state: "admitted",
          decision_id: expect.any(String),
        });
        expect(await runner.request({ op: "inspect", id })).toMatchObject({
          state: "completed",
        });
        expect(await api(next, `runs/${item.decision_id}`)).toMatchObject({
          status: "succeeded",
        });
        return item.decision_id;
      },
      { timeout: 15_000 },
    );
    await stop(runner.child);
    const reopened = await start(home, {
      ...effectSettings({ ...sentinel, client: next }),
      RUNNER_SENTINEL_ROOT_BUDGETS: "1",
    });
    expect(await submitQueueBudgetWorkflow(reopened, "rotating")).toBe(id);
    expect(await api(next, `job-queue/${ticket}`)).toMatchObject({
      state: "admitted",
      decision_id: decision,
    });
  },
  40_000,
);

test.skipIf(!binary || !sentinelPython)(
  "checks native workflow placement again after Runner replacement and revision changes",
  async () => {
    if (!sentinelPython) throw new Error("Configure the Sentinel fixture.");
    const root = await scratch();
    const sentinel = await startSentinel(root);
    functionExit.push(sentinel.close);
    const platform =
      { darwin: "macos", win32: "windows" }[
        process.platform as "darwin" | "win32"
      ] ?? process.platform;
    const architecture =
      { x64: "x86_64", arm64: "aarch64" }[process.arch as "x64" | "arm64"] ??
      process.arch;
    const policy = {
      schema_version: 1,
      id: "runner-workflow-placement",
      operation: "runner.workflow.place",
      scope: { type: "project", id: "fixture-project" },
      rules: [
        {
          id: "exact-installation",
          effect: "REQUIRE_APPROVAL",
          independent_reviewer: true,
          reason: "Review the exact Runner installation and plan revision.",
          when: {
            all: [
              { field: "actor_id", op: "eq", value: "fixture-actor" },
              {
                field: "context.owner_route",
                op: "eq",
                value: "native-effect-test",
              },
              { field: "context.runner_platform", op: "eq", value: platform },
              {
                field: "context.runner_architecture",
                op: "eq",
                value: architecture,
              },
              ...[
                "runner_home",
                "runner_home_digest",
                "runner_version",
                "engine_digest",
                "workflow_digest",
                "submission_digest",
              ].map((name) => ({
                field: `context.${name}`,
                op: "exists",
              })),
              {
                field: "context.runner_placement",
                op: "in",
                value: ["primary", "replacement"],
              },
              { field: "context.plan_revision", op: "in", value: [1, 2] },
            ],
          },
        },
      ],
    };
    const publish = (document: object, generation: number) =>
      promisify(execFile)(sentinelPython, [
        "-c",
        `import json, sys
from sentinel import Sentinel
sentinel = Sentinel(sys.argv[1])
policy = json.loads(sys.argv[2])
draft = sentinel.save_draft(policy, expected_generation=int(sys.argv[3]))
sentinel.publish(policy["id"], expected_generation=draft["draft_generation"])`,
        join(root, "sentinel.sqlite3"),
        JSON.stringify(document),
        String(generation),
      ]);
    await publish(policy, 0);
    const settings = effectSettings(sentinel);
    const home = join(root, "runner");
    const placed = (placement: string) =>
      start(home, { ...settings, RUNNER_SENTINEL_PLACEMENT: placement });
    const primary = await placed("primary");
    const workflow = structuredClone(queueBudgetWorkflow);
    workflow.workflow.outputs = {
      result: {
        type: { kind: "json" },
        value: { kind: "ref", source: "step", step: "step", output: "value" },
      },
    };
    const submit = async (
      runner: Awaited<ReturnType<typeof start>>,
      key: string,
    ) => {
      const { job } = (await runner.request({
        op: "submit",
        submission: {
          key,
          workflow,
          inputs: {},
          metadata: { runner_placement: "primary", runner_platform: platform },
        },
      })) as { job: { id: string } };
      return job.id;
    };
    const id = await submit(primary, "placement-replacement");
    const events = async (
      runner: Awaited<ReturnType<typeof start>>,
      jobId = id,
    ) =>
      (
        (await runner.request({
          op: "events",
          id: jobId,
          after: 0,
          limit: 100,
        })) as {
          events: {
            kind: string;
            data: {
              approval_id?: string;
              operation?: string;
              runner_placement?: string;
              plan_revision?: number;
            };
          }[];
        }
      ).events;
    const approval = (
      runner: Awaited<ReturnType<typeof start>>,
      placement: string,
      revision: number,
      jobId = id,
      exclude?: string,
    ) =>
      vi.waitFor(
        async () => {
          const pending = (await events(runner, jobId)).find(
            ({ kind, data }) =>
              kind === "policy_approval_required" &&
              data.operation === "runner.workflow.place" &&
              data.runner_placement === placement &&
              data.plan_revision === revision &&
              data.approval_id !== exclude,
          );
          const id = pending?.data.approval_id;
          if (!id)
            throw new Error(
              `Missing placement review for ${placement} revision ${revision}`,
            );
          return id;
        },
        { timeout: 5_000 },
      );
    const approve = async (id: string) => {
      const response = await fetch(
        `${sentinel.url}/v1/approvals/${id}/review`,
        {
          method: "POST",
          headers: {
            authorization: `Bearer ${sentinel.operator}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({ resolution: "approved" }),
        },
      );
      expect(response.status).toBe(200);
    };
    const originalApproval = await approval(primary, "primary", 1);
    expect((await events(primary)).some(({ kind }) => kind === "ir")).toBe(
      false,
    );
    await stop(primary.child);
    await expect(start(home, settings)).rejects.toThrow(
      /requires its configured Sentinel admission identity/u,
    );

    const replacement = await placed("replacement");
    const replacementApproval = await approval(replacement, "replacement", 1);
    expect(replacementApproval).not.toBe(originalApproval);
    await expect(
      replacement.request({ op: "hold", id }),
    ).resolves.toMatchObject({
      revision: 1,
      held: true,
    });
    await approve(originalApproval);
    const amended = structuredClone(workflow);
    amended.workflow.body.steps[0].inputs.value.value = "revised";
    const amendment = {
      op: "amend",
      id,
      key: "revised-placement",
      expected_revision: 1,
      workflow: amended,
    };
    await expect(replacement.request(amendment)).rejects.toMatchObject({
      code: "policy_approval_required",
    });
    const revisionApproval = await approval(replacement, "replacement", 2);
    expect(revisionApproval).not.toBe(replacementApproval);
    const competing = structuredClone(amended);
    competing.workflow.body.steps[0].inputs.value.value = "competing revision";
    const alternative = {
      ...amendment,
      key: "competing-placement",
      workflow: competing,
    };
    await expect(replacement.request(alternative)).rejects.toMatchObject({
      code: "policy_approval_required",
    });
    const competingApproval = await approval(
      replacement,
      "replacement",
      2,
      id,
      revisionApproval,
    );
    await approve(competingApproval);
    expect((await events(replacement)).some(({ kind }) => kind === "ir")).toBe(
      false,
    );
    await approve(revisionApproval);
    await vi.waitFor(
      async () => {
        expect(await replacement.request(amendment)).toMatchObject({
          revision: 2,
        });
      },
      { timeout: 5_000 },
    );
    const reviewUrl = `${sentinel.url}/v1/approvals/${competingApproval}`;
    await vi.waitFor(
      async () => {
        const response = await fetch(reviewUrl, {
          headers: { authorization: `Bearer ${sentinel.operator}` },
        });
        expect(await response.json()).toMatchObject({ status: "superseded" });
      },
      { timeout: 5_000 },
    );
    await expect(replacement.request(alternative)).rejects.toMatchObject({
      code: "revision_conflict",
    });
    await expect(
      replacement.request({ ...alternative, key: "stale-new-candidate" }),
    ).rejects.toMatchObject({ code: "revision_conflict" });
    expect((await events(replacement)).some(({ kind }) => kind === "ir")).toBe(
      false,
    );
    await expect(
      replacement.request({ op: "release", id }),
    ).resolves.toMatchObject({
      revision: 2,
      held: false,
    });
    await vi.waitFor(
      async () => {
        expect(await replacement.request({ op: "result", id })).toMatchObject({
          state: "completed",
          result: { result: "revised" },
        });
      },
      { timeout: 5_000 },
    );
    expect(
      (await events(replacement)).filter(
        ({ kind }) => kind === "policy_placement_authorized",
      ),
    ).toEqual([
      expect.objectContaining({
        data: expect.objectContaining({
          runner_placement: "replacement",
          plan_revision: 2,
        }),
      }),
    ]);

    const refreshed = await submit(replacement, "placement-policy-change");
    await approval(replacement, "replacement", 1, refreshed);
    await publish(
      {
        ...policy,
        rules: [
          {
            id: "allow-qualified-installation",
            effect: "ALLOW",
            reason: "Permit the qualified Runner installation.",
            when: policy.rules[0].when,
          },
        ],
      },
      1,
    );
    await vi.waitFor(
      async () => {
        expect(
          await replacement.request({ op: "result", id: refreshed }),
        ).toMatchObject({ state: "completed", result: { result: "ran" } });
      },
      { timeout: 5_000 },
    );
    await stop(replacement.child);

    const forbidden = await placed("forbidden");
    const blocked = await submit(forbidden, "placement-denied");
    await vi.waitFor(
      async () => {
        expect(
          await forbidden.request({ op: "result", id: blocked }),
        ).toMatchObject({ state: "blocked", error: { code: "policy_denied" } });
      },
      { timeout: 5_000 },
    );
  },
  35_000,
);

test.skipIf(!binary || !sentinelPython)(
  "admits an affordable workflow ahead of a queued workflow whose budget fell",
  async () => {
    if (!sentinelPython) throw new Error("Configure the Sentinel fixture.");
    const root = await scratch();
    const now = new Date().toISOString();
    const sentinel = await startSentinel(root, 100, {
      jobLimit: 1,
      jobQueue: { limit: 4, timeout: 120 },
      clock: {
        before: now,
        after: now,
        marker: join(root, "unused-clock-marker"),
      },
    });
    functionExit.push(sentinel.close);
    const api = async (path: string, body?: object) => {
      const response = await fetch(`${sentinel.url}/v1/${path}`, {
        method: body ? "POST" : "GET",
        headers: {
          authorization: `Bearer ${sentinel.client}`,
          "content-type": "application/json",
        },
        body: body ? JSON.stringify(body) : undefined,
      });
      const result = await response.json();
      expect(response.status, JSON.stringify(result)).toBe(200);
      return result;
    };
    const holder = await api("evaluate", {
      request: {
        schema_version: 1,
        operation: "job.run",
        resource_id: "occupy-the-slot",
        context: { conductor_operation: "workflow.submit" },
        usage_estimate: { tokens: 10 },
      },
      evaluation_key: "occupy-the-slot",
      start_timeout_seconds: 120,
    });
    expect(holder).toMatchObject({ effect: "ALLOW", started: true });
    const settings = (tokens: number) => ({
      ...effectSettings(sentinel),
      RUNNER_SENTINEL_ROOT_BUDGETS: "1",
      RUNNER_SENTINEL_ROOT_USAGE_ESTIMATE: JSON.stringify({ tokens }),
    });
    const oldHome = join(root, "older");
    const older = await start(oldHome, settings(80));
    const olderId = await submitQueueBudgetWorkflow(older, "older-large");
    let ticket: string | undefined;
    await vi.waitFor(
      async () => {
        const job = (await older.request({ op: "inspect", id: olderId })) as {
          state: string;
          root_budget?: { queue_id?: string };
        };
        if (job.state === "blocked") {
          throw new Error(
            JSON.stringify(await older.request({ op: "result", id: olderId })),
          );
        }
        expect(job).toMatchObject({
          state: "queued",
          root_budget: { queue_id: expect.any(String) },
        });
        ticket = job.root_budget?.queue_id;
      },
      { timeout: 12_000 },
    );
    await stop(older.child);
    if (!ticket)
      throw new Error("The older Runner did not retain its budget ticket.");
    const setLimit = (limit: string) =>
      execFileSync(sentinelPython, [
        "-m",
        "sentinel.cli",
        "--db",
        join(root, "sentinel.sqlite3"),
        "budget",
        "tokens",
        "set",
        "fixture-project",
        "--tokens",
        limit,
      ]);
    setLimit("50");
    await api("events", {
      schema_version: 1,
      decision_id: holder.decision_id,
      event_id: "release-slot",
      sequence: 2,
      kind: "succeeded",
    });
    const newer = await start(join(root, "newer"), settings(20));
    const newerId = await submitQueueBudgetWorkflow(newer, "newer-small");
    await vi.waitFor(
      async () =>
        expect(
          await newer.request({ op: "inspect", id: newerId }),
        ).toMatchObject({ state: "completed" }),
      { timeout: 12_000 },
    );
    expect(await api(`job-queue/${ticket}`)).toEqual({
      id: ticket,
      state: "pending",
    });
    setLimit("100");
    const reopened = await start(oldHome, settings(80));
    await vi.waitFor(
      async () =>
        expect(
          await reopened.request({ op: "inspect", id: olderId }),
        ).toMatchObject({ state: "completed" }),
      { timeout: 12_000 },
    );
    expect(await api(`job-queue/${ticket}`)).toMatchObject({
      id: ticket,
      state: "admitted",
      decision_id: expect.any(String),
    });
  },
  60_000,
);

test.skipIf(!binary || !sentinelPython).each([
  { name: "revoked reviewer approval", change: "credential", approved: true },
  {
    name: "approval under a superseded policy",
    change: "policy",
    approved: true,
  },
  {
    name: "pending approval under a superseded policy",
    change: "policy",
    approved: false,
  },
])(
  "keeps the workflow ticket and replaces its $name",
  async ({ change, approved }) => {
    if (!sentinelPython) throw new Error("Configure the Sentinel fixture.");
    const root = await scratch();
    const db = join(root, "sentinel.sqlite3");
    const now = new Date().toISOString();
    const sentinel = await startSentinel(root, 100, {
      jobLimit: 1,
      jobQueue: { limit: 4, timeout: 120 },
      clock: { before: now, after: now, marker: join(root, "clock-marker") },
    });
    functionExit.push(sentinel.close);
    const api = async (
      path: string,
      body?: object,
      token = sentinel.client,
    ) => {
      const response = await fetch(`${sentinel.url}/v1/${path}`, {
        method: body ? "POST" : "GET",
        headers: {
          authorization: `Bearer ${token}`,
          "content-type": "application/json",
        },
        body: body ? JSON.stringify(body) : undefined,
      });
      const result = await response.json();
      expect(response.status, JSON.stringify(result)).toBe(200);
      return result;
    };
    const holder = await api("evaluate", {
      request: {
        schema_version: 1,
        operation: "job.run",
        resource_id: "hold-for-review",
        context: { conductor_operation: "workflow.submit" },
        usage_estimate: { tokens: 10 },
      },
      evaluation_key: "hold-for-review",
      start_timeout_seconds: 120,
    });
    expect(holder).toMatchObject({ effect: "ALLOW", started: true });
    const settings = {
      ...effectSettings(sentinel),
      RUNNER_SENTINEL_ROOT_BUDGETS: "1",
      RUNNER_SENTINEL_ROOT_USAGE_ESTIMATE: '{"tokens":10}',
    };
    const reviewedSettings = {
      ...settings,
      RUNNER_SENTINEL_ROUTE: "fixture-controlled-root",
    };
    const home = join(root, "reviewed");
    const reviewed = await start(home, reviewedSettings);
    const id = await submitQueueBudgetWorkflow(reviewed, "reviewed-job");
    const review = (approval: string, token: string) =>
      api(`approvals/${approval}/review`, { resolution: "approved" }, token);
    const inspect = async (runner: typeof reviewed) =>
      (await runner.request({ op: "inspect", id })) as {
        state: string;
        root_budget: { approval_id: string; queue_id: string };
      };
    const original = await vi.waitFor(
      async () => {
        const job = await inspect(reviewed);
        expect(job).toMatchObject({
          state: "queued",
          root_budget: {
            approval_id: expect.any(String),
            queue_id: expect.any(String),
          },
        });
        return job.root_budget;
      },
      { timeout: 12_000 },
    );
    if (approved) {
      await review(original.approval_id, sentinel.operator);
      await vi.waitFor(
        () => {
          const ready = execFileSync(
            sentinelPython,
            [
              "-c",
              `import sqlite3, sys
with sqlite3.connect(sys.argv[1]) as db:
    ready = db.execute("SELECT ready_budget FROM job_queue_entries WHERE id = ?", (sys.argv[2],)).fetchone()
    print(ready[0] or "null")`,
              db,
              original.queue_id,
            ],
            { encoding: "utf8" },
          );
          expect(JSON.parse(ready)).toMatchObject({
            approval_id: original.approval_id,
          });
        },
        { timeout: 12_000, interval: 250 },
      );
      await stop(reviewed.child);
    }
    let replacementToken = sentinel.operator;
    if (change === "policy") {
      await reviseWorkflowBudgetReview(root, "review-control-fixture-root");
    } else {
      replacementToken = execFileSync(
        sentinelPython,
        [
          "-c",
          `import sys
from sentinel import Sentinel
sentinel = Sentinel(sys.argv[1])
project, actor = "fixture-project", "fixture-reviewer"
reviewer, = [key for key in sentinel.list_credentials(project_id=project) if key["actor_id"] == actor]
sentinel.revoke_credential(reviewer["id"])
print(sentinel.issue_credential(project, actor, "operator")["token"])`,
          db,
        ],
        { encoding: "utf8" },
      ).trim();
    }
    await api("events", {
      schema_version: 1,
      decision_id: holder.decision_id,
      event_id: "release-review-slot",
      sequence: 2,
      kind: "succeeded",
    });
    const newer = await start(join(root, "newer"), settings);
    const newerId = await submitQueueBudgetWorkflow(newer, "later-job");
    await vi.waitFor(
      async () => {
        expect(
          await newer.request({ op: "inspect", id: newerId }),
        ).toMatchObject({
          state: "completed",
        });
      },
      { timeout: 12_000 },
    );
    expect(await api(`job-queue/${original.queue_id}`)).toEqual({
      id: original.queue_id,
      state: "pending",
    });
    const reopened = approved ? await start(home, reviewedSettings) : reviewed;
    const replacement = await vi.waitFor(
      async () => {
        const job = await inspect(reopened);
        expect(job).toMatchObject({
          state: "queued",
          attempt_id: null,
          root_budget: {
            approval_id: expect.any(String),
            queue_id: original.queue_id,
          },
        });
        expect(job.root_budget.approval_id).not.toBe(original.approval_id);
        return job.root_budget.approval_id;
      },
      { timeout: 12_000 },
    );
    expect(await api(`approvals/${original.approval_id}/status`)).toMatchObject(
      { status: approved ? "approved" : "superseded" },
    );
    await review(replacement, replacementToken);
    await vi.waitFor(
      async () => {
        expect(await inspect(reopened)).toMatchObject({ state: "completed" });
      },
      { timeout: 12_000 },
    );
    expect(await api(`approvals/${replacement}/status`)).toMatchObject({
      status: "redeemed",
    });
    expect(await api(`job-queue/${original.queue_id}`)).toMatchObject({
      state: "admitted",
      decision_id: expect.any(String),
    });
  },
  75_000,
);

test.skipIf(!binary || !sentinelPython).each([
  { resolution: "expiry", reason: "approval_expired", queued: false },
  { resolution: "rejection", reason: "approval_rejected", queued: true },
  { resolution: "supersession", queued: true },
])(
  "reconciles workflow budget review $resolution after reopening Conductor",
  async ({ resolution, reason, queued }) => {
    const root = await scratch();
    const before = Date.now();
    const clockMarker = join(root, "advance-review-clock");
    const sentinel = await startSentinel(root, undefined, {
      jobLimit: 1,
      ...(queued ? { jobQueue: { limit: 1, timeout: 1800 } } : {}),
      clock: {
        before: new Date(before).toISOString(),
        after: new Date(before + 901_000).toISOString(),
        marker: clockMarker,
      },
    });
    functionExit.push(sentinel.close);
    const runner = await start(join(root, "runner"));
    const policy = new SentinelPolicy({
      url: sentinel.url,
      token: sentinel.client,
      project: "fixture-project",
      actor: "fixture-actor",
    });
    const open = (directory: string) =>
      openLocalWorkflowControl({
        scope: "workspace:review-reconciliation",
        directory,
        route: { id: "fixture-controlled-root", socket: runner.socket },
        jobBudget: { policy, heartbeatSeconds: 30 },
      });
    const directory = join(root, "operations");
    const host = open(directory);
    const input = {
      key: "original-job",
      workflow: await fixture("verify"),
      inputs: await fixture("inputs"),
    };
    const pending = async (
      control: typeof host.control,
      submission: typeof input,
    ) => {
      const error = await control
        .submit(submission)
        .catch((cause: unknown) => cause);
      expect(error).toMatchObject({
        code: "policy_approval_required",
        decision: { approval_id: expect.any(String) },
      });
      const decision = (error as SentinelPolicyError).decision;
      if (!decision?.approval_id) throw new Error("Missing approval receipt");
      return { approval: decision.approval_id, ticket: decision.job_queue?.id };
    };
    const review = async (
      approval: string,
      result: "approved" | "rejected",
    ) => {
      const response = await fetch(
        `${sentinel.url}/v1/approvals/${approval}/review`,
        {
          method: "POST",
          headers: {
            authorization: `Bearer ${sentinel.operator}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({ resolution: result }),
        },
      );
      expect(response.status).toBe(200);
    };
    let original: Awaited<ReturnType<typeof pending>>;
    try {
      original = await pending(host.control, input);
    } finally {
      host.close();
    }
    expect(await runner.request({ op: "list" })).toMatchObject({ jobs: [] });
    let acceptedHost = open(directory);
    close.push(() => acceptedHost.close());
    if (resolution === "supersession") {
      expect(original.ticket).toEqual(expect.any(String));
      expect(await pending(acceptedHost.control, input)).toEqual(original);
      await reviseWorkflowBudgetReview(root, "review-control-fixture-root");
      const next = await pending(acceptedHost.control, input);
      expect(next.ticket).toBe(original.ticket);
      expect(next.approval).not.toBe(original.approval);
      expect(await policy.inspectApprovalStatus(original.approval)).toBe(
        "superseded",
      );
      expect(await runner.request({ op: "list" })).toMatchObject({ jobs: [] });
      await review(next.approval, "approved");
      const started = await acceptedHost.control.submit(input);
      expect(await acceptedHost.control.submit(input)).toMatchObject({
        reference: started.reference,
        replayed: true,
      });
      expect(await runner.request({ op: "list" })).toMatchObject({
        jobs: [{ id: started.job.id }],
      });
    } else if (queued) {
      expect(original.ticket).toEqual(expect.any(String));
      await review(original.approval, "rejected");
      expect(
        await policy.inspectJobQueue(String(original.ticket)),
      ).toMatchObject({ state: "withdrawn", reason });
      const later = { ...input, key: "later-job" };
      const newcomer = open(join(root, "later-operations"));
      close.push(newcomer.close);
      const next = await pending(newcomer.control, later);
      expect(next.approval).not.toBe(original.approval);
      await expect(acceptedHost.control.submit(input)).rejects.toMatchObject({
        code: "policy_denied",
        decision: { reason, approval_id: original.approval },
      });
      await review(next.approval, "approved");
      const started = await newcomer.control.submit(later);
      expect(await runner.request({ op: "list" })).toMatchObject({
        jobs: [{ id: started.job.id }],
      });
    } else {
      await writeFile(clockMarker, "expired");
      await expect(acceptedHost.control.submit(input)).rejects.toMatchObject({
        code: "policy_denied",
        decision: { reason, approval_id: original.approval },
      });
      acceptedHost.close();
      acceptedHost = open(directory);
      const next = await pending(acceptedHost.control, input);
      expect(next.approval).not.toBe(original.approval);
      await review(next.approval, "approved");
      const started = await acceptedHost.control.submit(input);
      expect(await acceptedHost.control.submit(input)).toMatchObject({
        reference: started.reference,
        replayed: true,
      });
      expect(await runner.request({ op: "list" })).toMatchObject({
        jobs: [{ id: started.job.id }],
      });
    }
  },
  30_000,
);

test
  .skipIf(!binary || !sentinelPython)
  .each(["before evaluation", "pending review", "lost reservation"] as const)(
  "retires a Conductor-owned workflow budget after cancellation with %s",
  async (scenario) => {
    const root = await scratch();
    const sentinel = await startSentinel(root, undefined, {
      jobLimit: 1,
      ...(scenario === "pending review" && {
        jobQueue: { limit: 2, timeout: 60 },
      }),
    });
    functionExit.push(sentinel.close);
    const runner = await start(join(root, "runner"));
    const policy = new SentinelPolicy({
      url: sentinel.url,
      token: sentinel.client,
      project: "fixture-project",
      actor: "fixture-actor",
    });
    const reopen = () =>
      openLocalWorkflowControl({
        directory: join(root, "operations"),
        scope: "workspace:budget-retirement",
        route: { id: "fixture-controlled-root", socket: runner.socket },
        jobBudget: { policy, heartbeatSeconds: 30 },
      });
    let host = reopen();
    close.unshift(() => host.close());
    const input = {
      key,
      workflow: await fixture("verify"),
      inputs: await fixture("inputs"),
    };
    const reserve = policy.reserveJob.bind(policy);
    const closeBudget = policy.closeWorkflowAdmission.bind(policy);
    let admissionKey: string | undefined;
    let reserved: string | undefined;
    let approval: string | undefined;
    let ticket: string | undefined;
    if (scenario === "before evaluation") {
      const entering = Promise.withResolvers<void>();
      const send = Promise.withResolvers<void>();
      vi.spyOn(policy, "reserveJob").mockImplementationOnce(async (...args) => {
        admissionKey = args[1];
        entering.resolve();
        await send.promise;
        return reserve(...args);
      });
      const submission = host.control
        .submit(input)
        .catch((error: unknown) => error);
      try {
        await entering.promise;
        expect(await host.control.cancel(key)).toMatchObject({ job: null });
      } finally {
        send.resolve();
      }
      expect(await submission).toMatchObject({
        code: "policy_denied",
        decision: { reason: "budget_admission_closed" },
      });
    } else {
      const first = await host.control
        .submit(input)
        .catch((error: unknown) => error);
      expect(first).toMatchObject({ code: "policy_approval_required" });
      if (
        !(first instanceof SentinelPolicyError) ||
        !first.decision?.approval_id
      )
        throw new Error("Expected a workflow budget review.");
      approval = first.decision.approval_id;
      ticket = first.decision.job_queue?.id;
      const review = () =>
        fetch(`${sentinel.url}/v1/approvals/${approval}/review`, {
          method: "POST",
          headers: {
            authorization: `Bearer ${sentinel.operator}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({ resolution: "approved" }),
        });
      if (scenario === "lost reservation") {
        expect((await review()).status).toBe(200);
        vi.spyOn(policy, "reserveJob").mockImplementationOnce(
          async (...args) => {
            reserved = await reserve(...args);
            throw new SentinelPolicyError(
              "policy_unavailable",
              "The fixture lost the reservation reply.",
            );
          },
        );
        await expect(host.control.submit(input)).rejects.toMatchObject({
          code: "policy_unavailable",
        });
        expect(reserved).toEqual(expect.any(String));
      } else {
        expect(ticket).toEqual(expect.any(String));
      }
      const interrupted = vi
        .spyOn(policy, "closeWorkflowAdmission")
        .mockImplementationOnce(async (retainedKey) => {
          admissionKey = retainedKey;
          if (scenario === "lost reservation") await closeBudget(retainedKey);
          throw new SentinelPolicyError(
            "policy_unavailable",
            "The fixture interrupted budget closure.",
          );
        });
      expect(await host.control.cancel(key)).toMatchObject({ job: null });
      expect(interrupted).toHaveBeenCalledOnce();
      interrupted.mockRestore();
      host.close();
      host = reopen();
      await vi.waitFor(async () => {
        expect(await host.control.reconcileJobBudgets()).toMatchObject({
          unobserved: 0,
        });
      });
      const settled = vi.spyOn(policy, "closeWorkflowAdmission");
      await host.control.reconcileJobBudgets();
      expect(settled).not.toHaveBeenCalled();
      settled.mockRestore();
      expect(await policy.inspectApprovalStatus(approval)).toBe(
        reserved ? "redeemed" : "closed",
      );
      if (ticket) {
        expect(await policy.inspectJobQueue(ticket)).toMatchObject({
          state: "withdrawn",
        });
        expect((await review()).status).toBe(409);
      }
    }
    expect(await runner.request({ op: "list" })).toMatchObject({ jobs: [] });
    expect(await host.control.lookup(key)).toMatchObject({
      cancellationRequested: true,
      job: null,
    });
    if (!admissionKey)
      throw new Error("Expected the retained workflow budget key.");
    expect(await closeBudget(admissionKey)).toMatchObject({
      evaluation_key: admissionKey,
      queue_ticket: ticket ?? null,
      decision_id: reserved ?? null,
    });
    if (reserved) {
      expect(await policy.inspectRun(reserved)).toBeUndefined();
      expect(await policy.reportRun(reserved, "started", 1, 30)).toBe(false);
    }
  },
  30_000,
);

test.skipIf(!binary || !sentinelPython)(
  "releases a rejected native Runner review ticket while its owner is offline",
  async () => {
    const root = await scratch();
    const sentinel = await startSentinel(root, undefined, {
      jobLimit: 1,
      jobQueue: { limit: 1, timeout: 120 },
    });
    functionExit.push(sentinel.close);
    const settings = {
      ...effectSettings(sentinel),
      RUNNER_SENTINEL_ROUTE: "fixture-controlled-root",
      RUNNER_SENTINEL_ROOT_BUDGETS: "1",
    };
    const inspect = async (
      runner: Awaited<ReturnType<typeof start>>,
      id: string,
    ) =>
      (await runner.request({ op: "inspect", id })) as {
        state: string;
        root_budget: {
          approval_id: string;
          queue_id: string;
          decision_id: string | null;
        };
      };
    const queuedBudget = (
      runner: Awaited<ReturnType<typeof start>>,
      id: string,
    ) =>
      vi.waitFor(
        async () => {
          const job = await inspect(runner, id);
          expect(job).toMatchObject({
            state: "queued",
            root_budget: {
              approval_id: expect.any(String),
              queue_id: expect.any(String),
            },
          });
          return job.root_budget;
        },
        { timeout: 12_000 },
      );
    const home = join(root, "offline-runner");
    const oldRunner = await start(home, settings);
    const oldId = await submitQueueBudgetWorkflow(
      oldRunner,
      "rejected-offline-job",
    );
    const old = await queuedBudget(oldRunner, oldId);
    await stop(oldRunner.child);
    const reject = await fetch(
      `${sentinel.url}/v1/approvals/${old.approval_id}/review`,
      {
        method: "POST",
        headers: {
          authorization: `Bearer ${sentinel.operator}`,
          "content-type": "application/json",
        },
        body: JSON.stringify({ resolution: "rejected" }),
      },
    );
    expect(reject.status).toBe(200);
    const nextRunner = await start(join(root, "later-runner"), settings);
    const nextId = await submitQueueBudgetWorkflow(
      nextRunner,
      "later-review-job",
    );
    const next = await queuedBudget(nextRunner, nextId);
    expect(next.queue_id).not.toBe(old.queue_id);
    const reopened = await start(home, settings);
    await vi.waitFor(
      async () =>
        expect(await inspect(reopened, oldId)).toMatchObject({
          state: "blocked",
          attempt_id: null,
          root_budget: {
            state: "closed",
            approval_id: old.approval_id,
            queue_id: old.queue_id,
            decision_id: null,
          },
        }),
      { timeout: 12_000 },
    );
    const receipt = await fetch(
      `${sentinel.url}/v1/job-queue/${old.queue_id}`,
      {
        headers: { authorization: `Bearer ${sentinel.client}` },
      },
    );
    expect(receipt.status).toBe(200);
    expect(await receipt.json()).toMatchObject({
      state: "withdrawn",
      reason: "approval_rejected",
    });
  },
  45_000,
);

async function startIncidentChild(
  runner: Awaited<ReturnType<typeof start>>,
  target: Record<string, unknown>,
) {
  const { job: parent } = (await runner.request({
    op: "submit",
    submission: {
      key: "incident-parent",
      workflow: await fixture("verify"),
      inputs: await fixture("inputs"),
      metadata: {},
    },
  })) as { job: { id: string; root_budget?: unknown } };
  expect(parent.root_budget).toBeUndefined();
  await vi.waitFor(async () => {
    expect(
      await runner.request({ op: "inspect", id: parent.id }),
    ).toMatchObject({
      state: "completed",
    });
  });
  const { id } = (await runner.request({
    op: "continue",
    id: parent.id,
    key: "incident-child",
    target: { inputs: {}, metadata: {}, ...target },
    input_map: {},
  })) as { id: string };
  return vi.waitFor(
    async () => {
      const { continuations } = (await runner.request({
        op: "continuations",
        id: parent.id,
      })) as {
        continuations: { id: string; state: string; child_id: string | null }[];
      };
      const continuation = continuations.find((entry) => entry.id === id);
      expect(continuation).toMatchObject({ child_id: expect.any(String) });
      return { id: String(continuation?.child_id) };
    },
    { timeout: 5_000 },
  );
}

test.skipIf(!binary || !irCli || !sentinelPython)(
  "withdraws a continuation budget queue ticket when its pinned revision is retired",
  async () => {
    if (!irCli) throw new Error("Configure the Workflow IR CLI.");
    const root = await scratch();
    const scope = "workspace:budget-restart";
    const sentinel = await startSentinel(root, undefined, {
      jobLimit: 1,
      jobQueue: { limit: 1, timeout: 120 },
    });
    functionExit.push(sentinel.close);
    const policy = new SentinelPolicy({
      url: sentinel.url,
      token: sentinel.client,
      project: "fixture-project",
      actor: "fixture-actor",
    });
    const capacity = await policy.reserveJob(
      {
        scope,
        route: "native-effect-test",
        target: "hold-capacity",
        operationKey: "hold-capacity",
        intentDigest: "a".repeat(64),
        context: { conductor_operation: "workflow.submit" },
      },
      "hold-capacity",
    );
    expect(await policy.reportRun(capacity, "started", 1, 60)).toBe(true);
    const workflow = await fixture("verify");
    const inputs = await fixture("inputs");
    const definitionsHome = join(root, "definitions");
    const definitions = openLocalWorkflowDefinitions({
      directory: definitionsHome,
      scope,
      irCliPath: irCli,
    });
    close.push(() => definitions.close());
    const publish = (definitionId: string) =>
      definitions.publish({ definitionId, source: JSON.stringify(workflow) });
    const retired = (await publish("retired-continuation")).reference;
    const active = (await publish("active-continuation")).reference;
    const settings = {
      ...effectSettings(sentinel),
      RUNNER_SENTINEL_SCOPE: scope,
      RUNNER_SENTINEL_CHILD_BUDGETS: "1",
      RUNNER_WORKFLOW_DEFINITIONS_HOME: definitionsHome,
      RUNNER_WORKFLOW_DEFINITIONS_SCOPE: scope,
    };
    const home = join(root, "runner");
    let runner = await start(home, settings);
    const host = openLocalWorkflowControl({
      directory: join(root, "operations"),
      scope,
      route: { id: "native-effect-test", socket: runner.socket },
      definitions,
      reconcileInBackground: false,
    });
    close.push(() => host.close());
    const parentKey = "continuation-parent";
    const parent = await host.control.submit({
      key: parentKey,
      workflow,
      inputs,
    });
    await vi.waitFor(
      async () => {
        expect(
          await runner.request({ op: "inspect", id: parent.job.id }),
        ).toMatchObject({
          state: "completed",
        });
      },
      { timeout: 5_000 },
    );
    const registration = {
      key: "retire-while-queued",
      target: { key: "retiring-target", reference: retired, inputs },
    };
    const childFor = async (id: string) =>
      vi.waitFor(
        async () => {
          const { continuations } = await host.control.continuations(parentKey);
          const continuation = continuations.find((item) => item.id === id);
          if (continuation?.state !== "submitted" || !continuation.child_id)
            throw new Error("Runner has yet to materialize the continuation.");
          return continuation.child_id;
        },
        { timeout: 5_000 },
      );
    const original = await host.control.continue(parentKey, registration);
    const child = await childFor(original.continuation.id);
    await expect(
      host.control.cancelContinuation(parentKey, original.continuation.id),
    ).rejects.toMatchObject({ code: "child_submitted", details: undefined });
    const jobs = openPrivateDatabase(home, "jobs.sqlite3", { readOnly: true });
    const retainedTicket = jobs.prepare<
      [string],
      { queue_ticket: string | null }
    >("SELECT queue_ticket FROM runner_job_budgets WHERE job_id=?");
    const ticket = await vi
      .waitFor(
        () => {
          const pending = retainedTicket.get(child)?.queue_ticket;
          if (!pending)
            throw new Error("Runner has yet to retain the queue ticket.");
          return pending;
        },
        { timeout: 5_000 },
      )
      .finally(() => jobs.close());
    expect(await runner.request({ op: "inspect", id: child })).toMatchObject({
      state: "queued",
      attempt_id: null,
    });
    expect(await policy.inspectJobQueue(ticket)).toMatchObject({
      state: "pending",
    });

    await stop(runner.child);
    await definitions.retire({
      reference: retired,
      reason: "Replace the queued revision.",
    });
    runner = await start(home, settings);
    await vi.waitFor(
      async () => {
        expect(
          await runner.request({ op: "inspect", id: child }),
        ).toMatchObject({
          state: "blocked",
          attempt_id: null,
          error: { code: "definition_retired" },
        });
        // Runner blocks the child locally before Sentinel closes its queue ticket over HTTP.
        expect(await policy.inspectJobQueue(ticket)).toMatchObject({
          state: "withdrawn",
        });
      },
      { timeout: 5_000 },
    );
    expect(await host.control.continue(parentKey, registration)).toMatchObject({
      operationId: original.operationId,
      continuation: { id: original.continuation.id, child_id: child },
    });
    await expect(
      host.control.continue(parentKey, { ...registration, key: "new-retired" }),
    ).rejects.toMatchObject({ code: "definition_retired" });

    expect(await policy.reportRun(capacity, "succeeded", 2)).toBe(true);
    const next = await host.control.continue(parentKey, {
      key: "next-active",
      target: { key: "active-target", reference: active, inputs },
    });
    const nextChild = await childFor(next.continuation.id);
    await vi.waitFor(
      async () => {
        expect(
          await runner.request({ op: "inspect", id: nextChild }),
        ).toMatchObject({
          state: "completed",
          attempt_id: expect.any(String),
        });
      },
      { timeout: 5_000 },
    );
  },
  30_000,
);

async function reviewNativeControl(
  sentinel: Awaited<ReturnType<typeof startSentinel>>,
  request: () => Promise<unknown>,
) {
  try {
    await request();
  } catch (error) {
    expect(error).toMatchObject({ code: "policy_approval_required" });
    const details = (error as RunnerTransportError).details as {
      approval_id: string;
    };
    expect(details.approval_id).toEqual(expect.any(String));
    const reply = await fetch(
      `${sentinel.url}/v1/approvals/${details.approval_id}/review`,
      {
        method: "POST",
        headers: {
          authorization: `Bearer ${sentinel.operator}`,
          "content-type": "application/json",
        },
        body: JSON.stringify({ resolution: "approved" }),
      },
    );
    expect(reply.status).toBe(200);
    return;
  }
  throw new Error("Expected independent control approval");
}

test.skipIf(!binary || !sentinelPython)(
  "protects exact Runner read snapshots across workflow MCP, native IPC, and restart",
  async () => {
    if (!sentinelPython) throw new Error("Configure the Sentinel fixture.");
    const root = await scratch();
    const home = join(root, "runner");
    const sentinel = await startSentinel(root);
    functionExit.push(sentinel.close);
    const base = effectSettings(sentinel);
    const settings = { ...base, RUNNER_SENTINEL_WORKFLOW_ACCESS: "1" };
    const first = await start(home, settings);
    expect(await first.request({ op: "health" })).toMatchObject({
      capabilities: { workflow_read_admission: [1] },
    });
    const mcp = await workflowMcp({
      CONDUCTOR_STATE_DIR: join(root, "operations"),
      CONDUCTOR_WORKFLOW_SCOPE: "suite",
      WORKFLOW_RUNNER_HOME: home,
    });
    const submission = {
      key,
      workflow: await fixture("verify"),
      inputs: await fixture("inputs"),
      metadata: { origin: "suite.chat" },
    };
    const submitted = await mcp.callTool({
      name: "submit_workflow",
      arguments: submission,
    });
    expect(submitted).toMatchObject({
      structuredContent: { job: { id: expect.any(String), result: null } },
    });
    const job = submitted.structuredContent?.job as
      | { id?: string; submission?: typeof submission }
      | undefined;
    if (!job?.id || !job.submission)
      throw new Error(
        "Runner did not return a binding to the submitted workflow.",
      );
    const { id } = job;
    await vi.waitFor(async () => {
      expect(await first.request({ op: "list" })).toMatchObject({
        jobs: [{ id, state: "completed" }],
      });
    });
    expect(await first.request({ op: "inspect", id })).toMatchObject({
      id,
      result: null,
      result_payload_withheld: true,
    });
    expect(
      await first.request({ op: "lookup", key: job.submission.key }),
    ).toMatchObject({
      id,
      result: null,
    });
    expect(
      await first.request({ op: "submit", submission: job.submission }),
    ).toMatchObject({
      replayed: true,
      job: { id, result: null },
    });
    await expect(first.request({ op: "plan", id })).rejects.toMatchObject({
      code: "policy_denied",
    });
    expect(await first.request({ op: "runs", offset: 0, limit: 1 })).toEqual({
      runs: [
        expect.objectContaining({
          id,
          state: "completed",
          plan: null,
          delivery: null,
          error: null,
          plan_payload_withheld: true,
        }),
      ],
      has_more: false,
      next_offset: null,
    });

    const result = { name: "get_workflow_result", arguments: { key } };
    const pending = await mcp.callTool(result);
    expect(pending).toMatchObject({
      isError: true,
      structuredContent: {
        code: "policy_approval_required",
        details: { approval_id: expect.any(String) },
      },
    });
    const details = pending.structuredContent?.details as
      | { approval_id?: string }
      | undefined;
    if (!details?.approval_id)
      throw new Error("Runner did not request review.");
    const { approval_id: approvalId } = details;
    const headers = { authorization: `Bearer ${sentinel.operator}` };
    const url = `${sentinel.url}/v1/approvals/${approvalId}`;
    const approved = await (await fetch(url, { headers })).json();
    expect(approved.request.parameters.read).toMatchObject({
      runner_home: expect.any(String),
      page_digest: expect.any(String),
    });
    expect(JSON.stringify(approved)).not.toContain("passed");
    expect(
      (
        await fetch(`${url}/review`, {
          method: "POST",
          headers: { ...headers, "content-type": "application/json" },
          body: JSON.stringify({ resolution: "approved" }),
        })
      ).status,
    ).toBe(200);
    await stop(first.child);
    await expect(start(home, base)).rejects.toThrow(
      /requires its configured Sentinel workflow read authority/u,
    );
    const reopened = await start(home, settings);
    expect(await mcp.callTool(result)).toMatchObject({
      structuredContent: { id, result: { result: { passed: true } } },
    });
    expect(await reopened.request({ op: "result", id })).toMatchObject({
      result: { result: { passed: true } },
    });
    const operations = await workflowMcp(
      {
        CONDUCTOR_STATE_DIR: join(root, "operations"),
        CONDUCTOR_WORKFLOW_SCOPE: "suite",
        CONDUCTOR_OPERATIONS_SCOPE: "workflow-results",
        CONDUCTOR_MCP_GROUPS: "operations",
        WORKFLOW_RUNNER_HOME: home,
      },
      "orchestration",
    );
    const listed = await operations.callTool({
      name: "list_operations",
      arguments: { kind: "workflow" },
    });
    const [operation] = (listed.structuredContent?.operations ?? []) as {
      id: string;
      externalId: string;
    }[];
    if (!operation || operation.externalId !== id)
      throw new Error("Expected the retained workflow submission.");
    const readResult = () =>
      operations.callTool({
        name: "get_operation_result",
        arguments: { id: operation.id },
      });
    expect(await readResult()).toMatchObject({
      structuredContent: {
        result: { id, result: { result: { passed: true } } },
      },
    });
    const page = { op: "events", id, after: 0, limit: 500 };
    const pageApproval = await reopened.request(page).catch((error) => error);
    expect(pageApproval).toMatchObject({
      code: "policy_approval_required",
      details: { approval_id: expect.any(String) },
    });
    await reviewNativeControl(sentinel, () => reopened.request(page));
    await expect(reopened.request({ ...page, limit: 1 })).rejects.toMatchObject(
      {
        code: "policy_approval_required",
        details: {
          approval_id: expect.not.stringMatching(
            pageApproval.details.approval_id,
          ),
        },
      },
    );
    const released = await vi.waitFor(
      async () =>
        (await reopened.request(page)) as { events: { kind: string }[] },
      { timeout: 3_000 },
    );
    expect(released.events).not.toContainEqual(
      expect.objectContaining({
        kind: "policy_approval_required",
      }),
    );
    expect(await reopened.request(page)).toEqual(released);
    const operator = spawn(
      sentinelPython,
      [
        "-c",
        `
from sentinel import Sentinel
import sys
sentinel = Sentinel(sys.argv[1])
current = sentinel.get_policy("runner-workflow-read-result")
policy = current["draft"]
rule = policy["rules"][0]
rule["effect"] = "DENY"
rule["reason"] = "Withdraw result access."
rule.pop("independent_reviewer", None)
draft = sentinel.save_draft(policy, expected_generation=current["draft_generation"])
sentinel.publish(policy["id"], expected_generation=draft["draft_generation"])
`,
        join(root, "sentinel.sqlite3"),
      ],
      { stdio: "inherit" },
    );
    expect(await once(operator, "exit")).toEqual([0, null]);
    await expect(reopened.request({ op: "result", id })).rejects.toMatchObject({
      code: "policy_denied",
    });
    const revoked = await readResult();
    expect(revoked).toMatchObject({
      structuredContent: {
        result: null,
        availability: { state: "unavailable", code: "policy_denied" },
      },
    });
    expect(JSON.stringify(revoked)).not.toContain("passed");
    await stop(reopened.child);
    const offline = await readResult();
    expect(offline.structuredContent?.result).toBeNull();
    expect(JSON.stringify(offline)).not.toContain("passed");
  },
  20_000,
);

test.skipIf(!binary || !sentinelPython)(
  "binds native workflow controls to an exact Runner revision and recovers reviewed receipts after restart",
  async () => {
    if (!binary) throw new Error("Configure the Runner binary.");
    const root = await scratch();
    const sentinel = await startSentinel(root);
    functionExit.push(sentinel.close);
    const home = join(root, "runner");
    const settings = {
      ...effectSettings(sentinel),
      RUNNER_SENTINEL_ROUTE: "fixture-controlled-root",
      RUNNER_SENTINEL_ROOT_BUDGETS: "1",
      RUNNER_SENTINEL_WORKFLOW_CONTROLS: "1",
    };
    let heldReply: (() => void) | undefined;
    let delayApproval = true;
    let closeReviews = false;
    const closureAttempts = new Set<string>();
    const proxy = createServer((incoming, outgoing) => {
      void (async () => {
        const chunks: Buffer[] = [];
        for await (const chunk of incoming) chunks.push(Buffer.from(chunk));
        const body = Buffer.concat(chunks).toString();
        if (incoming.url === "/v1/runner-control-reviews/close") {
          closureAttempts.add(JSON.parse(body).operation_key);
          if (!closeReviews) {
            outgoing.writeHead(503).end();
            return;
          }
        }
        const upstream = await fetch(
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
        const reply = await upstream.text();
        const send = () =>
          outgoing
            .writeHead(upstream.status, { "content-type": "application/json" })
            .end(reply);
        if (
          delayApproval &&
          body &&
          incoming.url === "/v1/evaluate" &&
          JSON.parse(body).request.operation === "runner.workflow.hold" &&
          JSON.parse(reply).effect === "ALLOW"
        )
          heldReply = send;
        else send();
      })().catch(() => outgoing.destroy());
    });
    const listening = once(proxy, "listening");
    proxy.listen(0, "127.0.0.1");
    await listening;
    functionExit.unshift(async () => {
      const closed = once(proxy, "close");
      proxy.close();
      proxy.closeAllConnections();
      await closed;
    });
    settings.RUNNER_SENTINEL_URL = `http://127.0.0.1:${(proxy.address() as AddressInfo).port}`;
    let runner = await start(home, settings);
    expect(await runner.request({ op: "health" })).toMatchObject({
      capabilities: { workflow_control_admission: [1] },
    });
    const native = {
      format: "aixand.workflow-graph",
      version: 2,
      context: {},
      groups: { report: ["report"] },
      dependencies: { report: [] },
      workflow: {
        name: "control-fixture",
        ir_version: "0.1",
        inputs: {},
        body: {
          kind: "sequence",
          steps: [
            {
              kind: "operation",
              id: "report",
              operation: { id: "workflow.value", version: "1.0.0" },
              inputs: { value: { kind: "literal", value: "original" } },
            },
          ],
        },
        outputs: {},
      },
    };
    const accepted = (await runner.request({
      op: "submit",
      submission: {
        key: "controlled",
        workflow: native,
        inputs: {},
        metadata: {},
      },
    })) as { job: { id: string } };
    const id = accepted.job.id;
    const envelope = (key: string, op: string) => ({
      op: "workflow_control",
      key,
      request: { op, id },
    });
    const review = (request: { op: string }) =>
      reviewNativeControl(sentinel, () => runner.request(request));
    const oldHold = envelope("hold-old-revision", "hold");
    await review(oldHold);
    const unansweredHold = envelope("unanswered-hold-old-revision", "hold");
    const unanswered = await runner
      .request(unansweredHold)
      .catch((error) => error);
    expect(unanswered).toMatchObject({
      code: "policy_approval_required",
      details: { approval_id: expect.any(String) },
    });
    const unansweredReview = `${sentinel.url}/v1/approvals/${unanswered.details.approval_id}`;
    const reviewer = { authorization: `Bearer ${sentinel.operator}` };
    const inspectUnanswered = async () =>
      (await fetch(unansweredReview, { headers: reviewer })).json();
    const unansweredKey = (await inspectUnanswered()).request.parameters
      .operation_key;
    const pending = vi.waitFor(
      async () => {
        const result = await runner
          .request(oldHold)
          .catch((error: RunnerTransportError) => error);
        if (
          result instanceof Error &&
          "code" in result &&
          result.code === "policy_approval_required"
        )
          throw result;
        return result;
      },
      { timeout: 5_000 },
    );
    void pending.catch(() => undefined);
    const sendHold = await vi.waitFor(
      () => {
        if (!heldReply) throw new Error("No approved Runner control response");
        return heldReply;
      },
      { timeout: 3_700 },
    );
    const revised = structuredClone(native);
    revised.workflow.body.steps[0].inputs.value.value = "revised";
    await expect(
      runner.request({
        op: "amend",
        id,
        key: "revision-change",
        expected_revision: 1,
        workflow: revised,
      }),
    ).resolves.toMatchObject({ revision: 2, plan: { held: false } });
    await expect(
      runner.request({
        op: "amend",
        id,
        key: "new-key-for-old-revision",
        expected_revision: 1,
        workflow: revised,
      }),
    ).rejects.toMatchObject({ code: "stale_control" });
    delayApproval = false;
    sendHold();
    expect(await pending).toMatchObject({ code: "stale_control" });
    await expect(runner.request(oldHold)).rejects.toMatchObject({
      code: "stale_control",
    });
    await expect(runner.request(unansweredHold)).rejects.toMatchObject({
      code: "stale_control",
    });
    await vi.waitFor(
      () => expect(closureAttempts.has(unansweredKey)).toBe(true),
      {
        timeout: 5_000,
      },
    );
    expect(await inspectUnanswered()).toMatchObject({ status: "pending" });
    expect(await runner.request({ op: "plan", id })).toMatchObject({
      revision: 2,
      held: false,
    });

    const hold = envelope("hold-current-revision", "hold");
    await review(hold);
    await expect(
      runner.request(envelope("hold-current-revision", "release")),
    ).rejects.toMatchObject({ code: "conflict" });
    await vi.waitFor(
      async () => {
        expect(await runner.request(hold)).toMatchObject({
          revision: 2,
          held: true,
        });
      },
      { timeout: 3_500 },
    );
    await expect(runner.request({ op: "resume", id })).rejects.toMatchObject({
      code: "policy_denied",
    });
    const scheduled = (await runner.request({
      op: "continue",
      id,
      key: "follow-up",
      target: {
        key: "child",
        workflow: await fixture("verify"),
        inputs: await fixture("inputs"),
        metadata: {},
      },
    })) as { id: string };
    await expect(
      runner.request({ op: "cancel_continuation", id: scheduled.id }),
    ).resolves.toMatchObject({ state: "cancelled" });
    const prior = (await runner.request({
      op: "submit",
      submission: {
        key: "cancelled-before-read-protection",
        workflow: native,
        inputs: {},
        metadata: { note: "previously returned authoring" },
      },
    })) as { job: { id: string } };
    const priorCancellation = {
      op: "workflow_control",
      key: "cancel-prior",
      request: { op: "cancel", id: prior.job.id },
    };
    await review(priorCancellation);
    await vi.waitFor(
      async () =>
        expect(await runner.request(priorCancellation)).toMatchObject({
          state: "cancelled",
          submission: { metadata: { note: "previously returned authoring" } },
        }),
      { timeout: 3_500 },
    );
    await stop(runner.child);
    const weaker = spawn(binary, ["--home", home, "serve"], {
      stdio: "ignore",
      env: {
        ...process.env,
        ...settings,
        RUNNER_SENTINEL_WORKFLOW_CONTROLS: undefined,
      },
    });
    expect(await once(weaker, "exit")).toEqual([1, null]);
    closeReviews = true;
    runner = await start(home, {
      ...settings,
      RUNNER_SENTINEL_WORKFLOW_ACCESS: "1",
    });
    await vi.waitFor(
      async () =>
        expect(await inspectUnanswered()).toMatchObject({ status: "closed" }),
      { timeout: 5_000 },
    );
    expect(
      (
        await fetch(`${unansweredReview}/review`, {
          method: "POST",
          headers: { ...reviewer, "content-type": "application/json" },
          body: JSON.stringify({ resolution: "approved" }),
        })
      ).status,
    ).toBe(409);
    const planReceipt = (job: string, revision: number, held: boolean) => ({
      id: job,
      revision,
      held,
      phase: "open",
      status_sequence: expect.any(Number),
      plan_payload_withheld: true,
    });
    await expect(runner.request(hold)).resolves.toEqual(
      planReceipt(id, 2, true),
    );
    const priorReceipt = await runner.request(priorCancellation);
    expect(priorReceipt).toMatchObject({
      state: "cancelled",
      submission: null,
      submission_binding: { key: "cancelled-before-read-protection" },
    });
    expect(JSON.stringify(priorReceipt)).not.toContain(
      "previously returned authoring",
    );
    await expect(runner.request({ op: "plan", id })).rejects.toMatchObject({
      code: "policy_denied",
    });
    const protectedAmendment = {
      op: "amend",
      id,
      key: "amend-with-protected-plan",
      expected_revision: 2,
      workflow: revised,
    };
    await expect(runner.request(protectedAmendment)).resolves.toEqual({
      revision: 3,
      replayed: false,
      plan: planReceipt(id, 3, true),
    });
    await expect(runner.request(protectedAmendment)).resolves.toEqual({
      revision: 3,
      replayed: true,
      plan: planReceipt(id, 3, true),
    });
    await expect(
      runner.request(envelope("new-release", "release")),
    ).resolves.toEqual(planReceipt(id, 3, false));
    requireEmergencyCancellation(root, "runner-workflow-control-cancel", id);
    const cancel = envelope("cancel-reviewed", "cancel");
    const blocked = await runner.request(cancel).catch((error) => error);
    expect(blocked).toMatchObject({
      code: "policy_approval_required",
      details: { approval_id: expect.any(String) },
    });
    const reviewEmergency = (reason?: string) =>
      fetch(
        `${sentinel.url}/v1/approvals/${blocked.details.approval_id}/review`,
        {
          method: "POST",
          headers: { ...reviewer, "content-type": "application/json" },
          body: JSON.stringify({
            resolution: "approved",
            emergency_reason: reason,
          }),
        },
      );
    expect((await reviewEmergency()).status).toBe(400);
    await expect(runner.request(cancel)).rejects.toMatchObject({
      code: "policy_approval_required",
      details: { approval_id: blocked.details.approval_id },
    });
    const response = await reviewEmergency("Stop the affected run for INC-42");
    expect(response.status).toBe(200);
    const approved = await response.json();
    expect(approved).toMatchObject({
      reviewer_id: "fixture-reviewer",
      request: { resource_id: id, operation: "runner.workflow.cancel" },
    });
    expect(
      Date.parse(approved.expires_at) - Date.parse(approved.created_at),
    ).toBe(90_000);
    expect((await reviewEmergency("A different incident")).status).toBe(409);
    await vi.waitFor(
      async () =>
        expect(await runner.request(cancel)).toMatchObject({
          id,
          state: "cancelled",
          attempt_id: null,
          submission: null,
          submission_binding: { key: "controlled", digest: expect.any(String) },
        }),
      { timeout: 3_500 },
    );
    await expect(runner.request(cancel)).resolves.toMatchObject({
      state: "cancelled",
      submission: null,
      submission_binding: { key: "controlled", digest: expect.any(String) },
    });
    await vi.waitFor(
      async () => {
        expect(await runner.request({ op: "inspect", id })).toMatchObject({
          root_budget: { state: "closed" },
        });
      },
      { timeout: 3_500 },
    );
    const events = { op: "events", id, after: 0, limit: 500 };
    await review(events);
    const result = await vi.waitFor(
      async () =>
        (await runner.request(events)) as {
          events: {
            kind: string;
            data: { operation?: string; policy_decision_id?: string };
          }[];
        },
      { timeout: 3_500 },
    );
    const controls = result.events.filter(
      ({ kind }) => kind === "workflow_control_applied",
    );
    expect(controls.map(({ data }) => data.operation)).toEqual([
      "runner.workflow.amend",
      "runner.workflow.hold",
      "runner.workflow.continue",
      "runner.workflow.cancel_continuation",
      "runner.workflow.amend",
      "runner.workflow.release",
      "runner.workflow.cancel",
    ]);
    expect(controls.every(({ data }) => !!data.policy_decision_id)).toBe(true);

    const missing = {
      op: "workflow_control",
      key: "cancel-before-submit",
      request: { op: "cancel_key", key: "future-job" },
    };
    await review(missing);
    await vi.waitFor(
      async () => expect(await runner.request(missing)).toBeNull(),
      { timeout: 3_500 },
    );
    await expect(runner.request(missing)).resolves.toBeNull();
    await expect(
      runner.request({
        op: "submit",
        submission: {
          key: "future-job",
          workflow: native,
          inputs: {},
          metadata: {},
        },
      }),
    ).rejects.toMatchObject({ code: "cancelled" });

    const { groups: _groups, ...base } = native;
    const legacy = (await runner.request({
      op: "submit",
      submission: {
        key: "legacy-editable",
        workflow: { ...base, version: 1 },
        inputs: {},
        metadata: {},
      },
    })) as { job: { id: string } };
    const enable = {
      op: "enable_edits",
      id: legacy.job.id,
      key: "enable-once",
      identities: {},
      groups: {},
    };
    await expect(runner.request(enable)).resolves.toEqual(
      planReceipt(legacy.job.id, 1, true),
    );
    await expect(runner.request(enable)).resolves.toEqual(
      planReceipt(legacy.job.id, 1, true),
    );
  },
  20_000,
);

test.skipIf(!binary || !sentinelPython).each([
  {
    scenario: "receipt recovery across monitors",
    compete: false,
    review: false,
  },
  { scenario: "shared limit", compete: false, review: false },
  {
    scenario: "competing allowances across stores",
    compete: true,
    review: false,
  },
  { scenario: "repeat review across stores", compete: false, review: true },
])("applies supervised Runner controls with $scenario", async (mode) => {
  const { compete, review } = mode;
  const handoff = mode.scenario === "receipt recovery across monitors";
  const root = await scratch();
  const sentinel = await startSentinel(root, undefined, {
    controlHandoff: handoff || review,
    supervisionTargetLimit: handoff || review ? 10 : compete ? 2 : 1,
    interventionReview: review,
  });
  functionExit.push(sentinel.close);
  const socket = join(root, "workflow-owner.sock");
  await effectOwner(socket, ({ op, args }) => ({
    ok: true,
    data:
      op === "start" || op === "inspect"
        ? { state: "running" }
        : { valid: true, ...workflowStopReceipt(op, args) },
  }));
  const runner = await start(
    join(root, "runner"),
    { ...effectSettings(sentinel), RUNNER_SENTINEL_WORKFLOW_CONTROLS: "1" },
    ["--effect-host", socket],
  );
  const scope = "workspace:shared-interventions";
  const journal = new OperationJournal(root);
  close.push(() => journal.close());
  let lostHold = false;
  const workflow = new WorkflowControl({
    scope,
    journal,
    route: {
      id: "runner",
      request: async (request) => {
        const reply = await runner.request(request);
        const control = request.control as { action?: string } | undefined;
        if (
          (compete || handoff) &&
          !lostHold &&
          request.op === "job_control" &&
          control?.action === "hold"
        ) {
          lostHold = true;
          throw new RunnerTransportError(
            "Dropped the accepted hold reply",
            "runner_connection",
          );
        }
        return reply;
      },
    },
  });
  const { job } = await workflow.submit({
    key,
    workflow: {
      format: "aixand.chat-workflow",
      version: 2,
      name: "Shared intervention test",
      profile: "work",
      project_id: "00000000-0000-4000-8000-000000000020",
      origin_chat_id: "00000000-0000-4000-8000-000000000010",
      steps: [{ id: "review", title: "Review", instruction: "Review." }],
      delivery_step: "review",
    },
  });
  const waitForOwner = process.platform === "win32" ? 20_000 : 3_500;
  const attempt = await vi.waitFor(
    async () => {
      const current = await workflow.result(key);
      expect(current.state).toBe("running");
      expect(current.attempt_id).toEqual(expect.any(String));
      return current.attempt_id;
    },
    { timeout: waitForOwner },
  );
  const watch = { kind: "workflow_job", jobId: job.id, key } as const;
  const missing = async () => {
    throw new SupervisionError("not_found", "No retained conversation effect.");
  };
  const policy = new SentinelPolicy({
    url: sentinel.url,
    token: sentinel.client,
    actor: "fixture-actor",
    project: "fixture-project",
    sharedInterventions: review || handoff,
  });
  let releaseHeld = false;
  const finishRelease = Promise.withResolvers<void>();
  const authorize = policy.authorize.bind(policy);
  const admissions = vi
    .spyOn(policy, "authorize")
    .mockImplementation(async (...args) => {
      const decision = await authorize(...args);
      if (
        compete &&
        !releaseHeld &&
        args[0].operation === "supervision.workflow_intervention" &&
        args[0].context.action === "release"
      ) {
        releaseHeld = true;
        await finishRelease.promise;
      }
      return decision;
    });
  const options = {
    directory: root,
    scope,
    conversations: {
      inspect: async (conversationId: string) => ({
        conversation_id: conversationId,
      }),
      inspectOperation: missing,
      result: missing,
      start: missing,
      control: missing,
      send: async ({
        operationId,
        conversationId,
      }: {
        operationId: string;
        conversationId: string;
      }) => ({
        operationId,
        ownerOperationId: operationId,
        ownerAttemptId: null,
        conversationId,
        turnId: `turn-${conversationId}`,
        status: "accepted" as const,
        kind: "send" as const,
        launch: null,
        parentConversationId: null,
        executionId: null,
        resourceSnapshotRef: null,
        memberOperationIds: null,
        error: null,
      }),
    },
    observationOwners: { workflows: workflow },
    policy,
    workflowIntervention: {
      target: (input: { workflowKey: string; jobId: string }) =>
        workflow.interventionTarget(input.workflowKey, input.jobId),
      lookup: (input: Parameters<WorkflowControl["intervene"]>[1]) =>
        workflow.inspectIntervention(key, input),
      dispatch: (input: Parameters<WorkflowControl["intervene"]>[1]) =>
        workflow.intervene(key, input),
    },
  };
  let first = new SupervisionService(options);
  const peer = new SupervisionService({
    ...options,
    directory: compete || review || handoff ? await scratch() : root,
  });
  close.push(
    () => first.close(),
    () => peer.close(),
  );
  async function createActor(
    service: SupervisionService,
    conversationId: string,
  ) {
    const { monitor } = await service.create({
      key: conversationId,
      mandate: {
        title: "Observe workflow",
        instruction: "Review the workflow.",
        supervisor: { conversationId },
        evaluateOnCreate: true,
        watches: [watch],
        followUpTargets: [],
        workflowActions: ["hold", "release"],
        limits: { maxActionsPerEvaluation: 2 },
      },
    });
    await service.tick();
    const evaluation = service.inspect(monitor.id).evaluation;
    if (!evaluation?.turnId)
      throw new Error("The supervisor turn did not start.");
    return {
      monitorId: monitor.id,
      evaluationId: evaluation.id,
      conversationId,
      turnId: evaluation.turnId,
    };
  }
  const original = await createActor(first, "first-monitor");
  const other = await createActor(peer, "other-monitor");
  const hold = {
    kind: "workflow_intervention",
    key: "hold",
    workflowKey: key,
    jobId: job.id,
    action: "hold",
    expectedAttemptId: attempt ?? undefined,
  } as const;
  await reviewNativeControl(sentinel, () =>
    first.interveneWorkflow(original, hold),
  );
  const release = { ...hold, key: "release", action: "release" } as const;
  if (compete) {
    const race = peer
      .interveneWorkflow(other, release)
      .catch((error: unknown) => error);
    try {
      await vi.waitFor(() => expect(releaseHeld).toBe(true), {
        timeout: waitForOwner,
      });
      await vi.waitFor(
        async () => {
          await expect(
            first.interveneWorkflow(original, hold),
          ).rejects.toMatchObject({ code: "runner_connection" });
        },
        { timeout: waitForOwner },
      );
    } finally {
      finishRelease.resolve();
    }
    expect(await race).toMatchObject({
      receipt: {
        status: "failed",
        result: { held: true, error: { code: "stale_control" } },
      },
    });
    expect(lostHold).toBe(true);
    first.close();
    first = new SupervisionService(options);
  } else if (handoff) {
    await vi.waitFor(
      async () => {
        await expect(
          first.interveneWorkflow(original, hold),
        ).rejects.toMatchObject({ code: "runner_connection" });
      },
      { timeout: waitForOwner },
    );
    expect(lostHold).toBe(true);
    first.close();
    // The other store must resolve the winning hold directly from Runner.
    const released = await peer.interveneWorkflow(other, release);
    expect(released.receipt).toMatchObject({
      status: "completed",
      result: { held: false, error: null },
    });
    expect(await peer.interveneWorkflow(other, release)).toEqual(released);
    await expect(
      peer.interveneWorkflow(other, { ...release, key: "release-again" }),
    ).rejects.toMatchObject({
      code: "policy_denied",
      decision: { target_intervention_number: 3 },
    });
    first = new SupervisionService(options);
  } else if (!review) {
    await expect(peer.interveneWorkflow(other, release)).rejects.toMatchObject({
      code: "policy_denied",
    });
  }
  const held = await vi.waitFor(
    async () => {
      const accepted = await first.interveneWorkflow(original, hold);
      expect(accepted.receipt).toMatchObject({
        status: "completed",
        result: { held: true, error: null, attempt_id: attempt },
      });
      return accepted;
    },
    { timeout: waitForOwner },
  );
  const successfulControls = [{ action: "hold" }];
  if (handoff) {
    expect((await workflow.plan(key)).held).toBe(false);
    successfulControls.push({ action: "release" });
  }
  if (review) {
    const pending = await peer
      .interveneWorkflow(other, release)
      .catch((error: unknown) => error);
    expect(pending).toMatchObject({
      code: "policy_approval_required",
      decision: { target_intervention_number: 2 },
    });
    const approvalId = (pending as { decision: { approval_id: string } })
      .decision.approval_id;
    const summary = await fetch(`${sentinel.url}/v1/approvals/${approvalId}`, {
      headers: { authorization: `Bearer ${sentinel.operator}` },
    });
    expect((await summary.json()).request.context).toMatchObject({
      previous_project_control: "hold",
      previous_project_control_number: 1,
      previous_workflow_control_id: held.id,
      previous_workflow_control_sequence: expect.any(Number),
      workflow_control_revision: expect.stringMatching(/^sha256:/),
    });
    expect((await workflow.plan(key)).held).toBe(true);
    await expect(peer.interveneWorkflow(other, release)).rejects.toMatchObject({
      code: "policy_approval_required",
      decision: { approval_id: approvalId },
    });
    const decision = await fetch(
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
    expect(decision.status).toBe(200);
    const released = await peer.interveneWorkflow(other, release);
    expect(released.receipt).toMatchObject({
      status: "completed",
      result: { held: false, error: null },
    });
    expect(await peer.interveneWorkflow(other, release)).toEqual(released);
    successfulControls.push({ action: "release" });
    await expect(
      first.interveneWorkflow(original, { ...hold, key: "repeat-hold" }),
    ).rejects.toMatchObject({
      code: "policy_denied",
      decision: { target_intervention_number: 3 },
    });
    expect((await workflow.plan(key)).held).toBe(false);
  }
  if (compete) {
    const fresh = await peer.interveneWorkflow(other, {
      ...release,
      key: "release-current",
    });
    expect(fresh.receipt).toMatchObject({
      status: "completed",
      result: { held: false, error: null },
    });
    expect(admissions.mock.calls.at(-1)?.[0].context).toMatchObject({
      previous_workflow_control_id: held.id,
      workflow_control_revision: expect.any(String),
    });
    successfulControls.push({ action: "release" });

    const latest = await workflow.interventionTarget(key, job.id);
    const awaitingReview = {
      operationId: "pending-native-hold",
      jobId: job.id,
      expectedAttemptId: attempt ?? undefined,
      expectedControlRevision: latest.revision,
      action: "hold",
    } as const;
    await expect(workflow.intervene(key, awaitingReview)).rejects.toMatchObject(
      {
        code: "policy_approval_required",
      },
    );
    await expect(
      workflow.intervene(key, {
        ...awaitingReview,
        operationId: "current-native-release",
        action: "release",
      }),
    ).resolves.toMatchObject({ held: false, error: null });
    successfulControls.push({ action: "release" });
    const invalidated = await workflow.intervene(key, awaitingReview);
    expect(invalidated).toMatchObject({
      held: false,
      error: { code: "stale_control" },
    });
    await expect(
      workflow.inspectIntervention(key, awaitingReview),
    ).resolves.toEqual(invalidated);
  }
  await expect(first.interveneWorkflow(original, hold)).resolves.toEqual(held);
  const { events } = await workflow.events(key);
  expect(
    events.filter(
      ({ kind, data }) => kind === "control_recorded" && !data.error,
    ),
  ).toMatchObject(successfulControls.map((data) => ({ data })));
  expect(
    events.filter(({ kind }) => kind === "workflow_control_applied"),
  ).toMatchObject(
    successfulControls.map(({ action }) => ({
      data: {
        operation: `runner.workflow.${action}`,
        policy_decision_id: expect.any(String),
      },
    })),
  );
});

test
  .skipIf(!binary || !sentinelPython)
  .each(["hold", "review", "deny", "recovered"] as const)(
  "reconciles a Runner heartbeat incident with %s",
  async (scenario) => {
    const root = await scratch();
    const sentinel = await startSentinel(root, undefined, { incidentGrace: 0 });
    functionExit.push(sentinel.close);
    const socket = join(root, "incident-owner.sock");
    const calls: string[] = [];
    await effectOwner(socket, ({ op, args }) => {
      calls.push(op);
      return {
        ok: true,
        data:
          op === "start" || op === "inspect"
            ? { state: "running" }
            : {
                valid: true,
                ...workflowStopReceipt(op, args),
              },
      };
    });
    const runner = await start(join(root, "runner"), {}, [
      "--suite-socket",
      socket,
    ]);
    const settings = {
      url: sentinel.url,
      token: sentinel.client,
      actor: "fixture-actor",
      project: "fixture-project",
    };
    const policy = new SentinelPolicy(settings);
    const action = scenario === "hold" ? "hold" : "cancel";
    const controls: Record<string, unknown>[] = [];
    let dropReply = scenario === "hold";
    let restoreHeartbeat: (() => Promise<void>) | undefined;
    let staleControl: Record<string, unknown> | undefined;
    const route = {
      id: "runner",
      request: async (request: Parameters<typeof runner.request>[0]) => {
        if (request.op === "job_incident_control" && restoreHeartbeat) {
          const restore = restoreHeartbeat;
          restoreHeartbeat = undefined;
          await restore();
          try {
            return await runner.request(request);
          } catch (error) {
            expect(error).toMatchObject({ code: "stale_incident" });
            staleControl = request.control as Record<string, unknown>;
            throw error;
          }
        }
        const reply = await runner.request(request);
        if (request.op === "job_incident_control") {
          controls.push(request.control as Record<string, unknown>);
          if (dropReply) {
            dropReply = false;
            throw new RunnerTransportError(
              "Reply dropped",
              "runner_unavailable",
            );
          }
        }
        return reply;
      },
    };
    const journal = new OperationJournal(root);
    close.push(() => journal.close());
    const scope = `workspace:incident-${scenario}`;
    const workflow = new WorkflowControl({
      scope,
      journal,
      route,
      jobBudget: { policy, heartbeatSeconds: 3, incidentAction: action },
    });
    const { reference, job } = await workflow.submit({
      key,
      workflow: {
        format: "aixand.chat-workflow",
        version: 2,
        name: "Heartbeat test",
        profile: "work",
        project_id: "00000000-0000-4000-8000-000000000020",
        origin_chat_id: "00000000-0000-4000-8000-000000000010",
        steps: [{ id: "review", title: "Review", instruction: "Review." }],
        delivery_step: "review",
      },
    });
    const decisionId = reference.runDecisionId;
    if (!decisionId)
      throw new Error("Workflow budget admission was not retained.");
    expect(await runner.request({ op: "inspect", id: job.id })).toMatchObject({
      run_incident_guard: true,
    });
    await vi.waitFor(() => expect(calls).toContain("start"));
    await vi.waitFor(
      async () => {
        const run = await policy.inspectRun(decisionId);
        expect(Date.parse(run?.deadline_at ?? "")).toBeLessThanOrEqual(
          Date.now(),
        );
      },
      { timeout: 5_000 },
    );

    if (scenario === "recovered") {
      restoreHeartbeat = async () => {
        const run = await policy.inspectRun(decisionId);
        if (!run) throw new Error("Workflow run disappeared.");
        expect(
          await policy.reportRun(
            decisionId,
            "heartbeat",
            run.last_sequence + 1,
          ),
        ).toBe(true);
      };
    }
    await workflow.reconcileJobBudgets();
    const operator = { authorization: `Bearer ${sentinel.operator}` };
    const reviews = await (
      await fetch(`${sentinel.url}/v1/incident-reviews?status=all`, {
        headers: operator,
      })
    ).json();
    const incident = reviews.find(
      (review: { decision_id: string }) => review.decision_id === decisionId,
    );
    expect(incident).toMatchObject({
      kind: "heartbeat_missing",
      review_requested_at: expect.any(String),
    });
    const record = journal.lookup({ scope, kind: "workflow", key });
    if (!record) throw new Error("Workflow operation was not retained.");

    if (scenario === "review") {
      expect(controls).toEqual([]);
      const approvals = await (
        await fetch(`${sentinel.url}/v1/approvals`, { headers: operator })
      ).json();
      expect(approvals).toMatchObject([
        {
          status: "pending",
          request: {
            operation: "workflow.incident_cancel",
            resource_id: job.id,
            parameters: {
              incident_id: incident.id,
              expected_attempt_id: expect.any(String),
            },
          },
        },
      ]);
      const reviewed = await fetch(
        `${sentinel.url}/v1/approvals/${approvals[0].approval_id}/review`,
        {
          method: "POST",
          headers: { ...operator, "content-type": "application/json" },
          body: JSON.stringify({ resolution: "approved" }),
        },
      );
      expect(reviewed.status).toBe(200);
    }

    const reopened = new OperationJournal(root);
    close.push(() => reopened.close());
    const resumed = new WorkflowControl({
      scope,
      journal: reopened,
      route,
      jobBudget: {
        policy: new SentinelPolicy(settings),
        heartbeatSeconds: 3,
        incidentAction: action,
      },
    });
    await resumed.reconcileJobBudgets();
    const retained = reopened.incidentControl(record, incident.id);
    expect(retained).toMatchObject({ action, attemptId: expect.any(String) });
    if (scenario === "hold" || scenario === "review") {
      expect(controls).toMatchObject([
        { job_id: job.id, action, expected_attempt_id: retained?.attemptId },
      ]);
      expect(retained?.decisionId).toEqual(expect.any(String));
      expect(
        await runner.request({
          op: "job_control_receipt",
          control: controls[0],
        }),
      ).toMatchObject({
        held: scenario === "hold",
        cancel_requested: scenario === "review",
        error: null,
      });
      if (scenario === "review") {
        await vi.waitFor(async () => {
          expect(await resumed.result(key)).toMatchObject({
            state: "cancelled",
          });
          await resumed.reconcileJobBudgets();
          expect(await policy.inspectRun(decisionId)).toMatchObject({
            status: "failed",
          });
        });
      }
    } else {
      expect(controls).toEqual([]);
      expect(incident.status).toBe("resolved");
      expect(retained?.decisionId === null).toBe(scenario === "deny");
      if (scenario === "recovered") {
        expect(staleControl).toMatchObject({
          job_id: job.id,
          action: "cancel",
        });
        expect(
          await runner.request({
            op: "job_control_receipt",
            control: staleControl,
          }),
        ).toBeNull();
        expect(
          await runner.request({ op: "inspect", id: job.id }),
        ).toMatchObject({
          state: "running",
          cancel_requested: false,
        });
      }
    }
    await runner.request({ op: "cancel", id: job.id });
  },
  15_000,
);

test.skipIf(!binary || !sentinelPython).each([
  { scenario: "review", budgetOwner: "root" },
  { scenario: "recovered", budgetOwner: "root" },
  { scenario: "hold", budgetOwner: "root" },
  { scenario: "review", budgetOwner: "child" },
  { scenario: "recovered", budgetOwner: "child" },
  { scenario: "hold", budgetOwner: "child" },
] as const)(
  "reconciles a Runner-owned $budgetOwner heartbeat incident with $scenario",
  async ({ scenario, budgetOwner }) => {
    const childBudget = budgetOwner === "child";
    const root = await scratch();
    const sentinel = await startSentinel(root, undefined, { incidentGrace: 0 });
    functionExit.push(sentinel.close);
    const forwarded: { kind: string; decision_id: string }[] = [];
    let loseHeartbeats = true;
    let recoverBeforeApply: (() => Promise<void>) | undefined;
    const proxy = createServer((incoming, outgoing) => {
      void (async () => {
        const chunks: Buffer[] = [];
        for await (const chunk of incoming) chunks.push(Buffer.from(chunk));
        const body = Buffer.concat(chunks).toString();
        if (incoming.url === "/v1/events" && body) {
          const event = JSON.parse(body) as (typeof forwarded)[number];
          if (event.kind === "heartbeat" && loseHeartbeats) {
            outgoing
              .writeHead(503, { "content-type": "application/json" })
              .end("{}");
            return;
          }
          forwarded.push(event);
        }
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
        const responseText = await response.text();
        if (
          recoverBeforeApply &&
          incoming.url === "/v1/evaluate" &&
          JSON.parse(body).request.operation === "runner.workflow.cancel" &&
          JSON.parse(responseText).effect === "ALLOW"
        ) {
          const recover = recoverBeforeApply;
          recoverBeforeApply = undefined;
          await recover();
        }
        outgoing
          .writeHead(response.status, { "content-type": "application/json" })
          .end(responseText);
      })().catch(() => outgoing.destroy());
    });
    const listening = once(proxy, "listening");
    proxy.listen(0, "127.0.0.1");
    await listening;
    functionExit.unshift(async () => {
      const closed = once(proxy, "close");
      proxy.close();
      proxy.closeAllConnections();
      await closed;
    });
    const url = `http://127.0.0.1:${(proxy.address() as AddressInfo).port}`;
    const socket = join(root, "runner-root-incident.sock");
    await effectOwner(socket, ({ op, args }) => ({
      ok: true,
      data:
        op === "start" || op === "inspect"
          ? { state: "running" }
          : {
              valid: true,
              ...workflowStopReceipt(op, args),
            },
    }));
    const scope = `workspace:incident-${scenario}`;
    const runner = await start(
      join(root, "runner"),
      {
        ...effectSettings(sentinel),
        RUNNER_SENTINEL_URL: url,
        RUNNER_SENTINEL_SCOPE: scope,
        ...(childBudget
          ? { RUNNER_SENTINEL_CHILD_BUDGETS: "1" }
          : { RUNNER_SENTINEL_ROOT_BUDGETS: "1" }),
        RUNNER_SENTINEL_WORKFLOW_CONTROLS: "1",
      },
      ["--suite-socket", socket],
    );
    const policy = new SentinelPolicy({
      url,
      token: sentinel.client,
      actor: "fixture-actor",
      project: "fixture-project",
    });
    const controls: Record<string, unknown>[] = [];
    const ownerErrors: string[] = [];
    let loseControlReply = scenario !== "recovered";
    const route = {
      id: "runner",
      preserveSubmissionKeys: childBudget || scenario === "hold",
      request: async (request: Parameters<typeof runner.request>[0]) => {
        if (request.op !== "job_incident_control")
          return runner.request(request);
        controls.push(request.control as Record<string, unknown>);
        const reply = await runner
          .request(request)
          .catch((error: RunnerTransportError) => {
            ownerErrors.push(error.code);
            throw error;
          });
        if (loseControlReply) {
          loseControlReply = false;
          throw new RunnerTransportError("Reply dropped", "runner_unavailable");
        }
        return reply;
      },
    };
    const directory = join(root, "operations");
    const journal = new OperationJournal(directory);
    close.push(() => journal.close());
    const action = scenario === "hold" ? "hold" : "cancel";
    const jobBudget = {
      policy,
      heartbeatSeconds: 3,
      incidentAction: action,
      incidentChildren: childBudget,
    } as const;
    const original = new WorkflowControl({ journal, scope, route, jobBudget });
    const submission = {
      key,
      workflow: {
        format: "aixand.chat-workflow",
        version: 2,
        name: "Runner heartbeat test",
        profile: "work",
        project_id: "00000000-0000-4000-8000-000000000020",
        origin_chat_id: "00000000-0000-4000-8000-000000000010",
        steps: [{ id: "review", title: "Review", instruction: "Review." }],
        delivery_step: "review",
      },
    };
    const { job } = childBudget
      ? { job: await startIncidentChild(runner, submission) }
      : scenario === "hold"
        ? ((await runner.request({ op: "submit", submission })) as {
            job: { id: string };
          })
        : await original.submit(submission);
    if (childBudget || scenario === "hold")
      expect(original.listOperations().operations).toEqual([]);
    const decisionId = await vi.waitFor(
      async () => {
        await original.reconcileJobBudgets();
        if (childBudget || scenario === "hold") {
          const observed = (await runner.request({
            op: "inspect_workflow_budget_job",
            id: job.id,
          })) as { decision_id: string | null; budget_operation?: string };
          expect(observed).toMatchObject({
            decision_id: expect.any(String),
            ...(childBudget ? { budget_operation: "runner.child.run" } : {}),
          });
          return String(observed.decision_id);
        }
        const record = journal.lookup({ scope, kind: "workflow", key });
        if (!record) throw new Error("Missing operation journal record.");
        const admission = journal.runAdmission(record);
        expect(admission?.runnerAuthority).toBe(policy.enforcementIdentity);
        expect(admission?.decisionId).toEqual(expect.any(String));
        return String(admission?.decisionId);
      },
      { timeout: 4_000 },
    );
    await vi.waitFor(
      async () => {
        const run = await policy.inspectRun(decisionId);
        expect(run?.status).toBe("running");
        expect(Date.parse(run?.deadline_at ?? "")).toBeLessThanOrEqual(
          Date.now(),
        );
      },
      { timeout: 34_000, interval: 250 },
    );

    let adoptedChildKey: string | undefined;
    if (childBudget && scenario === "review") {
      const observed = (await runner.request({
        op: "inspect_workflow_budget_job",
        id: job.id,
      })) as { submission_key: string };
      adoptedChildKey = observed.submission_key;
      await original.adoptRetained({ key: adoptedChildKey, jobId: job.id });
    }

    const headers = {
      authorization: `Bearer ${sentinel.operator}`,
      "content-type": "application/json",
    };
    const approve = async (operation: string) => {
      const response = await fetch(`${sentinel.url}/v1/approvals`, { headers });
      expect(response.status).toBe(200);
      const approvals = (await response.json()) as {
        approval_id: string;
        request: { operation: string; resource_id: string; parameters: object };
      }[];
      const approval = approvals.find(
        (item) => item.request.operation === operation,
      );
      expect(approval?.request.resource_id).toBe(job.id);
      if (childBudget && operation === "workflow.incident_cancel")
        expect(approval?.request.parameters).toMatchObject({
          budget_operation: "runner.child.run",
          run_decision_id: decisionId,
        });
      const reviewed = await fetch(
        `${sentinel.url}/v1/approvals/${approval?.approval_id}/review`,
        {
          method: "POST",
          headers,
          body: JSON.stringify({ resolution: "approved" }),
        },
      );
      expect(reviewed.status).toBe(200);
    };
    await original.reconcileJobBudgets();
    if (scenario === "review") {
      expect(controls).toEqual([]);
      await approve("workflow.incident_cancel");
      if (childBudget) {
        const rootOnly = new WorkflowControl({
          journal,
          scope,
          route,
          jobBudget: { ...jobBudget, incidentChildren: false },
        });
        await rootOnly.reconcileJobBudgets();
        expect(controls).toEqual([]);
      }
    }

    const reopened = new OperationJournal(directory);
    close.push(() => reopened.close());
    const resumed = new WorkflowControl({
      journal: reopened,
      scope,
      route,
      jobBudget,
    });
    await resumed.reconcileJobBudgets();
    expect(ownerErrors).toContain("policy_approval_required");
    await approve(`runner.workflow.${action}`);
    if (scenario === "recovered") {
      const expired = await policy.inspectRun(decisionId);
      expect(expired?.last_sequence).toEqual(expect.any(Number));
      recoverBeforeApply = async () => {
        loseHeartbeats = false;
        await vi.waitFor(
          async () =>
            expect(
              (await policy.inspectRun(decisionId))?.last_sequence,
            ).toBeGreaterThan(expired?.last_sequence ?? 0),
          { timeout: 4_000 },
        );
      };
    }
    await vi.waitFor(
      async () => {
        await resumed.reconcileJobBudgets();
        if (scenario === "recovered")
          expect(ownerErrors).toContain("stale_incident");
        else if (scenario === "hold")
          expect(
            await runner.request({ op: "plan", id: job.id }),
          ).toMatchObject({ held: true });
        else {
          expect(
            childBudget
              ? await runner.request({ op: "result", id: job.id })
              : await resumed.result(key),
          ).toMatchObject({
            state: "cancelled",
          });
          expect(await policy.inspectRun(decisionId)).toMatchObject({
            status: "failed",
          });
          if (adoptedChildKey)
            expect(await resumed.lookup(adoptedChildKey)).toMatchObject({
              job: { id: job.id, state: "cancelled" },
            });
        }
      },
      { timeout: 9_000, interval: 150 },
    );
    await resumed.reconcileJobBudgets();
    expect(new Set(controls.map(({ operation_id }) => operation_id)).size).toBe(
      1,
    );
    expect(forwarded.every((event) => event.decision_id === decisionId)).toBe(
      true,
    );
    const receipt = await runner.request({
      op: "job_control_receipt",
      control: controls[0],
    });
    if (scenario === "review") {
      expect(receipt).toMatchObject({ cancel_requested: true, error: null });
      expect(forwarded.filter(({ kind }) => kind === "failed")).toHaveLength(1);
    } else if (scenario === "hold") {
      expect(receipt).toMatchObject({
        held: true,
        cancel_requested: false,
        error: null,
      });
      expect(await policy.inspectRun(decisionId)).toMatchObject({
        status: "running",
      });
      expect(resumed.listOperations().operations).toEqual([]);
      if (!childBudget)
        expect(
          (await resumed.adoptRetained({ key, jobId: job.id })).reference,
        ).toMatchObject({ runDecisionId: decisionId });
      await resumed.reconcileJobBudgets();
      expect(
        await runner.request({
          op: "job_control_receipt",
          control: controls[0],
        }),
      ).toEqual(receipt);
    } else {
      expect(receipt).toBeNull();
      expect(await runner.request({ op: "inspect", id: job.id })).toMatchObject(
        {
          state: "running",
          cancel_requested: false,
        },
      );
    }
  },
  process.platform === "win32" ? 95_000 : 55_000,
);

test.skipIf(!binary || !sentinelPython).each([
  { owner: "conductor", action: "release", restart: "no interruption" },
  { owner: "runner", action: "release", restart: "no interruption" },
  { owner: "conductor", action: "resume", restart: "no interruption" },
  { owner: "runner", action: "resume", restart: "no interruption" },
  { owner: "delegated", action: "release", restart: "no interruption" },
  {
    owner: "delegated expired grant",
    action: "release",
    restart: "no interruption",
  },
  { owner: "delegated", action: "resume", restart: "no interruption" },
  {
    owner: "delegated intervention",
    action: "release",
    restart: "no interruption",
  },
  {
    owner: "delegated intervention",
    action: "resume",
    restart: "no interruption",
  },
  { owner: "runner", action: "resume", restart: "shutdown" },
  { owner: "conductor", action: "resume", restart: "crash" },
  { owner: "delegated", action: "resume", restart: "crash" },
] as const)(
  "rechecks the existing workflow budget before $action under $owner ownership ($restart)",
  async ({ owner, action, restart: interruption }) => {
    const restart =
      interruption === "no interruption" ? undefined : interruption;
    const delegated = owner.startsWith("delegated");
    const intervention = owner === "delegated intervention";
    const root = await scratch();
    const expireReviewer = owner === "delegated" && !restart;
    const expireGrant = owner === "delegated expired grant";
    const reviewDeadline = new Date(Date.now() + 300_000).toISOString();
    const credentialMarker = join(root, "expire-reviewer");
    const sentinel = await startSentinel(root, 100, {
      ...(expireReviewer || expireGrant
        ? {
            clock: {
              before: new Date().toISOString(),
              after: reviewDeadline,
              marker: join(root, "workflow-clock"),
              credentialMarker,
            },
          }
        : {}),
      runUsageGuard: "tokens",
      budgetRecoveryRequired: true,
    });
    functionExit.push(sentinel.close);
    const socket = join(root, "recovery-effects.sock");
    let recover = false;
    const effectRequests: unknown[] = [];
    const inspections: unknown[] = [];
    await effectOwner(socket, ({ op, args }) => {
      if (
        op === "graph_start_v2" ||
        (action === "resume" && op === "inspect")
      ) {
        if (op === "inspect") inspections.push(args);
        else effectRequests.push(args);
        return recover
          ? {
              ok: true,
              data: {
                state: "completed",
                chat_id: "recovered-chat",
                result: { report: "Accepted once" },
              },
            }
          : restart
            ? {
                ok: true,
                data: { state: "running", chat_id: "recovered-chat" },
              }
            : {
                ok: true,
                data: {
                  state: "uncertain",
                  error: "Fixture lost the assignment receipt",
                },
              };
      }
      if (op === "start" || op === "inspect")
        return { ok: true, data: { state: "running" } };
      return {
        ok: true,
        data: {
          valid: true,
          acknowledged: true,
          ...workflowStopReceipt(op, args),
        },
      };
    });
    const estimate = { tokens: 10 };
    const runnerHome = join(root, "runner");
    const runnerSettings: Record<string, string> = delegated
      ? {}
      : {
          ...effectSettings(sentinel),
          RUNNER_SENTINEL_WORKFLOW_CONTROLS: "1",
          ...(owner === "runner"
            ? {
                RUNNER_SENTINEL_ROOT_BUDGETS: "1",
                RUNNER_SENTINEL_ROOT_USAGE_ESTIMATE: JSON.stringify(estimate),
              }
            : {}),
        };
    let runner = await start(runnerHome, runnerSettings, [
      "--effect-host",
      socket,
    ]);
    const policy = new SentinelPolicy({
      url: sentinel.url,
      token: sentinel.client,
      project: "fixture-project",
      actor: "fixture-actor",
    });
    const journal = new OperationJournal(join(root, "operations"));
    close.push(() => journal.close());
    let atDispatch: (() => Promise<void>) | undefined;
    let acceptedControl: Parameters<typeof runner.request>[0] | undefined;
    const control = new WorkflowControl({
      journal,
      scope: "suite",
      policy,
      route: {
        id: "runner",
        request: async (request) => {
          if (
            owner === "delegated" &&
            action === "release" &&
            request.op === "submit_with_budget"
          ) {
            const budget = request.budget as {
              metering: Record<string, unknown>;
            };
            const altered = { ...budget.metering };
            delete altered.delegated_recovery;
            await expect(
              runner.request({
                ...request,
                budget: { ...budget, metering: altered },
              }),
            ).rejects.toMatchObject({
              code: "budget_recovery_authorization_required",
            });
          }
          const recovery =
            request.op === action || request.op === "workflow_recovery_control";
          if (recovery && atDispatch) {
            const beforeDispatch = atDispatch;
            atDispatch = undefined;
            await beforeDispatch();
          }
          const receipt = await runner.request(request);
          if (recovery) acceptedControl = request;
          return receipt;
        },
      },
      jobBudget: { policy, heartbeatSeconds: 3, usageEstimate: estimate },
    });
    const workflow =
      action === "release"
        ? {
            format: "aixand.chat-workflow",
            version: 2,
            name: "Held budget recovery",
            profile: "work",
            project_id: "00000000-0000-4000-8000-000000000020",
            origin_chat_id: "00000000-0000-4000-8000-000000000010",
            steps: [{ id: "review", title: "Review", instruction: "Review." }],
            delivery_step: "review",
          }
        : {
            format: "aixand.workflow-graph",
            version: 2,
            context: {},
            dependencies: { review: [] },
            groups: { review: ["review"] },
            workflow: {
              ir_version: "0.1",
              inputs: {},
              name: "Uncertain budget recovery",
              body: {
                kind: "sequence",
                steps: [
                  {
                    kind: "operation",
                    id: "review",
                    operation: { id: "aixand.project.chat", version: "1.0.0" },
                    inputs: {
                      title: { kind: "literal", value: "Review" },
                      instruction: { kind: "literal", value: "Review once." },
                      reports: { kind: "literal", value: {} },
                    },
                  },
                ],
              },
              outputs: {},
            },
          };
    const { job } = await control.submit({ key, workflow });
    const decisionId = await vi.waitFor(async () => {
      const result = await control.lookup(key);
      expect(result?.job?.state).toBe(
        action === "release" || restart ? "running" : "uncertain",
      );
      const decision = result?.reference.runDecisionId;
      if (!decision) throw new Error("Missing exact workflow budget.");
      return decision;
    });
    if (restart) {
      // Wait for the first inspection so the acceptance is durable before
      // interrupting the process, including the hard-kill case.
      await vi.waitFor(() => expect(inspections.length).toBeGreaterThan(0), {
        timeout: 10_000,
      });
      const interrupted = await runner.request({ op: "inspect", id: job.id });
      expect(interrupted).toMatchObject({
        state: "running",
        attempt_id: expect.any(String),
      });
      if (restart === "shutdown") {
        await stop(runner.child);
      } else {
        const exited = once(runner.child, "exit");
        expect(runner.child.kill("SIGKILL")).toBe(true);
        await exited;
      }
      runner = await start(runnerHome, runnerSettings, [
        "--effect-host",
        socket,
      ]);
      expect(await runner.request({ op: "inspect", id: job.id })).toMatchObject(
        {
          state: "uncertain",
          attempt_id: interrupted.attempt_id,
          error: { code: "budget_recovery_authorization_required" },
        },
      );
      expect(await policy.inspectRun(decisionId)).toMatchObject({
        status: "running",
      });
      expect(effectRequests).toHaveLength(1);
    }
    const headers = {
      authorization: `Bearer ${sentinel.operator}`,
      "content-type": "application/json",
    };
    async function approve(
      work: () => Promise<unknown>,
      reviewer = sentinel.operator,
    ) {
      let approvalId: string | undefined;
      try {
        await work();
      } catch (error) {
        if (
          error instanceof SentinelPolicyError &&
          error.code === "policy_approval_required"
        )
          approvalId = error.decision?.approval_id;
        else if (
          error instanceof Error &&
          "code" in error &&
          error.code === "policy_approval_required"
        )
          approvalId = (error as { details?: { approval_id?: string } }).details
            ?.approval_id;
        else throw error;
      }
      if (!approvalId) throw new Error("Missing independent approval.");
      const response = await fetch(
        `${sentinel.url}/v1/approvals/${approvalId}/review`,
        {
          method: "POST",
          headers: { ...headers, authorization: `Bearer ${reviewer}` },
          body: JSON.stringify({ resolution: "approved" }),
        },
      );
      expect(response.status).toBe(200);
      return approvalId;
    }
    async function report(receiptId: string, tokens: number) {
      const response = await fetch(`${sentinel.url}/v1/token-usage`, {
        method: "POST",
        headers: { ...headers, authorization: `Bearer ${sentinel.meter}` },
        body: JSON.stringify({
          schema_version: 1,
          decision_id: decisionId,
          receipt_id: receiptId,
          input_tokens: tokens,
          output_tokens: 0,
        }),
      });
      expect(response.status).toBe(200);
    }
    async function extend(revision: number) {
      const extension = {
        extensionId: `authorize-recovery-${revision}`,
        expectedRevision: revision,
        increase: { tokens: 2 },
        reason: "Authorize recovery",
      };
      let approvalId: string | undefined;
      await approve(async () => {
        try {
          return await policy.extendRunUsage(decisionId, extension);
        } catch (error) {
          if (error instanceof SentinelPolicyError)
            approvalId = error.decision?.approval_id;
          throw error;
        }
      });
      await policy.extendRunUsage(decisionId, { ...extension, approvalId });
    }
    if (action === "release") {
      const hold = () =>
        runner.request({
          op: "workflow_control",
          key: "hold-for-recovery",
          request: { op: "hold", id: job.id },
        });
      if (!delegated) await approve(hold);
      await vi.waitFor(
        async () => expect(await hold()).toMatchObject({ held: true }),
        { timeout: 4_000 },
      );
    }
    const target = intervention
      ? await control.interventionTarget(key, job.id)
      : undefined;
    const attempt = target
      ? (await control.lookup(key))?.job?.attempt_id
      : undefined;
    const continueWork = () =>
      target
        ? control.intervene(key, {
            jobId: job.id,
            action,
            operationId: "supervised-recovery",
            expectedAttemptId: attempt ?? undefined,
            expectedControlRevision: target.revision,
          })
        : control[action](key);
    await report("first-overrun", 11);
    await expect(continueWork()).rejects.toMatchObject({
      code: "budget_recovery_blocked",
    });
    await expect(
      runner.request({ op: action, id: job.id }),
    ).rejects.toMatchObject(
      delegated
        ? { code: "budget_recovery_authorization_required" }
        : {
            code: "budget_recovery_blocked",
            details: { reason: "budget_run_usage_exceeded" },
          },
    );
    await extend(0);
    if (expireReviewer) {
      if (!sentinelPython) throw new Error("Configure Sentinel.");
      const temporary = JSON.parse(
        execFileSync(
          sentinelPython,
          [
            "-m",
            "sentinel.cli",
            "--db",
            join(root, "sentinel.sqlite3"),
            "credential",
            "issue",
            "--project",
            "fixture-project",
            "--actor",
            "temporary-reviewer",
            "--role",
            "operator",
            "--expires-at",
            reviewDeadline,
          ],
          { encoding: "utf8" },
        ),
      );
      const stale = await approve(continueWork, temporary.token);
      if (action === "release") {
        atDispatch = () => writeFile(credentialMarker, "");
        await expect(continueWork()).rejects.toMatchObject({
          code: "budget_recovery_authorization_required",
        });
        expect(atDispatch).toBeUndefined();
      } else {
        // Expire the reviewer before Conductor redeems the approved request.
        await writeFile(credentialMarker, "");
      }
      const replacement = await approve(continueWork);
      expect(replacement).not.toBe(stale);
      expect(acceptedControl).toBeUndefined();
      if (action === "release")
        expect(await control.plan(key)).toMatchObject({ held: true });
      else expect(effectRequests).toHaveLength(1);
    } else {
      await approve(continueWork);
    }
    atDispatch = () => report("overrun-after-approval", 3);
    await expect(continueWork()).rejects.toMatchObject({
      code: "budget_recovery_blocked",
    });
    if (action === "release")
      expect(await control.plan(key)).toMatchObject({ held: true });
    else expect(effectRequests).toHaveLength(1);
    await extend(1);
    if (expireGrant) {
      if (!sentinelPython) throw new Error("Configure Sentinel.");
      const grant = JSON.parse(
        execFileSync(
          sentinelPython,
          [
            "-m",
            "sentinel.cli",
            "--db",
            join(root, "sentinel.sqlite3"),
            "decision-grant",
            "limit",
            "fixture-project",
            decisionId,
            "--operator",
            "admin",
            "--reason",
            "End the Runner delegation at handoff.",
            "--expires-at",
            reviewDeadline,
          ],
          { encoding: "utf8" },
        ),
      );
      expect(grant).toMatchObject({
        kind: "workflow_dispatch",
        state: "active",
      });
      atDispatch = () => writeFile(credentialMarker, "");
      await expect(continueWork()).rejects.toMatchObject({
        code: "policy_unavailable",
      });
      expect(atDispatch).toBeUndefined();
      expect(acceptedControl).toBeUndefined();
      expect(await control.plan(key)).toMatchObject({ held: true });
      return;
    }
    recover = true;
    await continueWork();
    if (action === "release")
      expect(await control.plan(key)).toMatchObject({ held: false });
    else {
      await vi.waitFor(
        async () =>
          expect(await control.result(key)).toMatchObject({
            state: "completed",
          }),
        { timeout: 8000 },
      );
      expect(effectRequests).toHaveLength(1);
      expect(inspections).toContainEqual({ job_id: job.id, step_id: "review" });
    }
    expect((await control.lookup(key))?.reference.runDecisionId).toBe(
      decisionId,
    );
    if (!acceptedControl) throw new Error("Missing accepted Runner control.");
    if (owner === "delegated" && action === "release") {
      await stop(runner.child);
      runner = await start(runnerHome, {}, ["--effect-host", socket]);
    }
    if (delegated) {
      expect(acceptedControl).toMatchObject({
        op: "workflow_recovery_control",
        native: !intervention,
        control: { action, job_id: job.id },
      });
      await expect(
        runner.request({ ...acceptedControl, decision_id: decisionId }),
      ).rejects.toMatchObject({
        code: "budget_recovery_authorization_required",
      });
      const retained = acceptedControl.control as Record<string, unknown>;
      await expect(
        runner.request({
          ...acceptedControl,
          control: {
            ...retained,
            action: action === "release" ? "resume" : "release",
          },
        }),
      ).rejects.toMatchObject({ code: "conflict" });
    }
    if (action === "release") {
      await report("overrun-after-release", 3);
      expect(await runner.request(acceptedControl)).toMatchObject({
        held: false,
      });
    } else {
      const replay = await runner.request(acceptedControl);
      expect(replay).toMatchObject(
        intervention
          ? { control: { action: "resume", job_id: job.id }, applied: true }
          : owner === "runner"
            ? { root_budget: { decision_id: decisionId } }
            : { conductor_metering: { decision_id: decisionId } },
      );
      expect(effectRequests).toHaveLength(1);
      await expect(
        runner.request({
          op: "continue",
          id: job.id,
          key: "unbudgeted-continuation",
          target: { key: "child", workflow, inputs: {}, metadata: {} },
        }),
      ).rejects.toMatchObject({ code: "budget_owner_conflict" });
    }
  },
  55_000,
);

test.skipIf(!binary || !sentinelPython).each([
  { owner: "conductor", action: "cancel", settleAtHandoff: false },
  { owner: "conductor", action: "cancel", settleAtHandoff: true },
  { owner: "runner", action: "cancel", settleAtHandoff: false },
  { owner: "child", action: "cancel", settleAtHandoff: false },
  { owner: "runner", action: "hold", settleAtHandoff: false },
] as const)(
  "governs a wall-time deadline with $action under $owner ownership with settlement at handoff $settleAtHandoff",
  async ({ owner, action, settleAtHandoff }) => {
    const scope = "workspace:deadline-review";
    const root = await scratch();
    const sentinel = await startSentinel(root, undefined, {
      incidentGrace: 0,
      runDeadline: { seconds: 4, warnBefore: 3 },
    });
    functionExit.push(sentinel.close);
    const socket = join(root, "deadline-effects.sock");
    await effectOwner(socket, ({ op, args }) => ({
      ok: true,
      data:
        op === "start" || op === "inspect"
          ? { state: "running" }
          : {
              valid: true,
              ...workflowStopReceipt(op, args),
            },
    }));
    const runner = await start(
      join(root, "runner"),
      owner === "conductor"
        ? {}
        : {
            ...effectSettings(sentinel),
            RUNNER_SENTINEL_SCOPE: scope,
            RUNNER_SENTINEL_WORKFLOW_CONTROLS: "1",
            ...(owner === "runner"
              ? { RUNNER_SENTINEL_ROOT_BUDGETS: "1" }
              : { RUNNER_SENTINEL_CHILD_BUDGETS: "1" }),
          },
      ["--effect-host", socket],
    );
    const policy = new SentinelPolicy({
      url: sentinel.url,
      token: sentinel.client,
      project: "fixture-project",
      actor: "fixture-actor",
    });
    const directory = join(root, "operations");
    const journal = new OperationJournal(directory);
    close.push(() => journal.close());
    const attempts: Record<string, unknown>[] = [];
    let beforeHandoff: (() => Promise<void>) | undefined;
    let staleControl: Record<string, unknown> | undefined;
    const route = {
      id: "runner",
      request: async (request: Parameters<typeof runner.request>[0]) => {
        if (request.op === "job_incident_control") {
          attempts.push(request);
          if (beforeHandoff) {
            const update = beforeHandoff;
            beforeHandoff = undefined;
            await update();
            try {
              return await runner.request(request);
            } catch (error) {
              expect(error).toMatchObject({ code: "stale_incident" });
              staleControl = request.control as Record<string, unknown>;
              throw error;
            }
          }
        }
        return runner.request(request);
      },
    };
    const jobBudget = {
      policy,
      heartbeatSeconds: 3,
      incidentAction: action,
      incidentDeadlines: true,
      incidentChildren: owner === "child",
    };
    const control = new WorkflowControl({ journal, scope, route, jobBudget });
    const submission = {
      key,
      workflow: {
        format: "aixand.chat-workflow",
        version: 2,
        name: "Elapsed runtime test",
        profile: "work",
        project_id: "00000000-0000-4000-8000-000000000020",
        origin_chat_id: "00000000-0000-4000-8000-000000000010",
        steps: [{ id: "review", title: "Review", instruction: "Review." }],
        delivery_step: "review",
      },
    };
    const job =
      owner === "child"
        ? await startIncidentChild(runner, submission)
        : (await control.submit(submission)).job;
    const decisionId = await vi.waitFor(
      async () => {
        const decision =
          owner === "conductor"
            ? (await control.lookup(key))?.reference.runDecisionId
            : (
                (await runner.request({
                  op: "inspect_workflow_budget_job",
                  id: job.id,
                })) as { decision_id: string | null }
              ).decision_id;
        expect(decision).toEqual(expect.any(String));
        return String(decision);
      },
      { timeout: 4_000 },
    );
    const headers = {
      authorization: `Bearer ${sentinel.operator}`,
      "content-type": "application/json",
    };
    const pending = async (operation: string) => {
      await control.reconcileJobBudgets();
      const response = await fetch(`${sentinel.url}/v1/approvals`, { headers });
      expect(response.status).toBe(200);
      const approvals = (await response.json()) as {
        approval_id: string;
        request: { operation: string; resource_id: string; parameters: object };
      }[];
      const approval = approvals.find(
        (row) => row.request.operation === operation,
      );
      expect(approval?.request.resource_id).toBe(job.id);
      if (!approval) throw new Error("Missing deadline approval.");
      return approval;
    };
    const approve = async (approvalId: string) => {
      const response = await fetch(
        `${sentinel.url}/v1/approvals/${approvalId}/review`,
        {
          headers,
          method: "POST",
          body: JSON.stringify({ resolution: "approved" }),
        },
      );
      expect(response.status).toBe(200);
    };
    await vi.waitFor(
      async () => {
        await control.reconcileJobBudgets();
        expect((await policy.inspectRun(decisionId))?.wall_warned_at).toEqual(
          expect.any(String),
        );
      },
      { timeout: 5_000, interval: 100 },
    );
    const controlOperation = `workflow.deadline_${action}`;
    const approval = await vi.waitFor(() => pending(controlOperation), {
      timeout: 6_000,
      interval: 120,
    });
    expect(approval.request.parameters).toMatchObject({
      incident_kind: "run_deadline_exceeded",
      run_decision_id: decisionId,
      wall_deadline_at: expect.any(String),
      ...(owner === "child" ? { budget_operation: "runner.child.run" } : {}),
    });
    expect(approval.request.parameters).not.toHaveProperty(
      "last_heartbeat_sequence",
    );
    const sequence = (await policy.inspectRun(decisionId))?.last_sequence ?? 0;
    await vi.waitFor(
      async () => {
        await control.reconcileJobBudgets();
        expect(
          (await policy.inspectRun(decisionId))?.last_sequence,
        ).toBeGreaterThan(sequence);
      },
      { timeout: 20_000, interval: 200 },
    );
    expect(await policy.checkRunIncident(decisionId)).toBeNull();
    expect(await pending(controlOperation)).toEqual(approval);
    expect(attempts).toEqual([]);
    await approve(approval.approval_id);
    if (owner !== "conductor") {
      const ownerApproval = await vi.waitFor(() =>
        pending(`runner.workflow.${action}`),
      );
      await approve(ownerApproval.approval_id);
    }
    const reopened = new OperationJournal(directory);
    close.push(() => reopened.close());
    const resumed = new WorkflowControl({
      journal: reopened,
      scope,
      route,
      jobBudget,
    });
    if (owner === "conductor") {
      expect(await runner.request({ op: "inspect", id: job.id })).toMatchObject(
        {
          run_incident_guard: true,
        },
      );
      beforeHandoff = async () => {
        const run = await policy.inspectRun(decisionId);
        if (!run)
          throw new Error(
            "Workflow run disappeared before the control handoff.",
          );
        expect(
          await policy.reportRun(
            decisionId,
            settleAtHandoff ? "succeeded" : "heartbeat",
            run.last_sequence + 1,
          ),
        ).toBe(true);
      };
    }
    if (settleAtHandoff) {
      await resumed.reconcileJobBudgets();
      expect(staleControl).toMatchObject({ job_id: job.id, action: "cancel" });
      expect(
        await runner.request({
          op: "job_control_receipt",
          control: staleControl,
        }),
      ).toBeNull();
      expect(await runner.request({ op: "inspect", id: job.id })).toMatchObject(
        {
          state: "running",
          cancel_requested: false,
        },
      );
      expect(
        await policy.checkRunIncident(decisionId, "run_deadline_exceeded"),
      ).toBeNull();
      return;
    }
    await vi.waitFor(
      async () => {
        await resumed.reconcileJobBudgets();
        if (action === "hold") {
          expect(
            await runner.request({ op: "plan", id: job.id }),
          ).toMatchObject({ held: true });
        } else {
          expect(
            await runner.request({ op: "inspect", id: job.id }),
          ).toMatchObject({ state: "cancelled" });
        }
        expect(await policy.inspectRun(decisionId)).toMatchObject({
          status: action === "hold" ? "running" : "failed",
        });
      },
      { timeout: 7_000 },
    );
    const latest = await policy.checkRunIncident(
      decisionId,
      "run_deadline_exceeded",
    );
    if (action === "hold")
      expect(latest).toMatchObject({ decision_id: decisionId });
    else expect(latest).toBeNull();
    if (owner === "conductor") expect(beforeHandoff).toBeUndefined();
    expect(attempts.length).toBeGreaterThanOrEqual(
      owner === "conductor" ? 1 : 2,
    );
    expect(attempts[0]).toMatchObject({
      incident: { kind: "run_deadline_exceeded", decision_id: decisionId },
    });
    expect(
      new Set(attempts.map((attempt) => JSON.stringify(attempt))).size,
    ).toBe(1);
    expect(
      await runner.request({
        op: "job_control_receipt",
        control: attempts[0]?.control,
      }),
    ).toMatchObject({
      cancel_requested: action === "cancel",
      held: action === "hold",
      error: null,
    });
  },
  40_000,
);

test.skipIf(!binary || !sentinelPython).each([
  { owner: "conductor", action: "hold" },
  { owner: "conductor", action: "cancel" },
  { owner: "runner", action: "cancel" },
  { owner: "child", action: "hold" },
] as const)(
  "governs a usage overrun with $action under $owner ownership",
  async ({ owner, action }) => {
    const scope = "workspace:deadline-review";
    const root = await scratch();
    const sentinel = await startSentinel(root, 100, {
      incidentGrace: 0,
      runUsageGuard: "tokens",
      budgetRecoveryRequired: owner === "child",
    });
    functionExit.push(sentinel.close);
    const socket = join(root, "usage-effects.sock");
    await effectOwner(socket, ({ op, args }) => ({
      ok: true,
      data:
        op === "start" || op === "inspect"
          ? { state: "running" }
          : {
              valid: true,
              ...workflowStopReceipt(op, args),
            },
    }));
    const estimate = { tokens: 10 };
    const runner = await start(
      join(root, "runner"),
      owner === "conductor"
        ? {}
        : {
            ...effectSettings(sentinel),
            RUNNER_SENTINEL_SCOPE: scope,
            RUNNER_SENTINEL_WORKFLOW_CONTROLS: "1",
            ...(owner === "runner"
              ? {
                  RUNNER_SENTINEL_ROOT_BUDGETS: "1",
                  RUNNER_SENTINEL_ROOT_USAGE_ESTIMATE: JSON.stringify(estimate),
                }
              : {
                  RUNNER_SENTINEL_CHILD_BUDGETS: "1",
                  RUNNER_SENTINEL_CHILD_USAGE_ESTIMATE:
                    JSON.stringify(estimate),
                }),
          },
      ["--effect-host", socket],
    );
    const policy = new SentinelPolicy({
      url: sentinel.url,
      token: sentinel.client,
      project: "fixture-project",
      actor: "fixture-actor",
    });
    const directory = join(root, "operations");
    const journal = new OperationJournal(directory);
    close.push(() => journal.close());
    const jobBudget = {
      policy,
      heartbeatSeconds: 3,
      incidentAction: action,
      incidentChildren: owner === "child",
      incidentUsage: true,
      usageEstimate: estimate,
    };
    let clearOverrunAtHandoff: (() => Promise<void>) | undefined;
    let ownerRefusal: unknown;
    const route = {
      id: "runner",
      request: async (request: Parameters<typeof runner.request>[0]) => {
        if (clearOverrunAtHandoff && request.op === "job_incident_control") {
          const clear = clearOverrunAtHandoff;
          clearOverrunAtHandoff = undefined;
          await clear();
          try {
            return await runner.request(request);
          } catch (error) {
            ownerRefusal = error;
            throw error;
          }
        }
        return runner.request(request);
      },
    };
    const control = new WorkflowControl({ journal, scope, route, jobBudget });
    const submission = {
      key,
      workflow: {
        format: "aixand.chat-workflow",
        version: 2,
        name: "Usage incident test",
        profile: "work",
        project_id: "00000000-0000-4000-8000-000000000020",
        origin_chat_id: "00000000-0000-4000-8000-000000000010",
        steps: [{ id: "review", title: "Review", instruction: "Review." }],
        delivery_step: "review",
      },
    };
    const job =
      owner === "child"
        ? await startIncidentChild(runner, submission)
        : (await control.submit(submission)).job;
    const decisionId = await vi.waitFor(async () => {
      expect(await runner.request({ op: "inspect", id: job.id })).toMatchObject(
        { state: "running" },
      );
      const decision =
        owner === "conductor"
          ? (await control.lookup(key))?.reference.runDecisionId
          : (
              (await runner.request({
                op: "inspect_workflow_budget_job",
                id: job.id,
              })) as { decision_id: string }
            ).decision_id;
      expect(decision).toEqual(expect.any(String));
      return String(decision);
    });
    const headers = {
      authorization: `Bearer ${sentinel.operator}`,
      "content-type": "application/json",
    };
    async function pending(operation: string) {
      return vi.waitFor(
        async () => {
          await control.reconcileJobBudgets();
          const response = await fetch(`${sentinel.url}/v1/approvals`, {
            headers,
          });
          expect(response.status).toBe(200);
          const approvals = (await response.json()) as {
            approval_id: string;
            request: {
              operation: string;
              resource_id: string;
              parameters: object;
            };
          }[];
          const approval = approvals.find(
            ({ request }) => request.operation === operation,
          );
          if (!approval) throw new Error(`Missing approval for ${operation}.`);
          expect(approval.request.resource_id).toBe(job.id);
          return approval;
        },
        { timeout: 6_000 },
      );
    }
    async function approve(approvalId: string) {
      const response = await fetch(
        `${sentinel.url}/v1/approvals/${approvalId}/review`,
        {
          headers,
          method: "POST",
          body: JSON.stringify({ resolution: "approved" }),
        },
      );
      expect(response.status).toBe(200);
    }
    async function report(receiptId: string, tokens: number) {
      const response = await fetch(`${sentinel.url}/v1/token-usage`, {
        headers: { ...headers, authorization: `Bearer ${sentinel.meter}` },
        method: "POST",
        body: JSON.stringify({
          schema_version: 1,
          receipt_id: receiptId,
          decision_id: decisionId,
          input_tokens: tokens,
          output_tokens: 0,
        }),
      });
      expect(response.status).toBe(200);
    }
    await report("at-limit", 10);
    expect(
      await policy.checkRunIncident(decisionId, "run_usage_exceeded"),
    ).toBeNull();
    async function inspectScheduledIncident(routeId = route.id) {
      const adapter = scheduledWorkflow({ control, scope, route: route.id });
      const view = await control.lookup(key);
      if (!adapter.inspectRunIncident || !view)
        throw new Error(
          "Expected a budgeted workflow and its scheduled incident reader.",
        );
      return adapter.inspectRunIncident(
        {
          key,
          scope,
          scheduleId: "usage-schedule",
          occurrenceId: "usage-occurrence",
          revision: 1,
          dueAt: 1,
          target: { kind: "workflow", reference: "usage-test", route: routeId },
        },
        { reference: view.reference },
        "run_usage_exceeded",
      );
    }
    if (owner === "conductor")
      expect(await inspectScheduledIncident()).toBeNull();
    await report("first-overrun", 1);
    if (owner === "conductor") {
      expect(await inspectScheduledIncident()).toMatchObject({
        id: expect.any(String),
        runDecisionId: decisionId,
      });
      expect(await inspectScheduledIncident("unrelated-route")).toBeNull();
    }
    const operation = `workflow.usage_${action}`;
    const original = await pending(operation);
    expect(original.request.parameters).toMatchObject({
      incident_kind: "run_usage_exceeded",
      expected_attempt_id: expect.any(String),
      usage: [{ metric: "tokens", authorized: "10", observed: "11" }],
      ...(owner === "child" ? { budget_operation: "runner.child.run" } : {}),
    });
    await approve(original.approval_id);
    if (owner !== "child") {
      const extension = {
        extensionId: "raise-reservation",
        expectedRevision: 0,
        increase: { tokens: 2 },
        reason: "Authorize additional work",
      };
      let extensionApproval: string | undefined;
      try {
        await policy.extendRunUsage(decisionId, extension);
      } catch (error) {
        if (!(error instanceof SentinelPolicyError)) throw error;
        extensionApproval = error.decision?.approval_id;
      }
      if (!extensionApproval)
        throw new Error("Missing reservation extension approval.");
      await approve(extensionApproval);
      const clearOverrun = async () => {
        await policy.extendRunUsage(decisionId, {
          ...extension,
          approvalId: extensionApproval,
        });
      };
      if (owner === "conductor") {
        expect(
          await runner.request({ op: "inspect", id: job.id }),
        ).toMatchObject({
          usage_incident_guard: true,
        });
        clearOverrunAtHandoff = clearOverrun;
      } else {
        await clearOverrun();
      }
      await control.reconcileJobBudgets();
      if (owner === "conductor")
        expect(ownerRefusal).toMatchObject({ code: "stale_incident" });
      expect(
        await policy.checkRunIncident(decisionId, "run_usage_exceeded"),
      ).toBeNull();
      if (owner === "conductor")
        expect(await inspectScheduledIncident()).toBeNull();
      expect(await runner.request({ op: "inspect", id: job.id })).toMatchObject(
        {
          state: "running",
          cancel_requested: false,
        },
      );
      expect(await runner.request({ op: "plan", id: job.id })).toMatchObject({
        held: false,
      });
      await report("second-overrun", 3);
      const next = await pending(operation);
      expect(next.approval_id).not.toBe(original.approval_id);
      expect(next.request.parameters).toMatchObject({
        usage: [{ metric: "tokens", authorized: "13", observed: "14" }],
      });
      await approve(next.approval_id);
    }
    if (owner !== "conductor")
      await approve((await pending(`runner.workflow.${action}`)).approval_id);
    const reopened = new OperationJournal(directory);
    close.push(() => reopened.close());
    const resumed = new WorkflowControl({
      journal: reopened,
      scope,
      route,
      jobBudget,
    });
    await vi.waitFor(
      async () => {
        await resumed.reconcileJobBudgets();
        if (action === "hold") {
          expect(
            await runner.request({ op: "plan", id: job.id }),
          ).toMatchObject({ held: true });
        } else {
          expect(
            await runner.request({ op: "inspect", id: job.id }),
          ).toMatchObject({ state: "cancelled" });
        }
        expect(await policy.inspectRun(decisionId)).toMatchObject({
          status: action === "hold" ? "running" : "failed",
        });
      },
      { timeout: 5_000 },
    );
    if (owner === "child") {
      const release = () => runner.request({ op: "release", id: job.id });
      await expect(release()).rejects.toMatchObject({
        code: "budget_recovery_blocked",
        details: { reason: "budget_run_usage_exceeded" },
      });
      const extension = {
        extensionId: "recover-held-child",
        expectedRevision: 0,
        increase: { tokens: 2 },
        reason: "Authorize the held continuation",
      };
      let approvalId: string | undefined;
      try {
        await policy.extendRunUsage(decisionId, extension);
      } catch (error) {
        if (!(error instanceof SentinelPolicyError)) throw error;
        approvalId = error.decision?.approval_id;
      }
      if (!approvalId) throw new Error("Missing continuation budget approval.");
      await approve(approvalId);
      await policy.extendRunUsage(decisionId, { ...extension, approvalId });
      expect(await release()).toMatchObject({ held: false });
    }
  },
  25_000,
);

async function startNoticeCarrier(
  root: string,
  sentinel: Awaited<ReturnType<typeof startSentinel>>,
) {
  if (!carrierPython)
    throw new Error("Configure the Carrier fixture interpreter.");
  const carrierTokenFile = join(root, "carrier-sentinel.token");
  await writeFile(carrierTokenFile, sentinel.client, { mode: 0o600 });
  const carrier = spawn(
    carrierPython,
    [
      fileURLToPath(
        new URL("./fixtures/carrier-incident-host.py", import.meta.url),
      ),
      root,
    ],
    {
      env: {
        ...process.env,
        ...(process.env.CONDUCTOR_CARRIER_FIXTURE_SOURCE
          ? { PYTHONPATH: process.env.CONDUCTOR_CARRIER_FIXTURE_SOURCE }
          : {}),
        CARRIER_SENTINEL_URL: sentinel.url,
        CARRIER_SENTINEL_TOKEN_FILE: carrierTokenFile,
        CARRIER_SENTINEL_ACTOR: "fixture-actor",
        CARRIER_SENTINEL_PROJECT: "fixture-project",
        CARRIER_SENTINEL_OWNER: "fixture-carrier",
      },
      stdio: ["pipe", "pipe", "inherit"],
    },
  );
  const carrierExit = once(carrier, "close");
  const lines = createInterface({ input: carrier.stdout });
  functionExit.unshift(async () => {
    lines.close();
    carrier.stdin.end();
    await carrierExit;
  });
  const line = await lines[Symbol.asyncIterator]().next();
  if (line.done) throw new Error("Carrier stopped during startup.");
  const carrierUrl = line.value;
  const credentials = join(root, "incident-source.json");
  const recipient = JSON.parse(
    await readFile(join(root, "incident-operator.json"), "utf8"),
  );
  const backup = JSON.parse(
    await readFile(join(root, "incident-backup.json"), "utf8"),
  );
  const inbox = async (mailbox = recipient) => {
    const response = await fetch(`${carrierUrl}/receive`, {
      headers: { authorization: `Bearer ${mailbox.token}` },
    });
    expect(response.status).toBe(200);
    return (await response.json()).messages;
  };

  let accepted = 0;
  const proxy = createServer((incoming, outgoing) => {
    void (async () => {
      const chunks: Buffer[] = [];
      for await (const chunk of incoming) chunks.push(chunk);
      const body = Buffer.concat(chunks).toString();
      const reply = await fetch(`${carrierUrl}${incoming.url}`, {
        method: incoming.method,
        headers: {
          authorization: String(incoming.headers.authorization),
          "content-type": "application/json",
          ...(incoming.headers["carrier-approval-id"]
            ? {
                "Carrier-Approval-Id": String(
                  incoming.headers["carrier-approval-id"],
                ),
              }
            : {}),
        },
        ...(body ? { body } : {}),
      });
      const response = await reply.text();
      if (incoming.url === "/send/exact" && reply.ok && ++accepted === 1) {
        outgoing.destroy();
        return;
      }
      outgoing.writeHead(reply.status, {
        "content-type": "application/json",
      });
      outgoing.end(response);
    })().catch(() => outgoing.destroy());
  });
  const listening = once(proxy, "listening");
  proxy.listen(0, "127.0.0.1");
  await listening;
  functionExit.unshift(async () => {
    const closed = once(proxy, "close");
    proxy.close();
    proxy.closeAllConnections();
    await closed;
  });

  return {
    credentials,
    recipient,
    backup,
    inbox,
    url: `http://127.0.0.1:${(proxy.address() as AddressInfo).port}`,
    accepted: () => accepted,
  };
}

test
  .skipIf(!binary || !sentinelPython || !carrierPython)
  .each([
    "lost receipt",
    "reference only",
    "reference only child usage",
    "reference required by policy",
    "acknowledged before delivery",
    "Runner-owned budget",
    "Runner-owned child budget",
    "Runner-owned child deadline",
    "Runner-owned child usage overrun",
  ] as const)(
  "governs an incident notice during Runner outage with %s",
  async (scenario) => {
    if (!carrierPython)
      throw new Error("Configure the Carrier fixture interpreter.");
    const referenceOnly = scenario.startsWith("reference only");
    const blocked = scenario === "reference required by policy";
    const wallDeadline = scenario === "Runner-owned child deadline";
    const usage =
      scenario === "Runner-owned child usage overrun" ||
      scenario === "reference only child usage";
    const childBudget =
      scenario === "Runner-owned child budget" || wallDeadline || usage;
    const runnerOwned = scenario === "Runner-owned budget" || childBudget;
    const root = await scratch();
    const sentinel = await startSentinel(root, undefined, {
      incidentGrace: 1,
      referenceOnly: referenceOnly || blocked,
      ...(wallDeadline ? { runDeadline: { seconds: 3 } } : {}),
      ...(usage ? { runUsageGuard: "tokens" } : {}),
    });
    functionExit.push(sentinel.close);
    const {
      credentials,
      recipient,
      inbox,
      url: carrierOrigin,
      accepted,
    } = await startNoticeCarrier(root, sentinel);

    const effects = join(root, "effects.sock");
    const effectCalls: string[] = [];
    await effectOwner(effects, ({ op, args }) => {
      effectCalls.push(op);
      return {
        ok: true,
        data:
          op === "start" || op === "inspect"
            ? { state: "running" }
            : {
                valid: true,
                ...workflowStopReceipt(op, args),
              },
      };
    });
    const scope = "workspace:incident-notifications";
    const runner = await start(
      join(root, "runner"),
      runnerOwned
        ? {
            ...effectSettings(sentinel),
            RUNNER_SENTINEL_SCOPE: scope,
            ...(childBudget
              ? { RUNNER_SENTINEL_CHILD_BUDGETS: "1" }
              : { RUNNER_SENTINEL_ROOT_BUDGETS: "1" }),
            ...(usage
              ? { RUNNER_SENTINEL_CHILD_USAGE_ESTIMATE: '{"tokens":10}' }
              : {}),
          }
        : {},
      ["--effect-host", effects],
    );
    const directory = join(root, "operations");
    const journal = new OperationJournal(directory);
    close.push(() => journal.close());
    const policy = new SentinelPolicy({
      url: sentinel.url,
      token: sentinel.client,
      project: "fixture-project",
      actor: "fixture-actor",
    });
    const budget = {
      policy,
      heartbeatSeconds: 3,
      ...(runnerOwned ? { incidentAction: "cancel" as const } : {}),
    };
    const control = new WorkflowControl({
      journal,
      scope,
      route: {
        id: "runner",
        request: runner.request,
        preserveSubmissionKeys: runnerOwned,
      },
      jobBudget: {
        ...budget,
        incidentChildren: childBudget,
        incidentDeadlines: wallDeadline,
        incidentUsage: usage,
      },
    });
    const submission = {
      key,
      workflow: {
        format: "aixand.chat-workflow",
        version: 2,
        name: "Incident notification test",
        profile: "work",
        project_id: "00000000-0000-4000-8000-000000000020",
        origin_chat_id: "00000000-0000-4000-8000-000000000010",
        steps: [{ id: "review", title: "Review", instruction: "Review." }],
        delivery_step: "review",
      },
    };
    if (runnerOwned) {
      await control.reconcileJobBudgets();
      expect(
        journal.runnerIncidentHome(scope, "runner", policy.enforcementIdentity),
      ).toEqual(expect.any(String));
    }
    const { job } = childBudget
      ? { job: await startIncidentChild(runner, submission) }
      : runnerOwned
        ? ((await runner.request({ op: "submit", submission })) as {
            job: { id: string };
          })
        : await control.submit(submission);
    await vi.waitFor(() => expect(effectCalls).toContain("start"));
    const decisionId = await vi.waitFor(async () => {
      if (runnerOwned) {
        const view = (await runner.request({
          op: "inspect_workflow_budget_job",
          id: job.id,
        })) as { decision_id: string | null };
        expect(view.decision_id).toEqual(expect.any(String));
        expect(control.listOperations().operations).toEqual([]);
        return view.decision_id;
      }
      const status = await control.lookup(key);
      expect(status?.reference.runDecisionId).toEqual(expect.any(String));
      return status?.reference.runDecisionId;
    });
    const stopped = once(runner.child, "exit");
    runner.child.kill("SIGKILL");
    await stopped;
    if (usage) {
      const report = await fetch(`${sentinel.url}/v1/token-usage`, {
        method: "POST",
        headers: {
          authorization: `Bearer ${sentinel.meter}`,
          "content-type": "application/json",
        },
        body: JSON.stringify({
          schema_version: 1,
          decision_id: decisionId,
          receipt_id: "offline-child-usage",
          input_tokens: 11,
          output_tokens: 0,
        }),
      });
      expect(report.status).toBe(200);
    }

    const openLocal = () =>
      openLocalWorkflowControl({
        directory,
        scope,
        route: {
          id: "runner",
          socket: runner.socket,
          preserveSubmissionKeys: runnerOwned,
        },
        jobBudget: budget,
      });
    vi.stubEnv("CONDUCTOR_SENTINEL_INCIDENT_CARRIER_URL", carrierOrigin);
    vi.stubEnv("CONDUCTOR_SENTINEL_INCIDENT_CARRIER_CREDENTIALS", credentials);
    vi.stubEnv(
      "CONDUCTOR_SENTINEL_INCIDENT_CARRIER_DETAIL",
      referenceOnly ? "reference" : undefined,
    );
    vi.stubEnv(
      "CONDUCTOR_SENTINEL_INCIDENT_CARRIER_RECIPIENT",
      recipient.address,
    );
    vi.stubEnv(
      "CONDUCTOR_SENTINEL_WORKFLOW_CHILD_INCIDENTS",
      childBudget ? "1" : undefined,
    );
    vi.stubEnv(
      "CONDUCTOR_SENTINEL_WORKFLOW_DEADLINE_INCIDENTS",
      wallDeadline ? "1" : undefined,
    );
    vi.stubEnv(
      "CONDUCTOR_SENTINEL_WORKFLOW_USAGE_INCIDENTS",
      usage ? "1" : undefined,
    );
    try {
      let local = openLocal();
      close.push(() => local.close());
      const headers = {
        authorization: `Bearer ${sentinel.operator}`,
        "content-type": "application/json",
      };
      const pendingApproval = async (operation: string) =>
        vi.waitFor(
          async () => {
            const list = await (
              await fetch(`${sentinel.url}/v1/approvals`, { headers })
            ).json();
            const item = list.find(
              (row: { request: { operation: string } }) =>
                row.request.operation === operation,
            );
            expect(item?.approval_id).toEqual(expect.any(String));
            return item;
          },
          { timeout: runnerOwned ? 36_000 : 8_000, interval: 80 },
        );
      const review = async (approvalId: string) => {
        expect(await inbox()).toEqual([]);
        expect(
          (
            await fetch(`${sentinel.url}/v1/approvals/${approvalId}/review`, {
              headers,
              method: "POST",
              body: JSON.stringify({ resolution: "approved" }),
            })
          ).status,
        ).toBe(200);
      };
      const acknowledge = async (incidentId: string) => {
        expect(
          (
            await fetch(
              `${sentinel.url}/v1/incidents/${incidentId}/acknowledge`,
              {
                headers,
                method: "POST",
                body: "{}",
              },
            )
          ).status,
        ).toBe(200);
      };
      if (blocked) {
        const db = openPrivateDatabase(directory, "operations.sqlite3");
        close.push(() => db.close());
        await vi.waitFor(
          () => {
            expect(
              db
                .prepare(
                  "SELECT state, content FROM operation_incident_notices",
                )
                .all(),
            ).toEqual([{ state: "denied", content: "" }]);
          },
          { timeout: 10_000, interval: 80 },
        );
        expect(accepted()).toBe(0);
        expect(await inbox()).toEqual([]);
        return;
      }
      const policyApproval = await pendingApproval(
        usage
          ? "workflow.usage_notify"
          : wallDeadline
            ? "workflow.deadline_notify"
            : "workflow.incident_notify",
      );
      if (childBudget && !referenceOnly)
        expect(policyApproval.request.parameters).toMatchObject({
          budget_operation: "runner.child.run",
        });
      const incidentId = policyApproval.request.parameters.incident_id;
      const reference = {
        event: "workflow.incident_review_requested",
        incident_id: incidentId,
      };
      if (referenceOnly) {
        expect(policyApproval.request.parameters).toMatchObject({
          notice_detail: "reference",
          notice_digest: createHash("sha256")
            .update(JSON.stringify(reference))
            .digest("hex"),
        });
        expect(policyApproval.request.parameters).not.toHaveProperty("usage");
        expect(policyApproval.request.parameters).not.toHaveProperty(
          "budget_operation",
        );
        const mode = "CONDUCTOR_SENTINEL_INCIDENT_CARRIER_DETAIL";
        const original = openCarrierIncidentNotices()?.route;
        if (!original) throw new Error("Missing reference route");
        expect(() =>
          openCarrierIncidentNotices({ ...process.env, [mode]: "invalid" }),
        ).toThrow(/reference or evidence/);
        local.close();
        vi.stubEnv(mode, "evidence");
        expect(openCarrierIncidentNotices()?.route).not.toBe(original);
        local = openLocal();
        await review(policyApproval.approval_id);
        await local.control.reconcileIncidentNotices();
        expect(accepted()).toBe(0);
        expect(
          journal.pendingIncidentNotices(scope, "runner", original, 0, 10),
        ).toMatchObject([
          {
            incidentId,
            state: "queued",
            policyApprovalId: policyApproval.approval_id,
          },
        ]);
        local.close();
        vi.stubEnv(mode, "reference");
        local = openLocal();
      } else await review(policyApproval.approval_id);
      const carrierApproval = await pendingApproval("carrier.message.send");
      if (scenario === "acknowledged before delivery")
        await acknowledge(incidentId);
      await review(carrierApproval.approval_id);
      const notice = openPrivateDatabase(directory, "operations.sqlite3");
      close.push(() => notice.close());
      const readNotice = () =>
        notice
          .prepare(`
        SELECT state, receipt_id, decision_id, content FROM operation_incident_notices WHERE incident_id = ?
      `)
          .get(incidentId);
      if (scenario === "acknowledged before delivery") {
        await vi.waitFor(
          () =>
            expect(readNotice()).toMatchObject({
              state: "checking_receipt",
              content: expect.stringContaining(incidentId),
              receipt_id: null,
            }),
          {
            timeout: 8_000,
            interval: 80,
          },
        );
        expect(accepted()).toBe(0);
        expect(await inbox()).toEqual([]);
        return;
      }
      await vi.waitFor(() => expect(accepted()).toBe(1), {
        timeout: 8_000,
        interval: 80,
      });
      const [message] = await inbox();
      expect(message).toMatchObject({
        sender: "incident-source",
        recipient: "incident-operator",
      });
      const content = JSON.parse(message.content);
      if (referenceOnly) expect(content).toEqual(reference);
      else
        expect(content).toMatchObject({
          event: usage
            ? "workflow.usage_review_requested"
            : wallDeadline
              ? "workflow.deadline_review_requested"
              : "workflow.heartbeat_review_requested",
          run_decision_id: decisionId,
          job_id: job.id,
          incident_id: incidentId,
          ...(childBudget ? { budget_operation: "runner.child.run" } : {}),
        });
      if (wallDeadline) {
        expect(content.wall_deadline_at).toEqual(expect.any(String));
        expect(content.last_heartbeat_sequence).toBeUndefined();
      }
      if (usage && !referenceOnly) {
        expect(content).toMatchObject({
          usage_detected_at: expect.any(String),
          usage: [{ metric: "tokens", authorized: "10", observed: "11" }],
        });
        expect(content.last_heartbeat_sequence).toBeUndefined();
      }
      local.close();
      await acknowledge(incidentId);
      local = openLocal();
      await vi.waitFor(
        () =>
          expect(readNotice()).toMatchObject({
            state: "delivered",
            content: "",
            receipt_id: message.id,
            decision_id: expect.any(String),
          }),
        { timeout: 8_000, interval: 80 },
      );
      expect(accepted()).toBe(1);
      expect(await inbox()).toEqual([message]);
    } finally {
      vi.unstubAllEnvs();
    }
  },
  55_000,
);

test.skipIf(!binary || !sentinelPython || !carrierPython)(
  "delivers one project budget threshold notice through both approvals after Runner stops",
  async () => {
    if (!sentinelPython)
      throw new Error("Configure the Sentinel fixture interpreter.");
    const root = await scratch();
    const sentinel = await startSentinel(root, 10);
    functionExit.push(sentinel.close);
    const carrier = await startNoticeCarrier(root, sentinel);
    const scope = "workspace:budget-threshold";
    const operation = "budget.threshold_notify";
    const prefix = "CONDUCTOR_SENTINEL_BUDGET_CARRIER";
    vi.stubEnv(`${prefix}_URL`, carrier.url);
    vi.stubEnv(`${prefix}_CREDENTIALS`, carrier.credentials);
    vi.stubEnv(`${prefix}_RECIPIENT`, carrier.recipient.address);
    try {
      const notificationOwner = openCarrierIncidentNotices(process.env, prefix);
      if (!notificationOwner)
        throw new Error("Configure the budget notice owner.");
      execFileSync(sentinelPython, [
        "-c",
        `
import sys
from pathlib import Path
from sentinel import Sentinel

home, scope, route, recipient, operation = sys.argv[1:]
sentinel = Sentinel(Path(home) / "sentinel.sqlite3")
project = "fixture-project"
sentinel.set_budget_thresholds(
    project, actor="fixture-actor", scope=scope, route=route, recipient=recipient,
    levels=[{"metric":"tokens", "period":"day", "basis":"committed", "percent":50}],
    reason="Observe committed workflow tokens.",
)
policy = {
    "schema_version": 1, "id": "budget-threshold-review", "operation": operation,
    "scope": {"type": "project", "id": project},
    "rules": [{"id": "review-budget-notice", "effect":"REQUIRE_APPROVAL", "independent_reviewer": True,
        "reason": "Review the precise project notice and route.", "when": {"all": [
            {"field": "context.metric", "op": "eq", "value": "tokens"},
            {"field": "context.recipient", "op": "eq", "value": recipient},
        ]}}],
}
draft = sentinel.save_draft(policy)
sentinel.publish(policy["id"], expected_generation=draft["draft_generation"])
`,
        root,
        scope,
        notificationOwner.route,
        carrier.recipient.address,
        operation,
      ]);
      const effects = join(root, "budget-effects.sock");
      let killingRunner = false;
      await workflowEffectOwner(
        effects,
        ({ op, args }) => ({
          ok: true,
          data:
            op === "start" || op === "inspect"
              ? { state: "running" }
              : {
                  valid: true,
                  ...workflowStopReceipt(op, args),
                },
        }),
        (cleanup) => functionExit.push(cleanup),
        () => killingRunner,
      );
      const runner = await start(join(root, "runner"), {}, [
        "--effect-host",
        effects,
      ]);
      const policy = new SentinelPolicy({
        url: sentinel.url,
        token: sentinel.client,
        project: "fixture-project",
        actor: "fixture-actor",
      });
      const open = (submit = false) =>
        openLocalWorkflowControl({
          directory: join(root, "operations"),
          scope,
          policy,
          route: { id: "runner", socket: runner.socket },
          reconcileInBackground: false,
          ...(submit
            ? {
                jobBudget: {
                  policy,
                  heartbeatSeconds: 3,
                  usageEstimate: { tokens: 6 },
                },
              }
            : {}),
        });
      let host = open(true);
      close.push(() => host.close());
      const result = await host.control.submit({
        key: "budget-notice-workflow",
        workflow: {
          format: "aixand.chat-workflow",
          version: 2,
          name: "Threshold notice workflow",
          profile: "work",
          project_id: "00000000-0000-4000-8000-000000000020",
          origin_chat_id: "00000000-0000-4000-8000-000000000010",
          steps: [{ id: "work", title: "Work", instruction: "Wait." }],
          delivery_step: "work",
        },
      });
      await vi.waitFor(async () => {
        expect(
          await runner.request({ op: "inspect", id: result.job.id }),
        ).toMatchObject({ state: "running" });
      });
      const stopped = once(runner.child, "exit");
      killingRunner = true;
      runner.child.kill("SIGKILL");
      await stopped;
      host.close();
      host = open();
      const headers = {
        authorization: `Bearer ${sentinel.operator}`,
        "content-type": "application/json",
      };
      async function approve(name: string) {
        expect(await carrier.inbox()).toEqual([]);
        const response = await fetch(`${sentinel.url}/v1/approvals`, {
          headers,
        });
        const approvals = await response.json();
        const approval = approvals.find(
          (entry: { request: { operation: string } }) =>
            entry.request.operation === name,
        );
        expect(approval).toMatchObject({
          approval_id: expect.any(String),
          status: "pending",
        });
        const reviewed = await fetch(
          `${sentinel.url}/v1/approvals/${approval.approval_id}/review`,
          {
            method: "POST",
            headers,
            body: JSON.stringify({ resolution: "approved" }),
          },
        );
        expect(reviewed.status, await reviewed.text()).toBe(200);
      }
      expect(await host.control.reconcileBudgetNotices()).toMatchObject({
        unavailable: 0,
      });
      await approve(operation);
      expect(await host.control.reconcileBudgetNotices()).toMatchObject({
        unavailable: 0,
      });
      host.close();
      host = open();
      await approve("carrier.message.send");
      expect(await host.control.reconcileBudgetNotices()).toMatchObject({
        unavailable: 1,
      });
      expect(carrier.accepted()).toBe(1);
      host.close();
      host = open();
      expect(await host.control.reconcileBudgetNotices()).toMatchObject({
        unavailable: 0,
      });
      const messages = await carrier.inbox();
      expect(messages).toHaveLength(1);
      expect(JSON.parse(messages[0].content)).toMatchObject({
        event: "budget.threshold_reached",
        project_id: "fixture-project",
        metric: "tokens",
        basis: "committed",
        percent: 50,
        used: "0",
        reserved: "6",
        limit: "10",
        window: { kind: "day" },
      });
      const response = await fetch(
        `${sentinel.url}/v1/budget-threshold-notices`,
        { headers },
      );
      expect(await response.json()).toMatchObject({
        notices: [{ receipt_id: messages[0].id }],
      });
      await host.control.reconcileBudgetNotices();
      expect(carrier.accepted()).toBe(1);
    } finally {
      vi.unstubAllEnvs();
    }
  },
  25_000,
);

test
  .skipIf(!sentinelPython || !carrierPython)
  .each(["rolling spend", "heartbeat gap", "resolved heartbeat gap"])(
  "reconciles a reviewed project %s notice through Carrier",
  async (signal) => {
    const monitoring = signal !== "rolling spend";
    const recoversEarly = signal === "resolved heartbeat gap";
    if (!sentinelPython)
      throw new Error("Configure the Sentinel fixture interpreter.");
    const root = await scratch();
    const marker = join(root, "spend-burst-ended");
    const sentinel = await startSentinel(root, undefined, {
      clock: {
        before: "2026-12-16T12:00:00Z",
        after: "2026-12-16T12:02:00Z",
        marker,
      },
    });
    functionExit.push(sentinel.close);
    const carrier = await startNoticeCarrier(root, sentinel);
    const scope = "workspace:rolling-budget-notices";
    const prefix = monitoring
      ? "CONDUCTOR_SENTINEL_MONITORING_CARRIER"
      : "CONDUCTOR_SENTINEL_BUDGET_CARRIER";
    vi.stubEnv(`${prefix}_URL`, carrier.url);
    vi.stubEnv(`${prefix}_CREDENTIALS`, carrier.credentials);
    vi.stubEnv(`${prefix}_RECIPIENT`, carrier.recipient.address);
    try {
      const owner = openCarrierIncidentNotices(process.env, prefix);
      if (!owner) throw new Error("Configure the budget notice route.");
      execFileSync(sentinelPython, [
        "-c",
        monitoring
          ? `import sys
from sentinel import Sentinel
database, scope, route, recipient = sys.argv[1:]
s = Sentinel(database)
project = "fixture-project"
s.set_job_limit(project, 1)
s.configure_monitoring(project, actor="fixture-actor", operator="fixture-reviewer", scope=scope,
    route=route, recipient=recipient, thresholds={"heartbeat_gaps":1}, reason="Monitor silent jobs.")
policy = {"schema_version":1,"id":"review-heartbeat-alert","operation":"monitoring.notify",
    "scope":{"type":"project","id":project},
    "rules":[{"id":"review-operator-alert","effect":"REQUIRE_APPROVAL","independent_reviewer":True,
        "reason":"Review the exact project alert.", "when":{"all":[
            {"field":"context.metric","op":"eq","value":"heartbeat_gaps"},
            {"field":"context.recipient","op":"eq","value":recipient}]}}]}
draft=s.save_draft(policy)
s.publish(policy["id"], expected_generation=draft["draft_generation"])
`
          : `import sys
from sentinel import Sentinel
database, scope, route, recipient = sys.argv[1:]
s = Sentinel(database)
project = "fixture-project"
s.set_daily_cost_budget(project, "USD", "100")
s.set_budget_thresholds(project, actor="fixture-actor", scope=scope, route=route, recipient=recipient,
    levels=[{"metric":"cost", "period":"rolling", "basis":"measured", "window_seconds":60, "percent":30}],
    reason="Notify finance when finalized spending bursts.")
policy = {"schema_version": 1, "id": "rolling-spend-notify", "operation": "budget.threshold_notify",
    "scope": {"type":"project", "id":project},
    "rules": [{"id":"review-rolling-spend", "effect":"REQUIRE_APPROVAL", "independent_reviewer":True,
               "reason":"Review the exact spend burst and recipient.", "when":{"all":[
                   {"field":"context.period", "op":"eq", "value":"rolling"},
                   {"field":"context.window_seconds", "op":"eq", "value":60},
                   {"field":"context.recipient", "op":"eq", "value":recipient},
               ]}}]}
draft = s.save_draft(policy)
s.publish(policy["id"], expected_generation=draft["draft_generation"])
`,
        join(root, "sentinel.sqlite3"),
        scope,
        owner.route,
        owner.recipient,
      ]);
      const policy = new SentinelPolicy({
        url: sentinel.url,
        token: sentinel.client,
        actor: "fixture-actor",
        project: "fixture-project",
      });
      const run = await policy.reserveJob(
        {
          operationKey: "rolling-notice-metered-run",
          target: "rolling-notice-metered-run",
          scope,
          route: "budget-notice-meter",
          intentDigest: "a".repeat(64),
          context: { conductor_operation: "workflow.submit" },
        },
        "rolling-notice-metered-run",
      );
      expect(await policy.reportRun(run, "started", 1)).toBe(true);
      if (!monitoring) {
        const meter = await fetch(`${sentinel.url}/v1/cost-usage`, {
          method: "POST",
          headers: {
            authorization: `Bearer ${sentinel.meter}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({
            schema_version: 1,
            decision_id: run,
            receipt_id: "spend-burst",
            currency: "USD",
            amount: "31",
          }),
        });
        expect(meter.status).toBe(200);
      }
      const open = () =>
        openLocalWorkflowControl({
          directory: join(root, "operations"),
          scope,
          policy,
          route: { id: "runner", socket: join(root, "unused-runner.sock") },
          reconcileInBackground: false,
        });
      let host = open();
      close.push(() => host.close());
      const poll = () =>
        monitoring
          ? host.control.reconcileMonitoringAlerts()
          : host.control.reconcileBudgetNotices();
      if (monitoring) {
        expect(await poll()).toMatchObject({ unavailable: 0 });
        await writeFile(marker, "heartbeat overdue");
      }
      const headers = {
        authorization: `Bearer ${sentinel.operator}`,
        "content-type": "application/json",
      };
      const review = async (operation: string) => {
        const pending = await fetch(`${sentinel.url}/v1/approvals`, {
          headers,
        });
        expect(pending.status).toBe(200);
        const approvals = await pending.json();
        const approval = approvals.find(
          (entry: { request: { operation: string }; status: string }) =>
            entry.request.operation === operation && entry.status === "pending",
        );
        expect(approval?.approval_id).toEqual(expect.any(String));
        if (operation === "monitoring.notify") {
          expect(approval.request.context).toMatchObject({
            metric: "heartbeat_gaps",
            value: 1,
            threshold: 1,
            recipient: owner.recipient,
            owner_route: owner.route,
            conductor_scope: scope,
          });
        }
        const response = await fetch(
          `${sentinel.url}/v1/approvals/${approval.approval_id}/review`,
          {
            method: "POST",
            headers,
            body: JSON.stringify({ resolution: "approved" }),
          },
        );
        expect(response.status).toBe(200);
      };
      expect(await poll()).toMatchObject({
        unavailable: 0,
      });
      expect(await carrier.inbox()).toEqual([]);
      await review(
        monitoring ? "monitoring.notify" : "budget.threshold_notify",
      );
      await poll();
      expect(await carrier.inbox()).toEqual([]);
      await review("carrier.message.send");
      if (recoversEarly) {
        expect(await policy.reportRun(run, "succeeded", 2)).toBe(true);
        expect(await poll()).toMatchObject({ unavailable: 0 });
        expect(await poll()).toMatchObject({ unavailable: 0 });
        expect(carrier.accepted()).toBe(0);
        expect(await carrier.inbox()).toEqual([]);
        const alerts = await fetch(`${sentinel.url}/v1/monitoring-alerts`, {
          headers,
        });
        expect(await alerts.json()).toMatchObject({
          metrics: { heartbeat_gaps: 0 },
          notices: [{ resolved_at: expect.any(String), receipt_id: null }],
        });
        return;
      }
      if (!monitoring) await writeFile(marker, "elapsed");
      expect(await poll()).toMatchObject({
        unavailable: 1,
      });
      expect(carrier.accepted()).toBe(1);
      if (monitoring)
        expect(await policy.reportRun(run, "succeeded", 2)).toBe(true);
      host.close();
      host = open();
      expect(await poll()).toMatchObject({
        unavailable: 0,
      });
      const messages = await carrier.inbox();
      expect(messages).toHaveLength(1);
      expect(JSON.parse(messages[0].content)).toMatchObject(
        monitoring
          ? {
              event: "monitoring.threshold_reached",
              project_id: "fixture-project",
              metric: "heartbeat_gaps",
              threshold: 1,
              value: 1,
            }
          : {
              event: "budget.threshold_reached",
              period: "rolling",
              window_seconds: 60,
              window: {
                kind: "rolling",
                ends_at: "2026-12-16T12:00:00.000000+00:00",
              },
              currency: "USD",
              used: "31000000",
              limit: "100000000",
            },
      );
      const notices = await fetch(
        `${sentinel.url}/v1/${monitoring ? "monitoring-alerts" : "budget-threshold-notices"}`,
        { headers },
      );
      expect(await notices.json()).toMatchObject({
        notices: [
          {
            receipt_id: messages[0].id,
            ...(monitoring ? { resolved_at: expect.any(String) } : {}),
          },
        ],
      });
      await poll();
      expect(carrier.accepted()).toBe(1);
    } finally {
      vi.unstubAllEnvs();
    }
  },
  process.platform === "win32" ? 90_000 : 35_000,
);

test
  .skipIf(!sentinelPython || !carrierPython)
  .each([
    "reviewed before sending",
    "superseded workflow review",
    "rotated to a new backup and recovered by a new worker",
    "stored before the Carrier reply was lost",
  ])(
  "escalates the exact scoped approval with a notice %s",
  async (scenario) => {
    if (!sentinelPython)
      throw new Error("Configure the Sentinel fixture interpreter.");
    const root = await scratch();
    const sentinel = await startSentinel(root);
    functionExit.push(sentinel.close);
    const carrier = await startNoticeCarrier(root, sentinel);
    const scope = "workspace:approval-escalation";
    const prefix = "CONDUCTOR_SENTINEL_APPROVAL_ESCALATION_CARRIER";
    vi.stubEnv(`${prefix}_URL`, carrier.url);
    vi.stubEnv(`${prefix}_CREDENTIALS`, carrier.credentials);
    vi.stubEnv(`${prefix}_RECIPIENT`, carrier.recipient.address);
    try {
      const owner = openCarrierIncidentNotices(process.env, prefix);
      if (!owner)
        throw new Error("Configure the exact approval escalation route.");
      const superseded = scenario === "superseded workflow review";
      const rotation =
        scenario === "rotated to a new backup and recovered by a new worker";
      const operation =
        superseded || rotation ? "job.run" : "fixture.escalation_request";
      execFileSync(sentinelPython, [
        "-c",
        `
import sys
from pathlib import Path
from sentinel import Sentinel

home, scope, route, recipient, operation = sys.argv[1:]
sentinel = Sentinel(Path(home) / "sentinel.sqlite3")
project = "fixture-project"
sentinel.set_approval_escalation(
    project, worker="fixture-actor", backup="fixture-reviewer", scope=scope,
    route=route, recipient=recipient, delay=1, reason="Notify the designated backup.",
)
policy = {
    "schema_version": 1, "id": "escalation-fixture", "operation": operation,
    "scope": {"type": "project", "id": project},
    "rules": [{
        "id": "review-protected-intent", "effect": "REQUIRE_APPROVAL",
        "independent_reviewer": True, "reason": "private review reason",
        "when": {"field": "context.note", "op": "exists"},
    }],
}
draft = sentinel.save_draft(policy)
sentinel.publish(policy["id"], expected_generation=draft["draft_generation"])
`,
        root,
        scope,
        owner.route,
        owner.recipient,
        operation,
      ]);
      const policy = new SentinelPolicy({
        url: sentinel.url,
        token: sentinel.client,
        project: "fixture-project",
        actor: "fixture-actor",
      });
      const open = (connection = policy, target?: typeof owner) => {
        const host = openLocalWorkflowControl({
          directory: join(root, "operations"),
          scope,
          policy: connection,
          ...(target
            ? { approvalEscalations: { policy: connection, owner: target } }
            : {}),
          route: { id: "runner", socket: join(root, "unused-runner.sock") },
          reconcileInBackground: false,
        });
        close.push(host.close);
        return host;
      };
      const clientHeaders = {
        authorization: `Bearer ${sentinel.client}`,
        "content-type": "application/json",
      };
      const operatorHeaders = {
        authorization: `Bearer ${sentinel.operator}`,
        "content-type": "application/json",
      };
      const request = {
        schema_version: 1,
        operation,
        resource_id: "private-target",
        parameters: {
          operation_key: "private-intent",
          note: "private parameters",
        },
        context: {
          note: "private context",
          ...(operation === "job.run"
            ? { conductor_operation: "workflow.submit" }
            : {}),
        },
      };
      const evaluate = async (extra?: object) => {
        const response = await fetch(`${sentinel.url}/v1/evaluate`, {
          method: "POST",
          headers: clientHeaders,
          body: JSON.stringify({ request, ...extra }),
        });
        expect(response.status).toBe(200);
        return response.json();
      };
      const result = await evaluate();
      expect(result).toMatchObject({
        effect: "REQUIRE_APPROVAL",
        approval: {
          approval_id: expect.any(String),
          expires_at: expect.any(String),
        },
      });
      const id = result.approval.approval_id;
      const review = (approvalId: string, headers = operatorHeaders) =>
        fetch(`${sentinel.url}/v1/approvals/${approvalId}/review`, {
          method: "POST",
          headers,
          body: JSON.stringify({ resolution: "approved" }),
        });
      const inspect = async (headers = operatorHeaders) => {
        const response = await fetch(
          `${sentinel.url}/v1/approval-escalations`,
          {
            headers,
          },
        );
        expect(response.status).toBe(200);
        return (await response.json()).notices;
      };
      expect((await review(id, clientHeaders)).status).toBe(403);
      if (rotation) {
        const initial = await vi.waitFor(
          async () => {
            const page = await policy.pendingApprovalEscalations(
              scope,
              owner.route,
              0,
              1,
            );
            expect(page).toMatchObject({
              next_after: expect.any(Number),
              notices: [{ approval_id: id, dispatch_at: null }],
            });
            if (!page?.next_after)
              throw new Error("Missing cursor for the original notice.");
            return page.next_after;
          },
          { timeout: 8_000, interval: 150 },
        );
        const destination = openCarrierIncidentNotices(
          {
            ...process.env,
            [`${prefix}_RECIPIENT`]: carrier.backup.address,
          },
          prefix,
        );
        if (!destination) throw new Error("Configure the replacement mailbox.");
        const { reviewer, worker } = JSON.parse(
          execFileSync(
            sentinelPython,
            [
              "-c",
              `import json, sys
from sentinel import Sentinel
sentinel = Sentinel(sys.argv[1])
project = "fixture-project"
reviewer = sentinel.issue_credential(project, "replacement-reviewer", "operator")
worker = sentinel.issue_credential(project, "replacement-worker", "client")
for credential in sentinel.list_credentials(project_id=project):
    if credential["actor_id"] == "fixture-reviewer":
        sentinel.revoke_credential(credential["id"])
current = sentinel.get_policy("carrier-incident-operator")
policy = current["draft"]
rule, = policy["rules"]
recipient, = [item for item in rule["when"]["all"] if item["field"] == "context.recipient"]
recipient.update(op="in", value=[recipient["value"], sys.argv[2]])
draft = sentinel.save_draft(policy, expected_generation=current["draft_generation"])
sentinel.publish(policy["id"], expected_generation=draft["draft_generation"])
print(json.dumps({"reviewer": reviewer["token"], "worker": worker["token"]}))`,
              join(root, "sentinel.sqlite3"),
              destination.recipient,
            ],
            { encoding: "utf8" },
          ),
        );
        const configure = (actor: string) =>
          execFileSync(sentinelPython, [
            "-m",
            "sentinel.cli",
            "--db",
            join(root, "sentinel.sqlite3"),
            "approval",
            "escalation",
            "configure",
            "--project",
            "fixture-project",
            "--worker",
            actor,
            "--backup-operator",
            "replacement-reviewer",
            "--scope",
            scope,
            "--route",
            destination.route,
            "--recipient",
            destination.recipient,
            "--delay-seconds",
            "1",
            "--reason",
            "Rotate backup escalation authority",
          ]);
        const backupHeaders = {
          ...operatorHeaders,
          authorization: `Bearer ${reviewer}`,
        };
        configure("fixture-actor");
        expect(
          await policy.pendingApprovalEscalations(scope, owner.route, 0, 10),
        ).toEqual({
          notices: [],
          next_after: 0,
        });
        const sending = open(policy, destination);
        const carrierApproval = await vi.waitFor(
          async () => {
            expect(
              await sending.control.reconcileApprovalEscalations(initial),
            ).toMatchObject({ unavailable: 0 });
            const notices = await inspect(backupHeaders);
            expect(notices).toEqual([
              expect.objectContaining({
                approval_id: id,
                recipient: destination.recipient,
                expires_at: result.approval.expires_at,
                owner_approval_id: expect.any(String),
              }),
            ]);
            return notices[0].owner_approval_id;
          },
          { timeout: 8_000, interval: 150 },
        );
        expect((await review(carrierApproval, backupHeaders)).status).toBe(200);
        expect(
          await sending.control.reconcileApprovalEscalations(),
        ).toMatchObject({ unavailable: 1 });
        expect(carrier.accepted()).toBe(1);
        sending.close();

        configure("replacement-worker");
        const successor = new SentinelPolicy({
          url: sentinel.url,
          token: worker,
          project: "fixture-project",
          actor: "replacement-worker",
        });
        const resumed = open(successor, destination);
        expect(
          await resumed.control.reconcileApprovalEscalations(),
        ).toMatchObject({ unavailable: 0 });
        const [message] = await carrier.inbox(carrier.backup);
        expect(message).toMatchObject({
          recipient: destination.recipient,
          message_id: `approval-escalation-${id}`,
        });
        expect(await inspect(backupHeaders)).toEqual([
          expect.objectContaining({ approval_id: id, receipt_id: message.id }),
        ]);
        expect(await carrier.inbox()).toEqual([]);
        expect(
          await resumed.control.reconcileApprovalEscalations(),
        ).toMatchObject({ unavailable: 0 });
        expect(carrier.accepted()).toBe(1);
        expect((await review(id, backupHeaders)).status).toBe(200);
        const launch = {
          approval_id: id,
          evaluation_key: "admit-workflow-after-rotation",
          start_timeout_seconds: 30,
        };
        const admitted = await evaluate(launch);
        expect(admitted).toMatchObject({
          started: true,
          reason: "approval_redeemed",
        });
        expect(await evaluate(launch)).toEqual(admitted);
        return;
      }
      let host = open();
      let carrierApproval: string | undefined;
      await vi.waitFor(
        async () => {
          expect(await host.control.reconcileApprovalEscalations()).toEqual({
            nextAfter: 0,
            unavailable: 0,
          });
          const notices = await inspect();
          expect(notices).toEqual([
            expect.objectContaining({
              approval_id: id,
              owner_approval_id: expect.any(String),
            }),
          ]);
          carrierApproval = notices[0].owner_approval_id;
        },
        { timeout: 6_000, interval: 100 },
      );
      if (!carrierApproval)
        throw new Error("Carrier did not request its own review.");
      expect(carrierApproval).not.toBe(id);
      expect(await carrier.inbox()).toEqual([]);
      expect((await review(carrierApproval)).status).toBe(200);
      host.close();
      host = open();
      if (superseded) {
        await reviseWorkflowBudgetReview(
          root,
          "review-protected-intent",
          "escalation-fixture",
        );
        const replacement = await evaluate({
          approval_id: id,
          evaluation_key: "replace-review",
        });
        expect(replacement).toMatchObject({
          effect: "REQUIRE_APPROVAL",
          approval_id: expect.any(String),
        });
        expect(replacement.approval_id).not.toBe(id);
        expect((await review(id)).status).toBe(409);
        const replacementCarrierApproval = await vi.waitFor(
          async () => {
            expect(
              await host.control.reconcileApprovalEscalations(),
            ).toMatchObject({ unavailable: 0 });
            expect(carrier.accepted()).toBe(0);
            const notices = await inspect();
            expect(notices).toContainEqual(
              expect.objectContaining({
                approval_id: replacement.approval_id,
                owner_approval_id: expect.any(String),
              }),
            );
            return notices.find(
              (notice: { approval_id: string }) =>
                notice.approval_id === replacement.approval_id,
            ).owner_approval_id;
          },
          { timeout: 8_000, interval: 150 },
        );
        expect((await review(replacementCarrierApproval)).status).toBe(200);
        await vi.waitFor(
          async () => {
            await host.control.reconcileApprovalEscalations();
            expect(
              (await carrier.inbox()).map(({ message_id }) => message_id),
            ).toEqual([`approval-escalation-${replacement.approval_id}`]);
            expect(await inspect()).toContainEqual(
              expect.objectContaining({
                approval_id: replacement.approval_id,
                receipt_id: expect.any(Number),
              }),
            );
          },
          { timeout: 8_000, interval: 150 },
        );
        expect((await review(replacement.approval_id)).status).toBe(200);
        const admission = {
          approval_id: replacement.approval_id,
          evaluation_key: "admit-newly-reviewed-workflow",
          start_timeout_seconds: 30,
        };
        const accepted = await evaluate(admission);
        expect(accepted).toMatchObject({ effect: "ALLOW", started: true });
        expect(await evaluate(admission)).toEqual(accepted);
        return;
      }
      if (scenario === "reviewed before sending") {
        expect((await review(id)).status).toBe(200);
        expect(await host.control.reconcileApprovalEscalations()).toMatchObject(
          { unavailable: 0 },
        );
        expect(carrier.accepted()).toBe(0);
        expect(await carrier.inbox()).toEqual([]);
        return;
      }
      expect(await host.control.reconcileApprovalEscalations()).toMatchObject({
        unavailable: 1,
      });
      expect(carrier.accepted()).toBe(1);
      expect((await review(id)).status).toBe(200);
      const [message] = await carrier.inbox();
      expect(message).toMatchObject({
        sender: "incident-source",
        recipient: owner.recipient,
        message_id: `approval-escalation-${id}`,
      });
      expect(JSON.parse(message.content)).toEqual({
        event: "approval.backup_review_requested",
        project_id: "fixture-project",
        approval_id: id,
        expires_at: result.approval.expires_at,
      });
      host.close();
      host = open();
      expect(await host.control.reconcileApprovalEscalations()).toMatchObject({
        unavailable: 0,
      });
      expect(await inspect()).toEqual([
        expect.objectContaining({ approval_id: id, receipt_id: message.id }),
      ]);
      expect(await host.control.reconcileApprovalEscalations()).toMatchObject({
        unavailable: 0,
      });
      expect(carrier.accepted()).toBe(1);
      expect(await carrier.inbox()).toEqual([message]);
    } finally {
      vi.unstubAllEnvs();
    }
  },
  process.platform === "win32" ? 90_000 : 40_000,
);

test.skipIf(!binary || !irCli || !sentinelPython)(
  "caps Conductor human-wait review and recovers an exact response after lost replies",
  async () => {
    if (!irCli) throw new Error("Configure the workflow IR CLI.");
    const root = await scratch();
    const home = join(root, "runner");
    const runner = await start(home);
    const clock = join(root, "wait-clock");
    const before = new Date();
    const sentinel = await startSentinel(root, undefined, {
      clock: {
        before: before.toISOString(),
        after: new Date(before.getTime() + 120_000).toISOString(),
        marker: clock,
      },
    });
    functionExit.push(sentinel.close);
    const redeemedDecisions: string[] = [];
    let dropRedemption = true;
    const proxy = createServer((incoming, outgoing) => {
      void (async () => {
        const chunks: Buffer[] = [];
        for await (const chunk of incoming) chunks.push(Buffer.from(chunk));
        const body = Buffer.concat(chunks).toString();
        const upstream = await fetch(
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
        const reply = await upstream.text();
        const decision = JSON.parse(reply);
        if (decision.reason === "approval_redeemed") {
          redeemedDecisions.push(decision.decision_id);
        }
        if (
          dropRedemption &&
          ["approval_redeemed", "approval_revalidated"].includes(
            decision.reason,
          )
        )
          return outgoing.destroy();
        outgoing.writeHead(upstream.status, {
          "content-type": "application/json",
        });
        outgoing.end(reply);
      })().catch(() => outgoing.destroy());
    });
    const listening = once(proxy, "listening");
    proxy.listen(0, "127.0.0.1");
    await listening;
    functionExit.unshift(async () => {
      const expired = once(proxy, "close");
      proxy.close();
      proxy.closeAllConnections();
      await expired;
    });
    const scope = "workspace:approved-human-wait";
    const definitions = openLocalWorkflowDefinitions({
      directory: root,
      scope,
      irCliPath: irCli,
    });
    const operations = join(root, "operations");
    const journal = new OperationJournal(operations);
    close.push(
      () => definitions.close(),
      () => journal.close(),
    );
    const source = JSON.stringify(await fixture("verify"));
    const { reference: head } = await definitions.publish({
      definitionId: "head",
      source,
    });
    const { reference: child } = await definitions.publish({
      definitionId: "child",
      source,
    });
    const inputs = await fixture("inputs");
    const workflow = await prepareSubworkflows(
      {
        schema: "aixand.workflow-composition/v3",
        root: head,
        definitions: [
          {
            reference: head,
            calls: [
              {
                id: "follow",
                child,
                results: [],
                humanWait: {
                  prompt: "Release the child?",
                  responder: "local-operator",
                  timeoutMs: 60_000,
                },
                arguments: Object.keys(inputs).map((name) => ({
                  input: name,
                  value: { source: "parent_input", name },
                })),
              },
            ],
          },
          { reference: child, calls: [] },
        ],
      },
      definitions,
      localAuthoring(irCli),
    );
    let ownerWrites = 0;
    let dropOwnerReply = true;
    const route = {
      id: "runner",
      request: async (request: Parameters<typeof runner.request>[0]) => {
        const reply = await runner.request(request);
        if (request.op === "answer_human_wait") {
          ownerWrites++;
          if (dropOwnerReply)
            throw new RunnerTransportError(
              "Reply dropped",
              "runner_unavailable",
            );
        }
        return reply;
      },
    };
    const settings = {
      journal,
      definitions,
      scope,
      humanResponder: "local-operator",
      route,
    };
    const sentinelSettings = {
      url: `http://127.0.0.1:${(proxy.address() as AddressInfo).port}`,
      token: sentinel.client,
      actor: "fixture-actor",
      project: "fixture-project",
    };
    const mcp = await workflowMcp({
      CONDUCTOR_STATE_DIR: operations,
      CONDUCTOR_WORKFLOW_SCOPE: scope,
      CONDUCTOR_WORKFLOW_ROUTE: route.id,
      CONDUCTOR_WORKFLOW_RESPONDER: settings.humanResponder,
      WORKFLOW_RUNNER_HOME: home,
      CONDUCTOR_SENTINEL_URL: sentinelSettings.url,
      CONDUCTOR_SENTINEL_TOKEN: sentinelSettings.token,
      CONDUCTOR_SENTINEL_ACTOR: sentinelSettings.actor,
      CONDUCTOR_SENTINEL_PROJECT: sentinelSettings.project,
    });
    const control = new WorkflowControl({
      ...settings,
      policy: new SentinelPolicy(sentinelSettings),
    });
    await control.submit({ key, workflow, inputs });
    const wait = await vi.waitFor(async () => {
      const [wait] = (await control.humanWaits(key)).waits;
      expect(wait?.wait.state).toBe("pending");
      return wait.wait;
    });
    const answer = {
      key: "response-1",
      decision: "approve",
      comment: "Private operator comment",
    } as const;
    const required = await control
      .answerHumanWait(key, wait.id, answer)
      .catch((error) => error);
    expect(required).toMatchObject({
      code: "policy_approval_required",
      decision: { approval_id: expect.any(String) },
    });
    const approvalId = String(required.decision.approval_id);
    const retry = (retryJournal = journal) =>
      new WorkflowControl({
        ...settings,
        journal: retryJournal,
        policy: new SentinelPolicy(sentinelSettings),
      });
    await expect(
      retry().answerHumanWait(key, wait.id, answer),
    ).rejects.toMatchObject({ code: "policy_approval_required" });
    expect(ownerWrites).toBe(0);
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
    const exposed = await reviewed.text();
    expect(exposed).not.toContain(answer.comment);
    expect(Date.parse(JSON.parse(exposed).expires_at)).toBe(wait.expires_at);
    await expect(
      retry().answerHumanWait(key, wait.id, answer),
    ).rejects.toMatchObject({ code: "policy_unavailable" });
    expect(ownerWrites).toBe(0);
    expect(redeemedDecisions.length).toBeGreaterThan(0);

    dropRedemption = false;
    const reopened = new OperationJournal(operations);
    close.push(() => reopened.close());
    const manual = new WorkflowControl({
      ...settings,
      journal: reopened,
      policy: new SentinelPolicy({
        ...sentinelSettings,
        approval: { operationKey: key, approvalId },
      }),
    });
    await expect(
      manual.answerHumanWait(key, wait.id, {
        ...answer,
        decision: "reject",
      }),
    ).rejects.toMatchObject({
      code: "policy_denied",
      decision: { reason: "approval_request_mismatch" },
    });
    await expect(
      retry(reopened).answerHumanWait(key, wait.id, {
        ...answer,
        decision: "reject",
      }),
    ).rejects.toMatchObject({
      code: "policy_approval_required",
      decision: { approval_id: expect.not.stringMatching(approvalId) },
    });
    await expect(
      new WorkflowControl({ ...settings, journal: reopened }).answerHumanWait(
        key,
        wait.id,
        answer,
      ),
    ).rejects.toMatchObject({ code: "policy_unavailable" });
    expect(ownerWrites).toBe(0);
    await expect(
      retry(reopened).answerHumanWait(key, wait.id, answer),
    ).rejects.toBeInstanceOf(RunnerTransportError);
    expect(ownerWrites).toBe(1);

    const expiringKey = "host-wait-unanswered";
    const expiringWorkflow = structuredClone(workflow);
    const gate = expiringWorkflow.definitions.find(
      (definition) => definition.calls[0]?.humanWait,
    )?.calls[0]?.humanWait;
    if (!gate) throw new Error("Expected a prepared human wait");
    gate.timeoutMs = 6_000;
    await control.submit({
      key: expiringKey,
      workflow: expiringWorkflow,
      inputs,
    });
    const expiring = await vi.waitFor(async () => {
      const [entry] = (await control.humanWaits(expiringKey)).waits;
      expect(entry?.wait.state).toBe("pending");
      return entry.wait;
    });
    const expiringReview = await mcp.callTool({
      name: "answer_workflow_human_wait",
      arguments: {
        key: expiringKey,
        waitId: expiring.id,
        responseKey: answer.key,
        decision: answer.decision,
        comment: answer.comment,
      },
    });
    expect(expiringReview).toMatchObject({
      isError: true,
      structuredContent: {
        code: "policy_approval_required",
        approvalId: expect.any(String),
      },
    });
    const approvalUrl = `${sentinel.url}/v1/approvals/${expiringReview.structuredContent?.approvalId}`;
    await writeFile(clock, "after");
    const lateReview = await fetch(`${approvalUrl}/review`, {
      method: "POST",
      headers: {
        authorization: `Bearer ${sentinel.operator}`,
        "content-type": "application/json",
      },
      body: JSON.stringify({ resolution: "approved" }),
    });
    expect(lateReview.status).toBe(409);
    await expect(
      control.answerHumanWait(expiringKey, expiring.id, answer),
    ).rejects.toMatchObject({
      code: "policy_denied",
      decision: { reason: "human_wait_expired" },
    });
    expect(ownerWrites).toBe(1);

    dropOwnerReply = false;
    const afterExpiry = new OperationJournal(operations);
    close.push(() => afterExpiry.close());
    expect(
      await retry(afterExpiry).answerHumanWait(key, wait.id, answer),
    ).toMatchObject({
      id: wait.id,
      state: "approved",
      request: null,
      answer: null,
      wait_payload_withheld: true,
    });
    expect((await control.humanWaits(key)).waits[0]?.wait.answer).toMatchObject(
      {
        ...answer,
        responder: "local-operator",
      },
    );
    expect(ownerWrites).toBe(2);
    expect(new Set(redeemedDecisions).size).toBe(1);
    await vi.waitFor(async () => {
      expect(await control.result(key)).toMatchObject({ state: "completed" });
    });
    await vi.waitFor(
      async () => {
        expect(await control.result(expiringKey)).toMatchObject({
          state: "failed",
          error: { code: "human_wait_expired" },
        });
      },
      { timeout: 8_000 },
    );
    await expect(
      control.answerHumanWait(expiringKey, expiring.id, answer),
    ).rejects.toMatchObject({ code: "wait_closed" });
    expect(
      (await control.events(key)).events.filter(
        (event) => event.kind === "human_wait_answered",
      ),
    ).toHaveLength(1);
  },
  30_000,
);

async function effectOwner(
  path: string,
  respond: (request: { op: string; args: { job_id: string } }) => unknown,
) {
  await workflowEffectOwner(path, respond, (cleanup) =>
    functionExit.push(cleanup),
  );
}

test.skipIf(!binary || !sentinelPython).each([
  { engine: "native", scenario: "approval" },
  { engine: "graph", scenario: "approval" },
  { engine: "native", scenario: "expired deadline" },
  { engine: "graph", scenario: "expired deadline" },
  { engine: "native", scenario: "unanswered review" },
  { engine: "graph", scenario: "unanswered review" },
  { engine: "native", scenario: "cancelled dispatch review" },
  { engine: "graph", scenario: "cancelled dispatch review" },
  { engine: "portable IR", scenario: "cancelled Runner placement" },
  { engine: "portable IR", scenario: "unanswered review" },
  { engine: "portable IR", scenario: "unanswered Runner placement" },
  {
    engine: "portable IR",
    scenario: "unanswered review with earlier Sentinel",
  },
  { engine: "native", scenario: "retained handoff" },
  { engine: "graph", scenario: "retained handoff" },
  { engine: "graph", scenario: "older owner receipt" },
])(
  "enforces the live budget for $engine workflow dispatch with $scenario",
  async ({ engine, scenario }) => {
    if (!sentinelPython) throw new Error("Configure Sentinel.");
    const root = await scratch();
    const clockMarker = join(root, "expired-clock");
    const virtualDeadline = scenario === "expired deadline";
    const unanswered = scenario.startsWith("unanswered");
    const cancelled = scenario.startsWith("cancelled");
    const legacyDispatchReview =
      scenario === "unanswered review with earlier Sentinel";
    const placement = scenario.endsWith("Runner placement");
    const deadline = virtualDeadline || unanswered;
    const before = Date.now();
    const sentinel = await startSentinel(root, 100, {
      tokenEstimateRequired: true,
      legacyDispatchReview,
      ...(virtualDeadline
        ? {
            // Runner also checks its local clock. Leave room for cold startup
            // before advancing Sentinel past the deadline during review.
            clock: {
              before: new Date(before).toISOString(),
              after: new Date(before + 25_000).toISOString(),
              marker: clockMarker,
            },
            runDeadline: { seconds: 20 },
          }
        : unanswered
          ? { runDeadline: { seconds: 9 } }
          : {}),
    });
    functionExit.push(sentinel.close);
    const graph = engine === "graph";
    const portable = engine === "portable IR";
    const deny = scenario === "approval" || deadline || cancelled;
    const operation = placement
      ? "runner.workflow.place"
      : portable
        ? "runner.binding.invoke"
        : graph
          ? "runner.graph.chat.start"
          : "runner.chat.start";
    const startOp = graph ? "graph_start" : "start";
    const home = join(root, "runner");
    const socket = join(root, "suite.sock");
    if (deny) {
      execFileSync(sentinelPython, [
        "-c",
        `import sys
from sentinel import Sentinel
sentinel = Sentinel(sys.argv[1])
policy = {"schema_version": 1, "id": "review-version-one-chat", "operation": sys.argv[2],
          "scope": {"type": "project", "id": "fixture-project"},
          "rules": [{"id": "review", "effect": "REQUIRE_APPROVAL", "independent_reviewer": True,
                     "reason": "Review this exact saved chat stage.",
                     "when": {"field": "resource_id", "op": "exists"}}]}
draft = sentinel.save_draft(policy)
sentinel.publish(policy["id"], expected_generation=draft["draft_generation"])`,
        join(root, "sentinel.sqlite3"),
        operation,
      ]);
    }

    const completion = {
      state: "completed",
      result: { report: "Recovered version 1 chat report." },
    };
    const starts: string[] = [];
    const inspections: string[] = [];
    const accepted = new Set<string>();
    let answer = deny;
    await effectOwner(socket, ({ op, args }) => {
      if (op === startOp) {
        starts.push(args.job_id);
        accepted.add(args.job_id);
        return answer ? { ok: true, data: completion } : null;
      }
      if (op === "inspect") {
        inspections.push(args.job_id);
        if (!accepted.has(args.job_id))
          return {
            ok: false,
            error: { code: "not_found", message: "No receipt" },
          };
        return { ok: true, data: answer ? completion : { state: "running" } };
      }
      return {
        ok: true,
        data: {
          acknowledged: true,
          ...workflowStopReceipt(op, args),
        },
      };
    });
    const settings = {
      ...effectSettings(sentinel),
      RUNNER_SENTINEL_EFFECTS: "1",
      RUNNER_SENTINEL_ROOT_BUDGETS: "1",
      RUNNER_SENTINEL_ROOT_USAGE_ESTIMATE: '{"tokens":10}',
      ...(placement ? { RUNNER_SENTINEL_PLACEMENT: "deadline-fixture" } : {}),
    };
    let runner = await start(home, settings, ["--effect-host", socket]);
    const journal = new OperationJournal(root);
    close.push(() => journal.close());
    const control = new WorkflowControl({
      scope: "suite",
      journal,
      route: { id: "runner", request: (request) => runner.request(request) },
    });
    const workflow = portable
      ? await fixture("verify")
      : graph
        ? {
            format: "aixand.workflow-graph",
            version: 1,
            context: {},
            dependencies: { review: [] },
            workflow: {
              ir_version: "0.1",
              name: "Version 1 graph chat",
              inputs: {},
              body: {
                kind: "sequence",
                steps: [
                  {
                    kind: "operation",
                    id: "review",
                    operation: { id: "aixand.project.chat", version: "1.0.0" },
                    inputs: {
                      title: { kind: "literal", value: "Review" },
                      instruction: {
                        kind: "literal",
                        value: "Review the report.",
                      },
                      reports: { kind: "object", fields: {} },
                    },
                  },
                ],
              },
              outputs: {
                report: {
                  type: { kind: "json" },
                  value: {
                    kind: "ref",
                    source: "step",
                    step: "review",
                    output: "result",
                  },
                },
              },
            },
          }
        : {
            format: "aixand.chat-workflow",
            version: 1,
            name: "Version 1 native chat",
            profile: "work",
            project_id: "00000000-0000-4000-8000-000000000020",
            origin_chat_id: "00000000-0000-4000-8000-000000000010",
            steps: [
              {
                id: "review",
                title: "Review",
                instruction: "Review the report.",
              },
            ],
            delivery_step: "review",
          };
    const { job } = await control.submit({
      key,
      workflow,
      ...(portable ? { inputs: await fixture("inputs") } : {}),
    });
    const decision = await vi.waitFor(
      async () => {
        const receipt = await control.lookup(key);
        const decisionId = receipt?.reference.runDecisionId;
        expect(decisionId).toEqual(expect.any(String));
        return decisionId;
      },
      { timeout: 8_000 },
    );
    const approval = deny
      ? await vi.waitFor(
          async () => {
            const pending = (await control.events(key)).events.find(
              (event) => event.kind === "policy_approval_required",
            );
            expect(pending?.data).toMatchObject({
              operation,
              ...(!placement
                ? {
                    invocation_id: portable
                      ? "verify"
                      : graph
                        ? "review:1"
                        : "review",
                  }
                : {}),
              approval_id: expect.any(String),
            });
            return (pending?.data as { approval_id?: string } | undefined)
              ?.approval_id;
          },
          { timeout: 8_000 },
        )
      : undefined;
    if (cancelled) {
      await control.cancel(key);
      await vi.waitFor(
        async () => {
          expect(await control.result(key)).toMatchObject({
            state: "cancelled",
          });
          const review = await fetch(
            `${sentinel.url}/v1/approvals/${approval}/status`,
            { headers: { authorization: `Bearer ${sentinel.client}` } },
          );
          expect(review.status).toBe(200);
          expect(await review.json()).toMatchObject({ status: "closed" });
          const run = await fetch(`${sentinel.url}/v1/runs/${decision}`, {
            headers: { authorization: `Bearer ${sentinel.client}` },
          });
          expect(run.status).toBe(200);
          expect(await run.json()).toMatchObject({ status: "failed" });
        },
        { timeout: 8_000 },
      );
      expect(starts).toEqual([]);
      expect(accepted.size).toBe(0);
      return;
    }
    if (!deny) {
      await vi.waitFor(() => expect(inspections).toContain(job.id), {
        timeout: 8_000,
      });
      await stop(runner.child);
      if (scenario === "older owner receipt") {
        const db = openPrivateDatabase(home, "jobs.sqlite3");
        try {
          // This Runner predates both the dispatch claim and saved handoff.
          expect(
            Number(
              db
                .prepare(`UPDATE checkpoints SET data=json_remove(data,'$.graph_reports')
            WHERE job_id=? AND json_type(data,'$.graph_reports')='object'`)
                .run(job.id).changes,
            ),
          ).toBe(1);
          expect(
            db
              .prepare(
                "DELETE FROM runner_legacy_graph_chat_dispatches WHERE job_id=?",
              )
              .run(job.id).changes,
          ).toBe(1);
        } finally {
          db.close();
        }
      }
    }
    if (virtualDeadline) {
      await writeFile(clockMarker, "expired");
    } else if (!unanswered) {
      const usage = await fetch(`${sentinel.url}/v1/token-usage`, {
        method: "POST",
        headers: {
          authorization: `Bearer ${sentinel.meter}`,
          "content-type": "application/json",
        },
        body: JSON.stringify({
          schema_version: 1,
          decision_id: decision,
          receipt_id: "overrun",
          input_tokens: 11,
          output_tokens: 0,
        }),
      });
      expect(usage.status).toBe(200);
    }
    if (approval && !unanswered) {
      const reply = await fetch(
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
      expect(reply.status).toBe(virtualDeadline ? 409 : 200);
    } else if (!deny) {
      answer = true;
      runner = await start(home, settings, ["--effect-host", socket]);
    }
    await vi.waitFor(
      async () => {
        const refusal = deadline
          ? { code: "run_deadline_exceeded" }
          : {
              code: "budget_dispatch_blocked",
              details: {
                decision_id: decision,
                reason: "workflow_token_budget_changed",
              },
            };
        expect(await control.result(key)).toMatchObject(
          deny ? { state: "failed", error: refusal } : { state: "completed" },
        );
      },
      { timeout: 18_000 },
    );
    expect([...accepted]).toEqual(deny ? [] : [job.id]);
    expect(starts).toEqual(deny ? [] : [job.id]);
    if (deny) expect(inspections).toEqual([]);
    else {
      expect(inspections.length).toBeGreaterThanOrEqual(2);
      expect(new Set(inspections)).toEqual(new Set([job.id]));
    }
    if (unanswered) {
      const events = (await control.events(key)).events;
      expect(
        events.filter(
          ({ kind, data }) =>
            (kind === "policy_effect_authorized" &&
              (data as { operation?: string }).operation === operation) ||
            (placement && kind === "policy_placement_authorized") ||
            (portable &&
              kind === "ir" &&
              (data as { event?: string }).event === "started"),
        ),
      ).toEqual([]);
      const review = await fetch(
        `${sentinel.url}/v1/approvals/${approval}/status`,
        {
          headers: { authorization: `Bearer ${sentinel.client}` },
        },
      );
      expect(review.status).toBe(200);
      expect(await review.json()).toMatchObject({
        status: legacyDispatchReview ? "pending" : "expired",
      });
      await vi.waitFor(
        async () => {
          const response = await fetch(`${sentinel.url}/v1/runs/${decision}`, {
            headers: { authorization: `Bearer ${sentinel.client}` },
          });
          expect(response.status).toBe(200);
          expect(await response.json()).toMatchObject({ status: "failed" });
        },
        { timeout: 6_000 },
      );
    }
  },
  45_000,
);

test.skipIf(!binary || !sentinelPython)(
  "checks a resolved IR binding before it starts and retains an exact independent approval",
  async () => {
    if (!binary) throw new Error("Configure the Runner executable.");
    const root = await scratch();
    const sentinel = await startSentinel(root);
    functionExit.push(sentinel.close);
    const home = join(root, "runner");
    const settings = effectSettings(sentinel);
    const runner = await start(home, {
      ...settings,
      RUNNER_SENTINEL_EFFECTS: "1",
    });
    expect(await runner.request({ op: "health" })).toMatchObject({
      capabilities: { workflow_effect_policy: [1] },
    });
    const journal = new OperationJournal(root);
    close.push(() => journal.close());
    const facade = new WorkflowControl({
      scope: "suite",
      journal,
      route: { id: "runner", request: runner.request },
    });
    const workflow = await fixture("verify");
    const inputs = {
      title: "Governed IR",
      body: "This workflow has a private input.",
    };
    const operator = { authorization: `Bearer ${sentinel.operator}` };
    const bindingStarted = async (key: string) =>
      (await facade.events(key)).events.filter(
        (event) =>
          event.data !== null &&
          typeof event.data === "object" &&
          "event" in event.data &&
          event.data.event === "started",
      );
    const approvalFor = (key: string) =>
      vi.waitFor(
        async () => {
          const pending = (await facade.events(key)).events.find(
            (event) => event.kind === "policy_approval_required",
          );
          expect(pending?.data).toMatchObject({
            operation: "runner.binding.invoke",
            invocation_id: "verify",
            approval_id: expect.any(String),
          });
          return String(
            (pending?.data as { approval_id: string } | undefined)?.approval_id,
          );
        },
        { timeout: 5_000 },
      );
    const approve = async (approval: string) => {
      expect(
        (
          await fetch(`${sentinel.url}/v1/approvals/${approval}/review`, {
            method: "POST",
            headers: { ...operator, "content-type": "application/json" },
            body: JSON.stringify({ resolution: "approved" }),
          })
        ).status,
      ).toBe(200);
    };
    await facade.submit({ key, workflow, inputs });
    const pending = await approvalFor(key);
    expect(await bindingStarted(key)).toEqual([]);
    const request = await (
      await fetch(`${sentinel.url}/v1/approvals/${pending}`, {
        headers: operator,
      })
    ).json();
    expect(request).toMatchObject({
      request: {
        parameters: {
          effect: {
            binding_id: "verifier.verify",
            binding_version: "1.0.0",
            invocation_id: "verify",
          },
        },
      },
    });
    expect(JSON.stringify(request)).not.toContain(inputs.body);
    await approve(pending);
    await vi.waitFor(
      async () => {
        expect(await facade.result(key)).toMatchObject({ state: "completed" });
      },
      { timeout: 5_000 },
    );
    expect(await bindingStarted(key)).toHaveLength(1);
    expect((await facade.events(key)).events).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          kind: "policy_effect_authorized",
          data: expect.objectContaining({
            decision_id: expect.any(String),
            invocation_id: "verify",
          }),
        }),
      ]),
    );

    const stopped = "cancel-while-awaiting-binding";
    await facade.submit({ key: stopped, workflow, inputs });
    const late = await approvalFor(stopped);
    await facade.cancel(stopped);
    await vi.waitFor(async () => {
      expect(await facade.result(stopped)).toMatchObject({
        state: "cancelled",
      });
      expect(
        await (
          await fetch(`${sentinel.url}/v1/approvals/${late}`, {
            headers: operator,
          })
        ).json(),
      ).toMatchObject({ status: "closed" });
    });
    expect(
      (
        await fetch(`${sentinel.url}/v1/approvals/${late}/review`, {
          method: "POST",
          headers: { ...operator, "content-type": "application/json" },
          body: JSON.stringify({ resolution: "approved" }),
        })
      ).status,
    ).toBe(409);
    expect(await bindingStarted(stopped)).toEqual([]);

    const forbidden = structuredClone(workflow);
    forbidden.body.steps[0].id = "denied";
    forbidden.outputs.result.value.step = "denied";
    await facade.submit({ key: "denied-binding", workflow: forbidden, inputs });
    await vi.waitFor(async () => {
      expect(await facade.result("denied-binding")).toMatchObject({
        state: "blocked",
        error: { code: "policy_denied", invocation_id: "denied" },
      });
    });
    expect(await bindingStarted("denied-binding")).toEqual([]);

    await stop(runner.child);
    const weaker = spawn(binary, ["--home", home, "serve"], {
      stdio: "ignore",
      env: { ...process.env, ...settings },
    });
    functionExit.push(() => stop(weaker));
    expect(await once(weaker, "exit")).toEqual([1, null]);
  },
  20_000,
);

test.skipIf(!binary || !sentinelPython)(
  "closes a lost binding review after workflow cancellation and Runner restart",
  async () => {
    const root = await scratch();
    const sentinel = await startSentinel(root);
    functionExit.push(sentinel.close);
    let approval: string | undefined;
    let closureAttempts = 0;
    let closeAvailable = false;
    const proxy = createServer((incoming, outgoing) => {
      void (async () => {
        const path = incoming.url ?? "/";
        const chunks: Buffer[] = [];
        for await (const chunk of incoming) chunks.push(Buffer.from(chunk));
        const body = Buffer.concat(chunks).toString();
        if (path === "/v1/runner-dispatch-reviews/close") {
          closureAttempts++;
          if (!closeAvailable) {
            outgoing.writeHead(503).end();
            return;
          }
        }
        const response = await fetch(new URL(path, sentinel.url), {
          method: incoming.method,
          headers: {
            authorization: String(incoming.headers.authorization),
            "content-type": "application/json",
          },
          ...(body ? { body } : {}),
        });
        const payload = await response.text();
        if (path === "/v1/evaluate" && response.ok) {
          const decision = JSON.parse(payload);
          if (decision.effect === "REQUIRE_APPROVAL") {
            approval = decision.approval_id;
            outgoing.writeHead(503).end();
            return;
          }
        }
        outgoing
          .writeHead(response.status, { "content-type": "application/json" })
          .end(payload);
      })().catch(() => outgoing.destroy());
    });
    const listening = once(proxy, "listening");
    proxy.listen(0, "127.0.0.1");
    await listening;
    functionExit.push(async () => {
      const closed = once(proxy, "close");
      proxy.close();
      proxy.closeAllConnections();
      await closed;
    });

    const settings = {
      ...effectSettings(sentinel),
      RUNNER_SENTINEL_URL: `http://127.0.0.1:${(proxy.address() as AddressInfo).port}`,
      RUNNER_SENTINEL_EFFECTS: "1",
    };
    const home = join(root, "runner");
    const runner = await start(home, settings);
    const journal = new OperationJournal(root);
    close.push(() => journal.close());
    const facade = new WorkflowControl({
      scope: "suite",
      journal,
      route: { id: "runner", request: runner.request },
    });
    const key = "lost-binding-review";
    await facade.submit({
      key,
      workflow: await fixture("verify"),
      inputs: { title: "Governed IR", body: "Pending operator review." },
    });
    await vi.waitFor(() => expect(approval).toEqual(expect.any(String)));
    const approvalStatus = async () =>
      (
        await fetch(`${sentinel.url}/v1/approvals/${approval}`, {
          headers: { authorization: `Bearer ${sentinel.operator}` },
        })
      ).json();
    expect(await approvalStatus()).toMatchObject({ status: "pending" });
    await facade.cancel(key);
    await vi.waitFor(async () => {
      expect(await facade.result(key)).toMatchObject({ state: "cancelled" });
      expect(closureAttempts).toBeGreaterThan(0);
    });
    const events = (await facade.events(key)).events;
    expect(events.map((event) => event.kind)).not.toContain(
      "policy_approval_required",
    );
    expect(events).not.toContainEqual(
      expect.objectContaining({
        data: expect.objectContaining({ event: "started" }),
      }),
    );
    expect(await approvalStatus()).toMatchObject({ status: "pending" });
    await stop(runner.child);
    closeAvailable = true;
    await start(home, settings);
    await vi.waitFor(async () =>
      expect(await approvalStatus()).toMatchObject({ status: "closed" }),
    );
  },
  20_000,
);

test.skipIf(!binary || !sentinelPython).each([
  { owner: "delegated", overrun: true },
  { owner: "runner", overrun: true },
  { owner: "runner", overrun: false },
] as const)(
  "rechecks the active budget for resolved IR bindings under $owner ownership with overrun $overrun",
  async ({ owner, overrun }) => {
    const root = await scratch();
    const sentinel = await startSentinel(root, 100, {
      runUsageGuard: "tokens",
      budgetRecoveryRequired: true,
    });
    functionExit.push(sentinel.close);
    const delegated = owner === "delegated";
    const resumeCheck = Promise.withResolvers<void>();
    const checks: string[] = [];
    const proxy = createServer((incoming, outgoing) => {
      void (async () => {
        const path = incoming.url ?? "/";
        if (path.endsWith("dispatch-budget")) {
          checks.push(path);
          if (!delegated && checks.length === 2) {
            await resumeCheck.promise;
            outgoing.writeHead(503).end();
            return;
          }
        }
        const chunks: Buffer[] = [];
        for await (const chunk of incoming) chunks.push(Buffer.from(chunk));
        const body = Buffer.concat(chunks).toString();
        const reply = await fetch(new URL(path, sentinel.url), {
          method: incoming.method,
          headers: {
            authorization: String(incoming.headers.authorization),
            "content-type": "application/json",
          },
          ...(body ? { body } : {}),
        });
        outgoing
          .writeHead(reply.status, { "content-type": "application/json" })
          .end(await reply.text());
      })().catch(() => outgoing.destroy());
    });
    const listening = once(proxy, "listening");
    proxy.listen(0, "127.0.0.1");
    await listening;
    functionExit.unshift(async () => {
      resumeCheck.resolve();
      const closed = once(proxy, "close");
      proxy.close();
      proxy.closeAllConnections();
      await closed;
    });
    const url = `http://127.0.0.1:${(proxy.address() as AddressInfo).port}`;
    const runner = await start(join(root, "runner"), {
      ...effectSettings(sentinel),
      RUNNER_SENTINEL_URL: url,
      ...(delegated
        ? { RUNNER_SENTINEL_EFFECTS: "1" }
        : {
            RUNNER_SENTINEL_ROOT_BUDGETS: "1",
            RUNNER_SENTINEL_ROOT_USAGE_ESTIMATE: '{"tokens":10}',
            RUNNER_SENTINEL_WORKFLOW_CONTROLS: "1",
          }),
    });
    const policy = new SentinelPolicy({
      url,
      token: sentinel.client,
      project: "fixture-project",
      actor: "fixture-actor",
    });
    const journal = new OperationJournal(root);
    close.push(() => journal.close());
    const control = new WorkflowControl({
      scope: "suite",
      journal,
      route: { id: "runner", request: runner.request },
      ...(delegated ? { policy } : {}),
      jobBudget: { policy, usageEstimate: { tokens: 10 }, heartbeatSeconds: 3 },
    });
    const workflow = await fixture("verify");
    if (!delegated)
      workflow.body.steps.push({ ...workflow.body.steps[0], id: "next" });
    await control.submit({ key, workflow, inputs: await fixture("inputs") });
    const decisionId = await vi.waitFor(
      async () => {
        const decision = (await control.lookup(key))?.reference.runDecisionId;
        expect(decision).toEqual(expect.any(String));
        return decision;
      },
      { timeout: 6_000 },
    );
    const started = async () =>
      (await control.events(key)).events
        .filter(
          ({ kind, data }) =>
            kind === "ir" && (data as { event?: string }).event === "started",
        )
        .map(({ data }) => (data as { invocation: string }).invocation);
    const review = delegated
      ? await vi.waitFor(
          async () => {
            const pending = (await control.events(key)).events.find(
              ({ kind }) => kind === "policy_approval_required",
            );
            expect(pending?.data).toMatchObject({
              operation: "runner.binding.invoke",
              invocation_id: "verify",
              approval_id: expect.any(String),
            });
            return (pending?.data as { approval_id: string } | undefined)
              ?.approval_id;
          },
          { timeout: 6_000 },
        )
      : undefined;
    if (!delegated)
      await vi.waitFor(() => expect(checks).toHaveLength(2), {
        timeout: 6_000,
      });
    expect(await started()).toEqual(delegated ? [] : ["verify"]);
    if (overrun) {
      const reply = await fetch(`${sentinel.url}/v1/token-usage`, {
        method: "POST",
        headers: {
          authorization: `Bearer ${sentinel.meter}`,
          "content-type": "application/json",
        },
        body: JSON.stringify({
          schema_version: 1,
          decision_id: decisionId,
          receipt_id: "binding-overrun",
          input_tokens: 11,
          output_tokens: 0,
        }),
      });
      expect(reply.status).toBe(200);
    }
    if (review) {
      const reply = await fetch(
        `${sentinel.url}/v1/approvals/${review}/review`,
        {
          method: "POST",
          headers: {
            authorization: `Bearer ${sentinel.operator}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({ resolution: "approved" }),
        },
      );
      expect(reply.status).toBe(200);
    }
    resumeCheck.resolve();
    await vi.waitFor(
      async () => {
        expect(await control.result(key)).toMatchObject(
          overrun
            ? {
                state: "failed",
                error: {
                  code: "budget_dispatch_blocked",
                  invocation_id: delegated ? "verify" : "next",
                  details: {
                    decision_id: decisionId,
                    reason: "budget_run_usage_exceeded",
                  },
                },
              }
            : { state: "completed" },
        );
      },
      { timeout: 9_000 },
    );
    expect(await started()).toEqual(
      delegated ? [] : overrun ? ["verify"] : ["verify", "next"],
    );
    expect(checks).toEqual(
      Array.from(
        { length: delegated ? 1 : 3 },
        () =>
          `/v1/runs/${decisionId}/${delegated ? "delegated-" : ""}dispatch-budget`,
      ),
    );
  },
  35_000,
);

function singleChatWorkflow(engine: string) {
  const graph = retryReviewGraph();
  return engine === "native"
    ? {
        format: "aixand.chat-workflow",
        version: 1,
        name: "Scoped task",
        profile: "work",
        project_id: graph.context.projectId,
        origin_chat_id: graph.context.originChatId,
        steps: [
          {
            id: "review",
            title: "Review",
            instruction: "Review privately",
          },
        ],
        delivery_step: "review",
      }
    : {
        format: graph.format,
        version: graph.version,
        context: graph.context,
        groups: { review: ["review"] },
        dependencies: { review: [] },
        workflow: {
          ...graph.workflow,
          body: {
            kind: "sequence",
            steps: graph.workflow.body.steps.slice(0, 1),
          },
          outputs: {
            result: {
              type: { kind: "json" },
              value: {
                kind: "ref",
                source: "step",
                step: "review",
                output: "result",
              },
            },
          },
        },
      };
}

test.skipIf(!binary).each(["native", "graph"])(
  "recovers only the original %s publication after invalid delivery receipts",
  async (engine) => {
    const root = await scratch();
    const socket = join(root, "publication.sock");
    const startRunner = () =>
      start(join(root, "runner"), {}, ["--effect-host", socket]);
    const deliveries: unknown[] = [];
    const replies = [
      { ok: true },
      { ok: true, data: null },
      { ok: true, data: { valid: true } },
      { ok: true, data: { recorded: false, message_id: 13 } },
      { ok: true, data: { acknowledged: true, message_id: " " } },
      {
        ok: false,
        error: { code: "response_limit", message: "Delivery reply too large" },
      },
    ];
    let starts = 0;
    let acknowledgments = 0;
    let reply = 0;
    await effectOwner(socket, ({ op, args }) => {
      if (op === "start" || op === "graph_start_v2") {
        starts++;
        return {
          ok: true,
          data: {
            state: "completed",
            task_id: "original-task",
            result: { report: "Report to send" },
          },
        };
      }
      if (op === "ack_result") {
        acknowledgments++;
        return { ok: true, data: { acknowledged: true } };
      }
      if (op === "publish" || op === "graph_publish") {
        deliveries.push(args);
        return replies[reply] ?? { ok: true, data: { message_id: 13 } };
      }
      return { ok: true, data: { valid: true } };
    });
    let runner = await startRunner();
    const { job } = (await runner.request({
      op: "submit",
      submission: {
        key: "recover-delivery",
        workflow:
          engine === "native"
            ? singleChatWorkflow(engine)
            : { ...retryReviewGraph(), retryPolicies: {} },
        inputs: {},
        metadata: {},
      },
    })) as { job: { id: string } };
    const check = (state: string) =>
      vi.waitFor(
        async () => {
          expect(
            await runner.request({ op: "inspect", id: job.id }),
          ).toMatchObject({ state });
        },
        { timeout: 8000 },
      );
    for (; reply < replies.length; ) {
      await check("uncertain");
      expect(deliveries).toHaveLength(reply + 1);
      if (reply === 0) {
        await stop(runner.child);
        runner = await startRunner();
      }
      reply++;
      await runner.request({ op: "resume", id: job.id });
    }
    await check("completed");
    expect(starts).toBe(1);
    expect(acknowledgments).toBe(1);
    expect(deliveries[0]).toMatchObject({ job_id: job.id, failed: false });
    expect(deliveries).toEqual(Array(replies.length + 1).fill(deliveries[0]));
  },
  30000,
);

test.skipIf(!binary).each(["native", "graph"])(
  "inspects a %s assignment when Runner dies before the start reply",
  async (engine) => {
    const root = await scratch();
    const socket = join(root, "interrupted.sock");
    const startRunner = () =>
      start(join(root, "runner"), {}, ["--effect-host", socket]);
    const requests: string[] = [];
    let interrupted = false;
    const startOp = engine === "native" ? "start" : "graph_start_v2";
    await workflowEffectOwner(
      socket,
      ({ op }) => {
        if (op === "validate" || op === "graph_validate")
          return { ok: true, data: { valid: true } };
        requests.push(op);
        if (op === startOp && !interrupted) return holdWorkflowReply;
        if (op === "inspect")
          return {
            ok: true,
            data: {
              state: "completed",
              task_id: "accepted-task",
              result: { report: "Retained assignment" },
            },
          };
        return { ok: true, data: { acknowledged: true } };
      },
      (cleanup) => functionExit.push(cleanup),
      () => interrupted,
    );
    let runner = await startRunner();
    const { job } = (await runner.request({
      op: "submit",
      submission: {
        key: "interrupted-start",
        workflow: singleChatWorkflow(engine),
        inputs: {},
        metadata: {},
      },
    })) as { job: { id: string } };
    await vi.waitFor(() => expect(requests).toEqual([startOp]), {
      timeout: 8000,
    });
    interrupted = true;
    const exited = once(runner.child, "exit");
    expect(runner.child.kill("SIGKILL")).toBe(true);
    await exited;
    runner = await startRunner();
    await vi.waitFor(
      async () => {
        expect(
          await runner.request({ op: "inspect", id: job.id }),
        ).toMatchObject({ state: "completed" });
      },
      { timeout: 8000 },
    );
    expect(requests).toEqual([
      startOp,
      "inspect",
      "ack_result",
      ...(engine === "native" ? ["publish"] : []),
    ]);
  },
  25000,
);

test.skipIf(!binary).each([
  { engine: "native", failure: "malformed" },
  { engine: "graph", failure: "malformed" },
  { engine: "native", failure: "response_limit" },
  { engine: "graph", failure: "response_limit" },
])(
  "inspects a $engine assignment after a $failure start reply and restart",
  async ({ engine, failure }) => {
    const root = await scratch();
    const socket = join(root, "lost.sock");
    const startRunner = () =>
      start(join(root, "runner"), {}, ["--effect-host", socket]);
    const requests: string[] = [];
    const startOp = engine === "native" ? "start" : "graph_start_v2";
    let visible = false;
    await effectOwner(socket, ({ op }) => {
      if (op === "validate" || op === "graph_validate")
        return { ok: true, data: { valid: true } };
      requests.push(op);
      if (op === startOp)
        return failure === "malformed"
          ? { ok: true }
          : {
              ok: false,
              error: { code: failure, message: "Receipt too large" },
            };
      if (op === "inspect")
        return visible
          ? {
              ok: true,
              data: {
                state: "completed",
                task_id: "retained-task",
                result: { report: "Saved report" },
              },
            }
          : {
              ok: false,
              error: { code: "not_found", message: "No receipt yet" },
            };
      return { ok: true, data: { acknowledged: true } };
    });
    let runner = await startRunner();
    const { job } = (await runner.request({
      op: "submit",
      submission: {
        key: "lost-start",
        workflow: singleChatWorkflow(engine),
        inputs: {},
        metadata: {},
      },
    })) as { job: { id: string } };
    const check = (state: string) =>
      vi.waitFor(
        async () => {
          expect(
            await runner.request({ op: "inspect", id: job.id }),
          ).toMatchObject({ state });
        },
        { timeout: 8000 },
      );
    await check("uncertain");
    expect(requests).toEqual([startOp, "inspect"]);
    await stop(runner.child);
    visible = true;
    runner = await startRunner();
    await runner.request({ op: "resume", id: job.id });
    await check("completed");
    expect(requests).toEqual([
      startOp,
      "inspect",
      "inspect",
      "ack_result",
      ...(engine === "native" ? ["publish"] : []),
    ]);
  },
  25000,
);

test.skipIf(!binary).each(["native", "graph"])(
  "retains a legacy %s chat and turn across bad reports and host upgrade",
  async (engine) => {
    const root = await scratch();
    const socket = join(root, "legacy.sock");
    const startRunner = () =>
      start(join(root, "runner"), {}, ["--effect-host", socket]);
    const identity = { chat_id: "original-chat", turn_id: "original-turn" };
    const requests: string[] = [];
    let reply: Record<string, unknown> = { ...identity, turn_id: "other" };
    await effectOwner(socket, ({ op }) => {
      if (op === "validate" || op === "graph_validate")
        return { ok: true, data: { valid: true } };
      requests.push(op);
      if (op === "start" || op === "graph_start_v2")
        return { ok: true, data: { state: "running", ...identity } };
      if (op === "inspect")
        return {
          ok: true,
          data: { state: "completed", result: { report: "Result" }, ...reply },
        };
      return { ok: true, data: { acknowledged: true } };
    });
    let runner = await startRunner();
    const { job } = (await runner.request({
      op: "submit",
      submission: {
        key: "legacy-turn",
        workflow: singleChatWorkflow(engine),
        inputs: {},
        metadata: {},
      },
    })) as { job: { id: string } };
    const check = (state: string) =>
      vi.waitFor(
        async () => {
          expect(
            await runner.request({ op: "inspect", id: job.id }),
          ).toMatchObject({ state });
        },
        { timeout: 8000 },
      );
    const first = engine === "native" ? "start" : "graph_start_v2";
    await check("uncertain");
    expect(requests).toEqual([first, "inspect"]);
    await stop(runner.child);
    runner = await startRunner();
    for (const changed of [
      { chat_id: identity.chat_id },
      { ...identity, chat_id: "other", task_id: "replacement" },
      { ...identity, state: "pending" },
    ]) {
      reply = changed;
      await runner.request({ op: "resume", id: job.id });
      await check("uncertain");
    }
    expect(requests).toEqual([first, ...Array(4).fill("inspect")]);
    reply = { ...identity, task_id: "identified", state: "uncertain" };
    await runner.request({ op: "resume", id: job.id });
    await check("uncertain");
    reply = { ...identity, task_id: "replacement" };
    await runner.request({ op: "resume", id: job.id });
    await check("uncertain");
    reply = { ...identity, task_id: "identified" };
    await runner.request({ op: "resume", id: job.id });
    await check("completed");
    expect(requests).toEqual([
      first,
      ...Array(7).fill("inspect"),
      "ack_result",
      ...(engine === "native" ? ["publish"] : []),
    ]);
  },
  35000,
);

test.skipIf(!binary || !sentinelPython).each([
  { engine: "native", target: "task" },
  { engine: "graph", target: "task" },
  { engine: "native", target: "turn" },
  { engine: "graph", target: "turn" },
  { engine: "native", target: "step" },
  { engine: "graph", target: "step" },
])(
  "cancels only the original $engine chat $target after an unconfirmed receipt",
  async ({ engine, target }) => {
    const root = await scratch();
    const sentinel = await startSentinel(root);
    functionExit.push(sentinel.close);
    const socket = join(root, "cancel.sock");
    const startRunner = () =>
      start(
        join(root, "runner"),
        {
          ...effectSettings(sentinel),
          RUNNER_SENTINEL_EFFECTS: "1",
        },
        ["--effect-host", socket],
      );
    const cancellations: unknown[] = [];
    const identity =
      target === "task"
        ? { task_id: "original" }
        : target === "turn"
          ? { chat_id: "chat", turn_id: "original" }
          : {};
    let inspections = 0;
    let starts = 0;
    await effectOwner(socket, ({ op, args }) => {
      if (op === "graph_validate" || op === "validate")
        return { ok: true, data: { valid: true } };
      if (op === "start" || op === "graph_start_v2" || op === "inspect") {
        if (op === "inspect") inspections++;
        else starts++;
        return { ok: true, data: { state: "running", ...identity } };
      }
      cancellations.push({ op, args });
      const bound = { ...args, cancelled: true };
      const data = [
        target === "step"
          ? { acknowledged: true }
          : {
              ...bound,
              [target === "task" ? "task_id" : "turn_id"]: "other",
            },
        target === "step"
          ? { ...bound, cancelled: "true" }
          : { cancelled: true, job_id: args.job_id, step_id: "review" },
        { ...bound, cancelled: false },
        { ...bound, job_id: "another-job" },
        { ...bound, step_id: "another-step" },
        { cancelled: true, ...identity },
        bound,
      ][cancellations.length - 1];
      return { ok: true, data };
    });
    let runner = await startRunner();
    const { job } = (await runner.request({
      op: "submit",
      submission: {
        key: "cancel-original",
        workflow: singleChatWorkflow(engine),
        inputs: {},
        metadata: {},
      },
    })) as { job: { id: string } };
    await vi.waitFor(() => expect(inspections).toBeGreaterThan(0), {
      timeout: 8000,
    });
    for (let i = 1; i <= 7; i++) {
      if (i === 2 || i === 5) {
        await stop(runner.child);
        runner = await startRunner();
      }
      await runner.request({ op: i === 1 ? "cancel" : "resume", id: job.id });
      await vi.waitFor(
        async () => {
          expect(
            await runner.request({ op: "inspect", id: job.id }),
          ).toMatchObject({
            state: i === 7 ? "cancelled" : "uncertain",
            cancel_requested: true,
          });
        },
        { timeout: 8000 },
      );
      expect(cancellations).toEqual(
        Array(i).fill({
          op:
            target === "task"
              ? "cancel_task"
              : target === "turn"
                ? "cancel_chat"
                : "cancel",
          args: { job_id: job.id, step_id: "review", ...identity },
        }),
      );
      expect(starts).toBe(1);
    }
  },
  45000,
);

test.skipIf(!binary).each(["native", "graph"])(
  "saves each confirmed %s sibling stop before retrying an incomplete cancellation",
  async (engine) => {
    const root = await scratch();
    const socket = join(root, "stop-siblings.sock");
    const startRunner = () =>
      start(join(root, "runner"), {}, ["--effect-host", socket]);
    const graph = retryReviewGraph();
    const ids = ["first", "second", "third"];
    const workflow =
      engine === "native"
        ? {
            ...singleChatWorkflow("native"),
            steps: ids.map((id) => ({
              id,
              title: id,
              instruction: "Run concurrently",
            })),
            delivery_step: "first",
          }
        : {
            ...graph,
            retryPolicies: {},
            groups: Object.fromEntries(ids.map((id) => [id, [id]])),
            dependencies: Object.fromEntries(ids.map((id) => [id, []])),
            workflow: {
              ...graph.workflow,
              body: {
                kind: "sequence",
                steps: ids.map((id) => ({
                  ...graph.workflow.body.steps[0],
                  id,
                })),
              },
              outputs: {},
            },
          };
    const starts: string[] = [];
    const cancellations: string[] = [];
    await effectOwner(socket, ({ op, args }) => {
      const request = args as {
        job_id: string;
        step?: { id: string };
        step_id: string;
        task_id: string;
      };
      if (op === "start" || op === "graph_start_v2" || op === "inspect") {
        const step = request.step?.id ?? request.step_id;
        if (op !== "inspect") starts.push(step);
        return { ok: true, data: { state: "running", task_id: step } };
      }
      if (op === "cancel_task") {
        cancellations.push(request.task_id);
        const task =
          request.task_id === "first" &&
          cancellations.filter((id) => id === "first").length === 1
            ? "another"
            : request.task_id;
        return { ok: true, data: { ...args, cancelled: true, task_id: task } };
      }
      return { ok: true, data: { valid: true } };
    });
    let runner = await startRunner();
    const { job } = (await runner.request({
      op: "submit",
      submission: {
        key: "stop-siblings",
        workflow,
        inputs: {},
        metadata: {},
      },
    })) as { job: { id: string } };
    await vi.waitFor(() => expect(starts.slice().sort()).toEqual(ids), {
      timeout: 8000,
    });
    const check = (state: string) =>
      vi.waitFor(
        async () => {
          expect(
            await runner.request({ op: "inspect", id: job.id }),
          ).toMatchObject({ state, cancel_requested: true });
        },
        { timeout: 8000 },
      );
    await runner.request({ op: "cancel", id: job.id });
    await check("uncertain");
    expect(cancellations.slice().sort()).toEqual(ids);
    await stop(runner.child);
    runner = await startRunner();
    await runner.request({ op: "resume", id: job.id });
    await check("cancelled");
    expect(cancellations.slice(3)).toEqual(["first"]);
    expect(starts).toHaveLength(3);
  },
  30000,
);

test.skipIf(!binary)(
  "defers graph failure delivery until sibling stops and the failed report are confirmed",
  async () => {
    const root = await scratch();
    const socket = join(root, "graph-siblings.sock");
    const startRunner = () =>
      start(join(root, "runner"), {}, ["--effect-host", socket]);
    const graph = retryReviewGraph();
    const workflow = {
      ...graph,
      retryPolicies: {},
      groups: { ...graph.groups, sibling: ["sibling"] },
      dependencies: {
        ...graph.dependencies,
        sibling: [],
        deliver: ["review", "sibling"],
      },
      workflow: {
        ...graph.workflow,
        body: {
          kind: "sequence",
          steps: [
            { ...graph.workflow.body.steps[0], id: "sibling" },
            ...graph.workflow.body.steps,
          ],
        },
      },
    };
    const report = {
      schema: "orchestration-mcp/task-result-1",
      task_id: "review",
      attempt_id: "original",
      outcome: "failed",
      report: "Review failed",
    };
    let starts = 0;
    let stops = 0;
    let acknowledgments = 0;
    const notices: unknown[] = [];
    await effectOwner(socket, ({ op, args }) => {
      const request = args as {
        job_id: string;
        step?: { id: string };
        step_id: string;
        task_id: string;
      };
      if (op === "graph_start_v2" || op === "inspect") {
        const step = request.step?.id ?? request.step_id;
        if (op === "graph_start_v2") starts++;
        if (op === "inspect" && step === "review" && starts === 2)
          return {
            ok: true,
            data: {
              state: "failed",
              task_id: step,
              error: "Review failed",
              result: report,
            },
          };
        return { ok: true, data: { state: "running", task_id: step } };
      }
      if (op === "ack_result") {
        acknowledgments++;
        return {
          ok: true,
          data: {
            acknowledged: true,
            report_binding:
              acknowledgments === 2
                ? "wrong"
                : `sha256:${canonicalDigest([1, args.job_id, "review", report])}`,
          },
        };
      }
      if (op === "cancel_task") {
        stops++;
        return {
          ok: true,
          data: { ...args, cancelled: stops > 1, task_id: request.task_id },
        };
      }
      if (op === "graph_publish") {
        notices.push(args);
        return { ok: true, data: { message_id: 42 } };
      }
      return { ok: true, data: { valid: true } };
    });
    let runner = await startRunner();
    const { job } = (await runner.request({
      op: "submit",
      submission: {
        key: "failed-siblings",
        workflow,
        inputs: {},
        metadata: {},
      },
    })) as { job: { id: string } };
    const check = (state: string) =>
      vi.waitFor(
        async () => {
          const status = await runner.request({ op: "inspect", id: job.id });
          expect(status).toMatchObject({
            state,
            error: { code: "task_failed", invocation_id: "review" },
          });
          return status as { attempt_id: string };
        },
        { timeout: 8000 },
      );
    await check("uncertain");
    expect([stops, acknowledgments, notices.length]).toEqual([1, 1, 0]);
    await stop(runner.child);
    runner = await startRunner();
    await runner.request({ op: "resume", id: job.id });
    await check("uncertain");
    expect([stops, acknowledgments, notices.length]).toEqual([2, 2, 0]);
    await runner.request({ op: "resume", id: job.id });
    const settled = await check("failed");
    expect([starts, stops, acknowledgments]).toEqual([2, 2, 3]);
    expect(notices).toMatchObject([{ job_id: job.id, failed: true }]);
    expect(
      await runner.request({
        op: "failed_chat_effect",
        id: job.id,
        submission_key: "failed-siblings",
        attempt_id: settled.attempt_id,
        invocation_id: "review",
      }),
    ).toMatchObject({
      owner_task_id: "review",
      attempt_id: settled.attempt_id,
    });
  },
  30000,
);

test.skipIf(!binary)(
  "keeps the original native failure while reconciling sibling cancellation",
  async () => {
    const root = await scratch();
    const socket = join(root, "sibling.sock");
    const startRunner = () =>
      start(join(root, "runner"), {}, ["--effect-host", socket]);
    const cancellations: unknown[] = [];
    const notices: unknown[] = [];
    let starts = 0;
    await effectOwner(socket, ({ op, args }) => {
      if (op === "start" && ++starts === 2)
        return {
          ok: true,
          data: {
            state: "failed",
            task_id: "failed-task",
            error: "Review failed",
          },
        };
      if (op === "start" || op === "inspect")
        return {
          ok: true,
          data: { state: "running", task_id: "sibling-task" },
        };
      if (op === "cancel_task") {
        cancellations.push(args);
        if (cancellations.length === 1)
          return {
            ok: false,
            error: { code: "unsupported", message: "Older owner" },
          };
        return {
          ok: true,
          data: { ...args, cancelled: true, task_id: "sibling-task" },
        };
      }
      if (op === "publish") {
        notices.push(args);
        return { ok: true, data: { recorded: true } };
      }
      return { ok: true, data: { valid: true } };
    });
    let runner = await startRunner();
    const workflow = {
      ...singleChatWorkflow("native"),
      steps: [
        { id: "sibling", title: "Research", instruction: "Research" },
        { id: "review", title: "Review", instruction: "Review" },
        {
          id: "join",
          title: "Combine",
          instruction: "Combine",
          depends_on: ["sibling", "review"],
        },
      ],
      delivery_step: "join",
    };
    const { job } = (await runner.request({
      op: "submit",
      submission: {
        key: "sibling-cancel",
        workflow,
        inputs: {},
        metadata: {},
      },
    })) as { job: { id: string } };
    const receipt = {
      job_id: job.id,
      step_id: "sibling",
      task_id: "sibling-task",
    };
    await vi.waitFor(
      async () => {
        expect(
          await runner.request({ op: "inspect", id: job.id }),
        ).toMatchObject({
          state: "uncertain",
          error: { code: "effect_uncertain" },
        });
      },
      { timeout: 8000 },
    );
    expect(cancellations).toEqual([receipt]);
    expect(notices).toEqual([]);
    await stop(runner.child);
    runner = await startRunner();
    await runner.request({ op: "resume", id: job.id });
    await vi.waitFor(
      async () => {
        expect(
          await runner.request({ op: "inspect", id: job.id }),
        ).toMatchObject({
          state: "failed",
          error: { code: "task_failed", message: "Review failed" },
        });
      },
      { timeout: 8000 },
    );
    expect(starts).toBe(2);
    expect(cancellations).toEqual([receipt, receipt]);
    expect(notices).toMatchObject([
      {
        failed: true,
        steps: { sibling: { state: "cancelled" }, review: { state: "failed" } },
      },
    ]);
  },
  25000,
);

test.skipIf(!binary).each(["native", "graph"])(
  "rechecks the original failed %s report after a missing binding",
  async (engine) => {
    const root = await scratch();
    const socket = join(root, "failed-report.sock");
    const startRunner = () =>
      start(join(root, "runner"), {}, ["--effect-host", socket]);
    const report = {
      schema: "orchestration-mcp/task-result-1",
      task_id: "original",
      attempt_id: "attempt",
      outcome: "failed",
      report: "Private failure",
    };
    const failed = { state: "failed", task_id: "original", error: "Failed" };
    const calls: string[] = [];
    let observation: unknown = { ...failed, result: "legacy" };
    await effectOwner(socket, ({ op, args }) => {
      if (op === "validate" || op === "graph_validate")
        return { ok: true, data: { valid: true } };
      calls.push(op);
      if (op === "start" || op === "graph_start_v2" || op === "inspect")
        return { ok: true, data: observation };
      if (op === "ack_result") {
        if (!("report_binding" in args))
          return {
            ok: false,
            error: {
              code: "effect_uncertain",
              message: "Missing binding",
              details: { reason: "report_binding_required" },
            },
          };
        return {
          ok: true,
          data: {
            acknowledged: true,
            report_binding: `sha256:${canonicalDigest([1, args.job_id, "review", report])}`,
          },
        };
      }
      return { ok: true, data: { acknowledged: true } };
    });
    let runner = await startRunner();
    const { job } = (await runner.request({
      op: "submit",
      submission: {
        key: "failed-report",
        workflow: singleChatWorkflow(engine),
        inputs: {},
        metadata: {},
      },
    })) as { job: { id: string } };
    const waitFor = (state: string) =>
      vi.waitFor(
        async () => {
          expect(
            await runner.request({ op: "inspect", id: job.id }),
          ).toMatchObject({ state });
        },
        { timeout: 8000 },
      );
    const expected = [
      engine === "native" ? "start" : "graph_start_v2",
      "ack_result",
    ];
    await waitFor("uncertain");
    expect(calls).toEqual(expected);
    await stop(runner.child);
    runner = await startRunner();
    for (const invalid of [
      { ...failed, result: "legacy" },
      { ...failed, task_id: "other", result: { ...report, task_id: "other" } },
      {
        ...failed,
        state: "completed",
        result: { ...report, outcome: "completed" },
      },
    ]) {
      observation = invalid;
      await runner.request({ op: "resume", id: job.id });
      await waitFor("uncertain");
      expected.push("inspect");
      expect(calls).toEqual(expected);
    }
    observation = { ...failed, result: report, acknowledged: true };
    await runner.request({ op: "resume", id: job.id });
    await waitFor("failed");
    expect(calls).toEqual([
      ...expected,
      "inspect",
      "ack_result",
      ...(engine === "native" ? ["publish"] : []),
    ]);
  },
  30000,
);

test.skipIf(!binary || !sentinelPython).each(["native", "graph"])(
  "reconciles only the original %s chat task across restarts and changing owner replies",
  async (engine) => {
    const root = await scratch();
    const sentinel = await startSentinel(root);
    functionExit.push(sentinel.close);
    const socket = join(root, "chat-owner.sock");
    const home = join(root, "runner");
    const settings = {
      ...effectSettings(sentinel),
      RUNNER_SENTINEL_EFFECTS: "1",
    };
    const startRunner = () => start(home, settings, ["--effect-host", socket]);
    const ownerTask = "task-original";
    const report = {
      schema: "orchestration-mcp/task-result-1",
      task_id: ownerTask,
      attempt_id: "task-attempt",
      outcome: "completed",
      report: "private task output 🦀",
      artifacts: [{ uri: "file:///local/example", description: "Résumé" }],
    };
    const requests: string[] = [];
    const acknowledgments: unknown[] = [];
    let reply = "different-task";
    await effectOwner(socket, ({ op, args }) => {
      if (op === "graph_validate" || op === "validate")
        return { ok: true, data: { valid: true } };
      requests.push(op);
      if (op === "start" || op === "graph_start_v2")
        return { ok: true, data: { state: "running", task_id: ownerTask } };
      if (op === "inspect" && reply === "not-recorded")
        return {
          ok: false,
          error: { code: "not_found", message: "Owner receipt unavailable" },
        };
      if (op === "inspect" && reply === "missing-state")
        return { ok: true, data: { task_id: ownerTask } };
      if (op === "inspect" && reply === "pending")
        return { ok: true, data: { state: "pending", task_id: ownerTask } };
      if (op === "inspect" && reply === "no-report")
        return { ok: true, data: { state: "completed", task_id: ownerTask } };
      if (op === "inspect")
        return {
          ok: true,
          data: {
            state: "completed",
            acknowledged: true,
            ...(reply === "missing"
              ? {}
              : { task_id: reply === "different-task" ? "other" : ownerTask }),
            result: {
              ...report,
              ...(reply === "missing-schema" && { schema: undefined }),
              ...(reply === "wrong-schema" && { schema: "other" }),
              ...(reply === "unknown-version" && {
                schema: "orchestration-mcp/task-result-2",
              }),
              ...(reply === "invalid-outcome" && { outcome: "failed" }),
              ...(reply === "missing-attempt" && { attempt_id: null }),
              ...(reply === "empty-report" && { report: "   " }),
              task_id: reply === "different-report" ? "other" : ownerTask,
            },
          },
        };
      if (op === "ack_result") {
        acknowledgments.push(args);
        const current =
          reply === "attempt"
            ? { ...report, attempt_id: "replacement" }
            : reply === "content"
              ? { ...report, report: "replacement" }
              : report;
        return {
          ok: true,
          data: {
            acknowledged: true,
            ...(reply === "boolean"
              ? {}
              : {
                  report_binding: `sha256:${canonicalDigest([1, args.job_id, "review", current])}`,
                }),
          },
        };
      }
      return { ok: true, data: { acknowledged: true } };
    });
    let runner = await startRunner();
    const workflow = singleChatWorkflow(engine);
    const submission = {
      key: "same-owner-task",
      workflow,
      inputs: {},
      metadata: {},
    };
    const { job } = (await runner.request({ op: "submit", submission })) as {
      job: { id: string };
    };
    const first = engine === "native" ? "start" : "graph_start_v2";
    const expectUncertain = async (count: number, receipts = 0) => {
      await vi.waitFor(
        async () => {
          expect(
            await runner.request({ op: "inspect", id: job.id }),
          ).toMatchObject({
            state: "uncertain",
            error: { code: "effect_uncertain" },
          });
        },
        { timeout: 8000 },
      );
      expect(requests).toEqual([
        first,
        ...Array(count).fill("inspect"),
        ...Array(receipts).fill("ack_result"),
      ]);
    };
    await expectUncertain(1);
    await stop(runner.child);
    // Simulate an older Runner that persisted an invalid status before
    // validation. Resume must inspect the task instead of issuing a new start.
    const old = openPrivateDatabase(home, "jobs.sqlite3");
    try {
      const path =
        engine === "native" ? "$.steps.review" : "$.graph_reports.review";
      const state = engine === "native" ? "pending" : "completed";
      expect(
        Number(
          old
            .prepare(`UPDATE checkpoints SET data=json_set(data,?,?)
              WHERE job_id=? AND json_extract(data,?)=?`)
            .run(`${path}.state`, state, job.id, `${path}.task_id`, ownerTask)
            .changes,
        ),
      ).toBe(1);
    } finally {
      old.close();
    }
    runner = await startRunner();
    expect(await runner.request({ op: "submit", submission })).toMatchObject({
      job: { id: job.id, state: "uncertain" },
    });
    let inspections = 1;
    for (const simulated of [
      "different-report",
      "missing",
      "not-recorded",
      "missing-state",
      "pending",
      "no-report",
      "missing-schema",
      "wrong-schema",
      "unknown-version",
      "invalid-outcome",
      "missing-attempt",
      "empty-report",
    ]) {
      reply = simulated;
      await runner.request({ op: "resume", id: job.id });
      await expectUncertain(++inspections);
    }
    inspections++;
    for (const [index, simulated] of [
      "boolean",
      "attempt",
      "content",
    ].entries()) {
      reply = simulated;
      await runner.request({ op: "resume", id: job.id });
      await expectUncertain(inspections, index + 1);
      if (reply === "boolean") {
        await stop(runner.child);
        if (engine === "native") {
          // An older Runner persisted a boolean without a report binding.
          const db = openPrivateDatabase(home, "jobs.sqlite3");
          try {
            expect(
              Number(
                db
                  .prepare(`UPDATE checkpoints
              SET data=json_set(data,'$.steps.review.acknowledged',json('true'))
              WHERE job_id=? AND json_extract(data,'$.native_report_bindings.review') IS NULL`)
                  .run(job.id).changes,
              ),
            ).toBe(1);
          } finally {
            db.close();
          }
        }
        runner = await startRunner();
      }
    }
    reply = "confirmed";
    await runner.request({ op: "resume", id: job.id });
    await vi.waitFor(
      async () => {
        expect(
          await runner.request({ op: "inspect", id: job.id }),
        ).toMatchObject({ state: "completed" });
      },
      { timeout: 8000 },
    );
    expect(acknowledgments).toEqual(
      Array(4).fill({
        job_id: job.id,
        step_id: "review",
        report_binding: `sha256:${canonicalDigest([1, job.id, "review", report])}`,
      }),
    );
    expect(requests).toEqual([
      first,
      ...Array(inspections).fill("inspect"),
      ...Array(4).fill("ack_result"),
      ...(engine === "native" ? ["publish"] : []),
    ]);
  },
  45000,
);

test.skipIf(!binary || !sentinelPython)(
  "authorizes native chat start and delivery independently and recovers a lost start reply",
  async () => {
    const root = await scratch();
    const sentinel = await startSentinel(root);
    functionExit.push(sentinel.close);
    const socketPath = join(root, "suite.sock");
    const requests: { op: string; jobId: string }[] = [];
    const startedJobs = new Set<string>();
    await effectOwner(socketPath, ({ op, args }) => {
      const jobId = args.job_id;
      requests.push({ op, jobId });
      if (op === "start" && !startedJobs.has(jobId)) {
        startedJobs.add(jobId);
        return null;
      }
      const data =
        op === "start"
          ? { state: "running" }
          : op === "inspect"
            ? {
                state: "completed",
                result: { report: "private native report" },
              }
            : {
                acknowledged: true,
                ...workflowStopReceipt(op, args),
              };
      return { ok: true, data };
    });
    const runner = await start(
      join(root, "runner"),
      { ...effectSettings(sentinel), RUNNER_SENTINEL_EFFECTS: "1" },
      ["--suite-socket", socketPath],
    );
    const journal = new OperationJournal(root);
    close.push(() => journal.close());
    const facade = new WorkflowControl({
      scope: "suite",
      journal,
      route: { id: "runner", request: runner.request },
    });
    const workflow = {
      format: "aixand.chat-workflow",
      version: 1,
      name: "Scoped report",
      profile: "work",
      project_id: "00000000-0000-4000-8000-000000000020",
      origin_chat_id: "00000000-0000-4000-8000-000000000010",
      steps: [
        {
          id: "review",
          title: "Review",
          instruction: "Summarize the material.",
        },
      ],
      delivery_step: "review",
    };
    const allowed = await facade.submit({
      key: "allowed-native-chat",
      workflow,
    });
    await vi.waitFor(
      async () =>
        expect(await facade.result("allowed-native-chat")).toMatchObject({
          state: "completed",
        }),
      { timeout: 6_000 },
    );
    const events = (await facade.events("allowed-native-chat")).events.filter(
      (event) => event.kind === "policy_effect_authorized",
    );
    expect(events).toMatchObject([
      { data: { operation: "runner.chat.start", invocation_id: "review" } },
      { data: { operation: "runner.chat.publish", invocation_id: "delivery" } },
    ]);
    expect(
      requests
        .filter((request) => request.jobId === allowed.job.id)
        .map(({ op }) => op),
    ).toEqual(["start", "inspect", "ack_result", "publish"]);

    const forbidden = await facade.submit({
      key: "denied-native-delivery",
      workflow: {
        ...workflow,
        origin_chat_id: "00000000-0000-4000-8000-000000000011",
      },
    });
    await vi.waitFor(
      async () =>
        expect(await facade.result("denied-native-delivery")).toMatchObject({
          state: "blocked",
          error: { code: "policy_denied" },
        }),
      { timeout: 6_000 },
    );
    expect(
      requests
        .filter((request) => request.jobId === forbidden.job.id)
        .map(({ op }) => op),
    ).toEqual(["start", "inspect", "ack_result"]);
    const deniedStage = await facade.submit({
      key: "denied-native-start",
      workflow: {
        ...workflow,
        origin_chat_id: "00000000-0000-4000-8000-000000000011",
        steps: [{ ...workflow.steps[0], id: "denied" }],
        delivery_step: "denied",
      },
    });
    await vi.waitFor(async () =>
      expect(await facade.result("denied-native-start")).toMatchObject({
        state: "blocked",
        error: { code: "policy_denied" },
      }),
    );
    expect(
      requests.filter((request) => request.jobId === deniedStage.job.id),
    ).toEqual([]);
  },
  20_000,
);

test
  .skipIf(!binary || !irCli || !sentinelPython)
  .each(["graph", "native SDK"] as const)(
  "reviews one pinned compensation for an exact terminal failed %s chat and recovers the accepted job",
  async (engine) => {
    const root = await scratch();
    const sentinel = await startSentinel(root);
    functionExit.push(sentinel.close);
    const socket = join(root, "compensation-effects.sock");
    const native = engine === "native SDK";
    const failedReport = {
      schema: "orchestration-mcp/task-result-1",
      task_id: "failed-owner-task",
      attempt_id: "owner-task-attempt",
      outcome: "failed",
      report: "The owner returned a private failure report.",
    };
    let failed = true;
    let holdPublication = native;
    let publicationAttempts = 0;
    let acknowledgments = 0;
    await effectOwner(socket, ({ op, args }) => {
      if (op === "graph_start_v2" || op === "start")
        return {
          ok: true,
          data: {
            state: failed ? "failed" : "uncertain",
            task_id: failed ? "failed-owner-task" : "unconfirmed-owner-task",
            error: "The owner did not complete this task",
            ...(native && failed ? { result: failedReport } : {}),
          },
        };
      if (op === "publish" && holdPublication) {
        publicationAttempts += 1;
        return {
          ok: false,
          error: {
            code: "suite_unavailable",
            message: "Hold the failed report publication",
          },
        };
      }
      if (op === "ack_result") {
        acknowledgments += 1;
        return {
          ok: true,
          data: {
            acknowledged: true,
            ...(native
              ? {
                  report_binding: `sha256:${canonicalDigest([1, args.job_id, "review", failedReport])}`,
                  failed_report: {
                    task_id: failedReport.task_id,
                    digest: `sha256:${canonicalDigest(failedReport)}`,
                  },
                }
              : {}),
          },
        };
      }
      if (op === "publish" || op === "graph_publish")
        return { ok: true, data: { message_id: 1 } };
      return {
        ok: true,
        data: {
          valid: true,
          ...workflowStopReceipt(op, args),
        },
      };
    });
    let runner = await start(join(root, "runner"), {}, [
      "--effect-host",
      socket,
    ]);
    const policy = new SentinelPolicy({
      url: sentinel.url,
      token: sentinel.client,
      project: "fixture-project",
      actor: "fixture-actor",
    });
    const scope = "suite:failed-chat";
    const state = join(root, "conductor");
    const definitions = openLocalWorkflowDefinitions({
      directory: join(root, "definitions"),
      scope,
      irCliPath: irCli,
    });
    close.push(() => definitions.close());
    const definitionSource = JSON.stringify({
      ir_version: "0.1",
      name: "compensating_workflow",
      inputs: { target: { type: { kind: "string" } } },
      body: { kind: "sequence", steps: [] },
      outputs: {},
    });
    const { reference } = await definitions.publish({
      definitionId: "reviewed-compensation",
      source: definitionSource,
    });
    const { reference: unreviewed } = await definitions.publish({
      definitionId: "unreviewed-compensation",
      source: definitionSource,
    });
    function control(route = runner.request) {
      const journal = new OperationJournal(state);
      close.push(() => journal.close());
      return new WorkflowControl({
        scope,
        journal,
        route: { id: "runner", request: route },
        definitions,
        policy,
      });
    }
    let source = control();
    const workflow = native
      ? {
          format: "aixand.chat-workflow",
          version: 1,
          name: "Failed native task",
          profile: "work",
          project_id: "00000000-0000-4000-8000-000000000020",
          origin_chat_id: "00000000-0000-4000-8000-000000000010",
          steps: [
            { id: "review", title: "Review", instruction: "Review privately" },
          ],
          delivery_step: "review",
        }
      : {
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
            name: "failed_task",
            inputs: {},
            body: {
              kind: "sequence",
              steps: [
                {
                  kind: "operation",
                  id: "review",
                  operation: { id: "aixand.project.chat", version: "1.0.0" },
                  inputs: {
                    title: { kind: "literal", value: "Review" },
                    instruction: { kind: "literal", value: "Review privately" },
                    reports: { kind: "literal", value: {} },
                  },
                },
              ],
            },
            outputs: {},
          },
        };
    const initial = await source.submit({
      key: "failed-chat-original",
      workflow,
    });
    let interruptedAttempt: string | null | undefined;
    if (native) {
      await vi.waitFor(() => expect(publicationAttempts).toBeGreaterThan(0));
      interruptedAttempt = (await source.lookup("failed-chat-original"))?.job
        ?.attempt_id;
      expect(interruptedAttempt).toEqual(expect.any(String));
      expect(acknowledgments).toBe(1);
      await stop(runner.child);
      holdPublication = false;
      runner = await start(join(root, "runner"), {}, ["--effect-host", socket]);
      source = control();
    }
    await vi.waitFor(async () =>
      expect(await source.result("failed-chat-original")).toMatchObject({
        state: "failed",
      }),
    );
    const original = await source.lookup("failed-chat-original");
    if (!original?.job?.attempt_id)
      throw new Error("Expected the actor's owned attempt.");
    const failedEffect = {
      key: "failed-chat-original",
      attemptId: original.job.attempt_id,
      invocationId: "review",
      ...(native ? { operation: "runner.chat.start" as const } : {}),
    };
    const proof = await source.failedChatEffect(failedEffect);
    expect(proof).toMatchObject({
      job_id: initial.job.id,
      owner_task_id: "failed-owner-task",
      report_digest: expect.any(String),
      operation: native ? "runner.chat.start" : "aixand.project.chat",
    });
    expect(proof).not.toHaveProperty("error");
    if (native) {
      expect(original.job.attempt_id).not.toBe(interruptedAttempt);
      expect(acknowledgments).toBe(2);
      expect(proof.report_digest).toBe(
        `sha256:${canonicalDigest(failedReport)}`,
      );
      expect(JSON.stringify(proof)).not.toContain(failedReport.report);
      await expect(
        source.failedChatEffect({
          key: failedEffect.key,
          attemptId: failedEffect.attemptId,
          invocationId: failedEffect.invocationId,
        }),
      ).rejects.toMatchObject({ code: "failed_effect_unavailable" });
    }
    await expect(
      source.failedChatEffect({ ...failedEffect, attemptId: "stale-attempt" }),
    ).rejects.toMatchObject({ code: "failed_effect_unavailable" });
    failed = false;
    await source.submit({ key: "uncertain-chat-original", workflow });
    await vi.waitFor(async () =>
      expect(await source.result("uncertain-chat-original")).toMatchObject({
        state: "uncertain",
      }),
    );
    const uncertain = await source.lookup("uncertain-chat-original");
    if (!uncertain?.job?.attempt_id)
      throw new Error("Expected retained uncertain attempt.");
    await expect(
      source.compensate({
        key: "unconfirmed",
        reference,
        reason: "Cannot compensate uncertainty",
        source: {
          ...failedEffect,
          key: "uncertain-chat-original",
          attemptId: uncertain.job.attempt_id,
          ownerTaskId: "unconfirmed-owner-task",
          reportDigest: proof.report_digest,
        },
      }),
    ).rejects.toMatchObject({ code: "failed_effect_unavailable" });
    const callsBefore = await runner.request({ op: "list" });
    const request = {
      key: "reviewed-compensation-request",
      reference,
      inputs: { target: "reviewed" },
      reason: "Restore the reviewed state",
      source: {
        ...failedEffect,
        ownerTaskId: proof.owner_task_id,
        reportDigest: proof.report_digest,
      },
    };
    await expect(
      source.compensate({
        ...request,
        key: "unreviewed-compensation",
        reference: unreviewed,
        reason: "Unreviewed compensation",
      }),
    ).rejects.toMatchObject({
      code: "policy_denied",
      decision: { reason: "independent_review_required" },
    });
    expect(await runner.request({ op: "list" })).toEqual(callsBefore);
    const waiting = await source.compensate(request).catch((error) => error);
    expect(waiting).toMatchObject({
      code: "policy_approval_required",
      decision: { approval_id: expect.any(String) },
    });
    expect(await runner.request({ op: "list" })).toEqual(callsBefore);
    const headers = { authorization: `Bearer ${sentinel.operator}` };
    const url = `${sentinel.url}/v1/approvals/${waiting.decision.approval_id}`;
    expect(await (await fetch(url, { headers })).json()).toMatchObject({
      request: {
        context: { conductor_scope: scope, owner_route: "runner" },
        parameters: {
          failed_effect: {
            job_id: initial.job.id,
            owner_task_id: proof.owner_task_id,
            report_digest: proof.report_digest,
          },
          definition: reference,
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
    let dropped = false;
    const lossy = control(async (message) => {
      if (dropped)
        throw new RunnerTransportError(
          "The compensation response was lost",
          "runner_connection",
        );
      const value = await runner.request(message);
      if (message.op === "submit") {
        dropped = true;
        throw new RunnerTransportError(
          "The compensation response was lost",
          "runner_connection",
        );
      }
      return value;
    });
    const retry = structuredClone(request);
    const inspect = policy.inspectApprovalStatus.bind(policy);
    const inspection = vi
      .spyOn(policy, "inspectApprovalStatus")
      .mockImplementationOnce(async (id) => {
        const status = await inspect(id);
        retry.inputs.target = "changed-after-review";
        return status;
      });
    await expect(lossy.compensate(retry)).rejects.toMatchObject({
      code: "runner_connection",
    });
    inspection.mockRestore();
    expect(retry.inputs.target).toBe("changed-after-review");
    expect(dropped).toBe(true);
    const restored = control();
    const compensation = await restored.compensate(request);
    expect(compensation).toMatchObject({
      replayed: true,
      policyDecisionId: expect.any(String),
      job: {
        submission: {
          inputs: request.inputs,
          metadata: {
            "conductor.compensation": {
              source: { owner_task_id: proof.owner_task_id },
            },
          },
        },
      },
    });
    await vi.waitFor(async () =>
      expect(await restored.result(compensation.reference.key)).toMatchObject({
        state: "completed",
      }),
    );
    expect((await restored.compensate(request)).reference.jobId).toBe(
      compensation.reference.jobId,
    );
    await expect(
      restored.compensate({
        ...request,
        reason: "Different reason with the same operation key",
      }),
    ).rejects.toMatchObject({ code: "conflict" });
    expect(await runner.request({ op: "list" })).toMatchObject({
      jobs: [expect.any(Object), expect.any(Object), expect.any(Object)],
    });
    await stop(runner.child);
    const protectedRunner = await start(
      join(root, "runner"),
      {
        ...effectSettings(sentinel),
        RUNNER_SENTINEL_WORKFLOW_ACCESS: "1",
      },
      ["--effect-host", socket],
    );
    const recoveryJournal = new OperationJournal(state);
    close.push(() => recoveryJournal.close());
    const recovery = new WorkflowControl({
      scope,
      journal: recoveryJournal,
      route: { id: "runner", request: protectedRunner.request },
    });
    const resumed = await recovery.resume("uncertain-chat-original");
    expect(resumed).toMatchObject({
      id: uncertain.job.id,
      state: "queued",
      submission: null,
      submission_binding: {
        key: uncertain.job.submission.key,
        digest: expect.any(String),
      },
    });
    expect(JSON.stringify(resumed)).not.toContain("Review privately");
  },
  25_000,
);

function retryReviewGraph() {
  return {
    format: "aixand.workflow-graph",
    version: 2,
    context: {
      projectId: "00000000-0000-4000-8000-000000000020",
      originChatId: "00000000-0000-4000-8000-000000000010",
    },
    groups: { review: ["review"], deliver: ["deliver"] },
    dependencies: { review: [], deliver: ["review"] },
    retryPolicies: { review: { version: 1, maxAttempts: 2, delayMs: 1 } },
    workflow: {
      ir_version: "0.1",
      name: "Scoped effect graph",
      inputs: {},
      body: {
        kind: "sequence",
        steps: [
          {
            kind: "operation",
            id: "review",
            operation: { id: "aixand.project.chat", version: "1.0.0" },
            inputs: {
              title: { kind: "literal", value: "Review" },
              instruction: { kind: "literal", value: "Review privately" },
              reports: { kind: "literal", value: {} },
            },
          },
          {
            kind: "operation",
            id: "deliver",
            operation: { id: "carrier.human.deliver", version: "1.0.0" },
            inputs: {
              title: { kind: "literal", value: "Review" },
              value: {
                kind: "ref",
                source: "step",
                step: "review",
                output: "result",
              },
            },
          },
        ],
      },
      outputs: {
        delivery: {
          type: { kind: "json" },
          value: {
            kind: "ref",
            source: "step",
            step: "deliver",
            output: "delivery",
          },
        },
      },
    },
  };
}

test.skipIf(!binary || !sentinelPython).each([false, true])(
  "checks sealed graph retry limits and reviews the next attempt across a Runner restart with budget overrun %s",
  async (overrun) => {
    const root = await scratch();
    const sentinel = await startSentinel(root, 100, {
      tokenEstimateRequired: true,
    });
    functionExit.push(sentinel.close);
    if (!sentinelPython) throw new Error("Missing Sentinel fixture");
    execFileSync(sentinelPython, [
      "-c",
      `
from importlib.resources import files
import json, sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
policy = json.loads(files("sentinel").joinpath("examples", "runner-graph-chat-retries.json").read_text())
policy["scope"]["id"] = "fixture-project"
draft = s.save_draft(policy)
s.publish(policy["id"], expected_generation=draft["draft_generation"])
`,
      join(root, "sentinel.sqlite3"),
    ]);
    const socket = join(root, "effects.sock");
    const attempts: { id: string; ordinal: number }[] = [];
    let receipts = overrun;
    let refusedAt = Number.POSITIVE_INFINITY;
    await effectOwner(socket, ({ op, args }) => {
      if (op === "graph_retry_support")
        return { ok: true, data: { receipt_version: receipts ? 1 : 0 } };
      if (op === "graph_start_retry" || op === "graph_start_v2") {
        const attempt = (
          args as unknown as { retry_attempt?: { id: string; ordinal: number } }
        ).retry_attempt;
        attempts.push(attempt ?? { id: "unqualified", ordinal: 0 });
        if (attempt?.ordinal === 1) refusedAt = Date.now();
        return { ok: true, data: { retry_rejection: attempt } };
      }
      if (op === "publish" || op === "graph_publish")
        return { ok: true, data: { message_id: 1 } };
      return {
        ok: true,
        data: {
          valid: true,
          ...workflowStopReceipt(op, args),
        },
      };
    });
    const home = join(root, "runner");
    const settings = {
      ...effectSettings(sentinel),
      RUNNER_SENTINEL_EFFECTS: "1",
      ...(overrun
        ? {
            RUNNER_SENTINEL_ROOT_BUDGETS: "1",
            RUNNER_SENTINEL_ROOT_USAGE_ESTIMATE: '{"tokens":10}',
          }
        : {}),
    };
    const args = ["--effect-host", socket];
    const runner = await start(home, settings, args);
    const journal = new OperationJournal(root);
    close.push(() => journal.close());
    const control = new WorkflowControl({
      scope: "suite",
      journal,
      route: { id: "runner", request: runner.request },
    });
    const submit = (key: string, maxAttempts: number, delayMs: number) =>
      control.submit({
        key,
        workflow: {
          ...retryReviewGraph(),
          retryPolicies: { review: { version: 1, maxAttempts, delayMs } },
        },
      });
    if (!overrun) {
      for (const [key, maximum, delay] of [
        ["no-receipts", 2, 250],
        ["too-many", 4, 250],
        ["too-fast", 2, 249],
        ["too-slow", 2, 30001],
      ] as const) {
        await submit(key, maximum, delay);
        await vi.waitFor(
          async () =>
            expect(await control.result(key)).toMatchObject({
              state: "blocked",
              error: { code: "policy_denied" },
            }),
          { timeout: 5000 },
        );
        expect(attempts).toHaveLength(0);
        receipts = true;
      }
    }
    await submit(key, 2, 250);
    const approvalId = await vi.waitFor(
      async () => {
        const event = (await control.events(key)).events.find(
          (event) => event.kind === "policy_approval_required",
        );
        expect(event?.data).toMatchObject({
          operation: "runner.graph.chat.start",
          invocation_id: "review:2",
        });
        if (!event) throw new Error("Missing graph retry review");
        return (event.data as { approval_id: string }).approval_id;
      },
      { timeout: 7000 },
    );
    expect(attempts.map((attempt) => attempt.ordinal)).toEqual([1]);
    expect(Date.now() - refusedAt).toBeGreaterThanOrEqual(250);
    await stop(runner.child);
    await start(home, settings, args);
    const endpoint = `${sentinel.url}/v1/approvals/${approvalId}`;
    const headers = {
      authorization: `Bearer ${sentinel.operator}`,
      "content-type": "application/json",
    };
    const pending = await fetch(endpoint, { headers });
    expect(pending.status).toBe(200);
    const details = await pending.json();
    expect(details).toMatchObject({
      request: {
        parameters: {
          effect: {
            stage_id: "review",
            attempt_ordinal: 2,
            retry_policy: {
              max_attempts: 2,
              delay_ms: 250,
              owner_receipts: true,
            },
          },
        },
      },
    });
    expect(JSON.stringify(details)).not.toContain("Review privately");
    expect(attempts).toHaveLength(1);
    const decision = (await control.lookup(key))?.reference.runDecisionId;
    if (overrun) {
      expect(decision).toEqual(expect.any(String));
      const usage = await fetch(`${sentinel.url}/v1/token-usage`, {
        method: "POST",
        headers: { ...headers, authorization: `Bearer ${sentinel.meter}` },
        body: JSON.stringify({
          schema_version: 1,
          decision_id: decision,
          receipt_id: "retry-overrun",
          input_tokens: 11,
          output_tokens: 0,
        }),
      });
      expect(usage.status).toBe(200);
    }
    const response = await fetch(`${endpoint}/review`, {
      method: "POST",
      headers,
      body: JSON.stringify({ resolution: "approved" }),
    });
    expect(response.status).toBe(200);
    await vi.waitFor(
      async () =>
        expect(await control.result(key)).toMatchObject({
          state: "failed",
          error: overrun
            ? {
                code: "budget_dispatch_blocked",
                details: {
                  decision_id: decision,
                  reason: "workflow_token_budget_changed",
                },
              }
            : { code: "retry_exhausted" },
        }),
      { timeout: 8000 },
    );
    if (overrun) {
      expect(attempts.map((attempt) => attempt.ordinal)).toEqual([1]);
      return;
    }
    expect(attempts.map((attempt) => attempt.ordinal)).toEqual([1, 2]);
    expect(attempts[0]?.id).not.toBe(attempts[1]?.id);
  },
  45000,
);

test.skipIf(!binary || !sentinelPython)(
  "checks each fresh graph chat attempt and resumes an approved failure delivery",
  async () => {
    const root = await scratch();
    const sentinel = await startSentinel(root);
    functionExit.push(sentinel.close);
    const socket = join(root, "effects.sock");
    const calls: string[] = [];
    await effectOwner(socket, ({ op, args }) => {
      calls.push(op);
      if (op === "graph_start_v2") {
        return {
          ok: false,
          error: {
            code: "retryable_effect_rejected",
            message: "Fixture rejected before acceptance",
          },
        };
      }
      if (op === "publish" || op === "graph_publish")
        return { ok: true, data: { message_id: 1 } };
      return {
        ok: true,
        data: {
          valid: true,
          ...workflowStopReceipt(op, args),
        },
      };
    });
    const home = join(root, "runner");
    const settings = {
      ...effectSettings(sentinel),
      RUNNER_SENTINEL_EFFECTS: "1",
    };
    const args = ["--effect-host", socket];
    const runner = await start(home, settings, args);
    const journal = new OperationJournal(root);
    close.push(() => journal.close());
    const control = new WorkflowControl({
      scope: "suite",
      journal,
      route: { id: "runner", request: runner.request },
    });
    const workflow = retryReviewGraph();
    await control.submit({ key, workflow });
    await vi.waitFor(
      async () =>
        expect(await control.result(key)).toMatchObject({
          state: "blocked",
          error: {
            code: "policy_denied",
            details: { failure_delivery: { code: "policy_denied" } },
          },
        }),
      { timeout: 5_000 },
    );
    expect(calls.filter((op) => op === "graph_start_v2")).toHaveLength(1);
    expect(calls).not.toContain("graph_publish");
    const events = (await control.events(key)).events.filter(
      (event) => event.kind === "policy_effect_authorized",
    );
    expect(events).toMatchObject([
      { data: { operation: "runner.binding.invoke", invocation_id: "review" } },
      {
        data: {
          operation: "runner.graph.chat.start",
          invocation_id: "review:1",
        },
      },
    ]);

    const pending = "graph-failure-delivery-approval";
    await control.submit({
      key: pending,
      workflow: {
        ...workflow,
        context: {
          ...workflow.context,
          originChatId: "00000000-0000-4000-8000-000000000011",
        },
      },
    });
    const approvalId = await vi.waitFor(async () => {
      const approval = (await control.events(pending)).events.find(
        (event) => event.kind === "policy_approval_required",
      );
      expect(approval?.data).toMatchObject({
        operation: "runner.graph.publish",
        invocation_id: "failure-delivery",
        approval_id: expect.any(String),
      });
      return String(
        (approval?.data as { approval_id: string } | undefined)?.approval_id,
      );
    });
    expect(calls).not.toContain("graph_publish");
    await stop(runner.child);
    await start(home, settings, args);
    await vi.waitFor(async () => {
      expect(await control.result(pending)).toMatchObject({ state: "running" });
    });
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
    await vi.waitFor(
      async () => {
        expect(await control.result(pending)).toMatchObject({
          state: "blocked",
          error: { code: "policy_denied" },
        });
      },
      { timeout: 5_000 },
    );
    expect(calls.filter((op) => op === "graph_start_v2")).toHaveLength(2);
    expect(calls.filter((op) => op === "graph_publish")).toHaveLength(1);
  },
  15_000,
);

test.skipIf(!binary || !irCli || !sentinelPython)(
  "recovers one Runner-owned root budget and shares it with Conductor submissions",
  async () => {
    if (!binary || !irCli)
      throw new Error("Configure the Runner and IR executables.");
    const root = await scratch();
    const sentinel = await startSentinel(root, 10, {
      jobLimit: 1,
      tokenEstimateRequired: true,
    });
    functionExit.push(sentinel.close);
    let lostDecision: string | undefined;
    let dropStart = true;
    const proxy = createServer((incoming, outgoing) => {
      void (async () => {
        const chunks: Buffer[] = [];
        for await (const chunk of incoming) chunks.push(Buffer.from(chunk));
        const body = Buffer.concat(chunks).toString();
        const upstream = await fetch(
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
        const reply = await upstream.text();
        const decision = JSON.parse(reply);
        if (dropStart && decision.started === true) {
          lostDecision = decision.decision_id;
          outgoing.destroy();
          return;
        }
        outgoing
          .writeHead(upstream.status, { "content-type": "application/json" })
          .end(reply);
      })().catch(() => outgoing.destroy());
    });
    const listening = once(proxy, "listening");
    proxy.listen(0, "127.0.0.1");
    await listening;
    functionExit.unshift(async () => {
      const closed = once(proxy, "close");
      proxy.close();
      proxy.closeAllConnections();
      await closed;
    });
    const url = `http://127.0.0.1:${(proxy.address() as AddressInfo).port}`;
    const scope = "suite";
    const home = join(root, "runner");
    const definitions = openLocalWorkflowDefinitions({
      directory: root,
      scope,
      irCliPath: irCli,
    });
    const journal = new OperationJournal(join(root, "operations"));
    close.push(
      () => definitions.close(),
      () => journal.close(),
    );
    const policy = new SentinelPolicy({
      url,
      token: sentinel.client,
      project: "fixture-project",
      actor: "fixture-actor",
    });
    const workflow = await fixture("verify");
    const inputs = await fixture("inputs");
    const { reference } = await definitions.publish({
      definitionId: "review-root",
      source: JSON.stringify(workflow),
    });
    const config = {
      ...effectSettings(sentinel),
      RUNNER_SENTINEL_URL: url,
      RUNNER_WORKFLOW_DEFINITIONS_HOME: root,
      RUNNER_WORKFLOW_DEFINITIONS_SCOPE: scope,
    };
    const runnerConfig = {
      ...config,
      RUNNER_SENTINEL_ROOT_BUDGETS: "1",
      RUNNER_SENTINEL_ROOT_USAGE_ESTIMATE: '{"tokens":8}',
    };
    const runner = await start(home, runnerConfig);
    expect(await runner.request({ op: "health" })).toMatchObject({
      capabilities: {
        workflow_root_budget: {
          authority: policy.enforcementIdentity,
          scope,
          usage_estimate: { tokens: 8 },
        },
      },
    });
    const submit = {
      op: "submit",
      submission: {
        key: "direct-root",
        workflow,
        inputs,
        metadata: { "conductor.definition_ref": reference },
      },
    };
    const receipt = (await runner.request(submit)) as { job: { id: string } };
    const id = receipt.job.id;
    const approval = await vi.waitFor(async () => {
      const job = (await runner.request({ op: "inspect", id })) as {
        root_budget: { approval_id: string };
      };
      expect(job).toMatchObject({
        state: "queued",
        attempt_id: null,
        root_budget: {
          state: "awaiting_approval",
          approval_id: expect.any(String),
        },
      });
      return job.root_budget.approval_id;
    });
    expect(await runner.request(submit)).toMatchObject({
      job: { id, root_budget: { approval_id: approval } },
      replayed: true,
    });
    const operator = { authorization: `Bearer ${sentinel.operator}` };
    const cancelled = (await runner.request({
      ...submit,
      submission: { ...submit.submission, key: "cancelled-during-review" },
    })) as { job: { id: string } };
    const cancelledId = cancelled.job.id;
    const cancelledApproval = await vi.waitFor(async () => {
      const job = (await runner.request({
        op: "inspect",
        id: cancelledId,
      })) as {
        root_budget: { approval_id: string };
      };
      expect(job).toMatchObject({
        state: "queued",
        root_budget: { approval_id: expect.any(String) },
      });
      return job.root_budget.approval_id;
    });
    await runner.request({ op: "cancel", id: cancelledId });
    expect(
      (
        await fetch(
          `${sentinel.url}/v1/approvals/${cancelledApproval}/review`,
          {
            method: "POST",
            headers: { ...operator, "content-type": "application/json" },
            body: JSON.stringify({ resolution: "approved" }),
          },
        )
      ).status,
    ).toBe(200);
    await vi.waitFor(async () => {
      expect(
        await runner.request({ op: "inspect", id: cancelledId }),
      ).toMatchObject({
        state: "cancelled",
        attempt_id: null,
        root_budget: { state: "closed", decision_id: null },
      });
    });
    expect(
      (
        await fetch(`${sentinel.url}/v1/approvals/${approval}/review`, {
          method: "POST",
          headers: { ...operator, "content-type": "application/json" },
          body: JSON.stringify({ resolution: "approved" }),
        })
      ).status,
    ).toBe(200);
    await vi.waitFor(() => expect(lostDecision).toEqual(expect.any(String)));
    expect(await policy.inspectRun(String(lostDecision))).toMatchObject({
      status: "running",
      last_sequence: 1,
    });
    expect(await runner.request({ op: "inspect", id })).toMatchObject({
      state: "queued",
      attempt_id: null,
    });

    const controlWith = (tokens: number) =>
      new WorkflowControl({
        scope,
        journal,
        route: { id: "runner", request: runner.request },
        jobBudget: { policy, heartbeatSeconds: 3, usageEstimate: { tokens } },
      });
    const next = { key: "conductor-root", workflow, inputs };
    await expect(controlWith(7).submit(next)).rejects.toMatchObject({
      code: "budget_owner_conflict",
    });
    await expect(
      runner.request({
        op: "submit_with_budget",
        budget: { owner: "conductor" },
        submission: { ...next, metadata: {} },
      }),
    ).rejects.toMatchObject({ code: "budget_owner_conflict" });
    const control = controlWith(8);
    const competing = await control.submit(next);
    await vi.waitFor(async () => {
      expect(await control.result(next.key)).toMatchObject({
        id: competing.job.id,
        state: "blocked",
        error: { reason: "budget_usage_exhausted" },
      });
    });
    await expect(control.cancel(next.key)).resolves.toMatchObject({
      job: { id: competing.job.id },
    });
    await expect(
      policy.reserveJob(
        {
          scope,
          route: "runner",
          target: "capacity-probe",
          operationKey: "capacity-probe",
          intentDigest: "a".repeat(64),
          context: { conductor_operation: "workflow.submit" },
          usageEstimate: { tokens: 1 },
        },
        "blocked-by-root-capacity",
      ),
    ).rejects.toMatchObject({
      code: "policy_denied",
      decision: { reason: "budget_concurrency_exhausted" },
    });

    await stop(runner.child);
    const weaker = spawn(binary, ["--home", home, "serve"], {
      stdio: "ignore",
      env: { ...process.env, ...config },
    });
    functionExit.push(() => stop(weaker));
    expect(await once(weaker, "exit")).toEqual([1, null]);
    dropStart = false;
    const restarted = await start(home, runnerConfig);
    await vi.waitFor(async () => {
      expect(await restarted.request({ op: "result", id })).toMatchObject({
        state: "completed",
      });
      expect(await policy.inspectRun(String(lostDecision))).toMatchObject({
        status: "succeeded",
      });
    });
    expect(await restarted.request(submit)).toMatchObject({
      replayed: true,
      job: { id },
    });
    const recovered = await control.submit({ ...next, key: "after-release" });
    await vi.waitFor(async () => {
      const run = await control.lookup("after-release");
      expect(run).toMatchObject({
        job: { id: recovered.job.id, state: "completed" },
        reference: { runDecisionId: expect.any(String) },
      });
      expect(
        await policy.inspectRun(String(run?.reference.runDecisionId)),
      ).toMatchObject({ status: "succeeded" });
    });
    const pending = (await restarted.request({
      ...submit,
      submission: { ...submit.submission, key: "retired-before-start" },
    })) as { job: { id: string } };
    const pendingId = pending.job.id;
    const pendingApproval = await vi.waitFor(async () => {
      const job = (await restarted.request({
        op: "inspect",
        id: pendingId,
      })) as {
        root_budget: { approval_id: string };
      };
      expect(job).toMatchObject({
        state: "queued",
        root_budget: { approval_id: expect.any(String) },
      });
      return job.root_budget.approval_id;
    });
    await definitions.retire({
      reference,
      reason: "Retire the queued definition before approval.",
    });
    expect(
      (
        await fetch(`${sentinel.url}/v1/approvals/${pendingApproval}/review`, {
          method: "POST",
          headers: { ...operator, "content-type": "application/json" },
          body: JSON.stringify({ resolution: "approved" }),
        })
      ).status,
    ).toBe(200);
    await vi.waitFor(
      async () => {
        expect(
          await restarted.request({ op: "inspect", id: pendingId }),
        ).toMatchObject({
          state: "blocked",
          attempt_id: null,
          root_budget: { state: "closed", decision_id: null },
          error: { code: "definition_retired" },
        });
      },
      { timeout: 3_000 },
    );
    const audit = await (
      await fetch(`${sentinel.url}/v1/audit?limit=100`, { headers: operator })
    ).json();
    const starts = audit.filter(
      (row: {
        kind: string;
        payload: {
          request?: { operation: string };
          decision?: { started?: boolean };
        };
      }) =>
        row.kind === "decision" &&
        row.payload.request?.operation === "job.run" &&
        row.payload.decision?.started,
    );
    expect(starts).toHaveLength(2);
    expect(
      starts.map(
        (row: {
          payload: { request: { usage_estimate: { tokens: number } } };
        }) => row.payload.request.usage_estimate.tokens,
      ),
    ).toEqual([8, 8]);
  },
  15_000,
);

test.skipIf(!binary || !irCli || !sentinelPython).each([
  { owner: "delegated", phase: "admission" },
  { owner: "runner", phase: "funding" },
  { owner: "conductor", phase: "dispatch" },
] as const)(
  "rechecks the parent budget before composition child $phase under $owner ownership",
  async ({ owner, phase }) => {
    if (!irCli) throw new Error("Configure the IR executable.");
    const root = await scratch();
    const sentinel = await startSentinel(root, 100, {
      jobLimit: 3,
      runUsageGuard: "tokens",
      budgetRecoveryRequired: true,
    });
    functionExit.push(sentinel.close);
    const release = Promise.withResolvers<void>();
    let handoff = false;
    let parentDecision: string | undefined;
    let childDecision: string | undefined;
    let outage = false;
    let unconfirmedChecks = 0;
    const parentChecks: string[] = [];
    const proxyUrl = async () => {
      const proxy = createServer((incoming, outgoing) => {
        void (async () => {
          const chunks: Buffer[] = [];
          for await (const chunk of incoming) chunks.push(Buffer.from(chunk));
          const body = Buffer.concat(chunks).toString();
          const operation = body
            ? JSON.parse(body).request?.operation
            : undefined;
          const path = incoming.url ?? "/";
          if (
            parentDecision &&
            path.includes(`/${parentDecision}/`) &&
            path.endsWith("dispatch-budget")
          ) {
            parentChecks.push(path);
            if (outage) {
              unconfirmedChecks++;
              outgoing.writeHead(503).end();
              return;
            }
          }
          const upstream = await fetch(new URL(path, sentinel.url), {
            method: incoming.method,
            headers: {
              authorization: String(incoming.headers.authorization),
              "content-type": "application/json",
            },
            ...(body ? { body } : {}),
          });
          const reply = await upstream.text();
          if (
            operation === "runner.subworkflow.admit" ||
            operation === "runner.child.run"
          ) {
            const decision = JSON.parse(reply);
            if (operation === "runner.child.run" && decision.started === true)
              childDecision = decision.decision_id;
            if (
              !handoff &&
              ((phase === "admission" &&
                operation === "runner.subworkflow.admit" &&
                decision.effect === "ALLOW") ||
                (phase === "dispatch" &&
                  operation === "runner.child.run" &&
                  decision.started === true))
            ) {
              handoff = true;
              await release.promise;
            }
          }
          outgoing
            .writeHead(upstream.status, { "content-type": "application/json" })
            .end(reply);
        })().catch(() => outgoing.destroy());
      });
      const listening = once(proxy, "listening");
      proxy.listen(0, "127.0.0.1");
      await listening;
      functionExit.unshift(async () => {
        release.resolve();
        const closed = once(proxy, "close");
        proxy.close();
        proxy.closeAllConnections();
        await closed;
      });
      return `http://127.0.0.1:${(proxy.address() as AddressInfo).port}`;
    };
    const runnerUrl = await proxyUrl();
    const url = owner === "delegated" ? await proxyUrl() : runnerUrl;
    const scope =
      phase === "funding"
        ? "workspace:budget-restart"
        : "workspace:live-composition-budget";
    const runner = await start(join(root, "runner"), {
      ...effectSettings(sentinel),
      RUNNER_SENTINEL_URL: runnerUrl,
      RUNNER_SENTINEL_SCOPE: scope,
      ...(owner !== "delegated"
        ? { RUNNER_SENTINEL_WORKFLOW_CONTROLS: "1" }
        : {}),
      RUNNER_SENTINEL_CHILD_BUDGETS: "1",
      RUNNER_SENTINEL_CHILD_USAGE_ESTIMATE: '{"tokens":10}',
      ...(owner === "runner"
        ? {
            RUNNER_SENTINEL_ROOT_BUDGETS: "1",
            RUNNER_SENTINEL_ROOT_USAGE_ESTIMATE: '{"tokens":10}',
          }
        : {}),
    });
    const definitions = openLocalWorkflowDefinitions({
      directory: root,
      scope,
      irCliPath: irCli,
    });
    const journal = new OperationJournal(root);
    close.push(
      () => definitions.close(),
      () => journal.close(),
    );
    const source = await fixture("verify");
    const publish = async (definitionId: string) =>
      (
        await definitions.publish({
          definitionId,
          source: JSON.stringify(source),
        })
      ).reference;
    const head = await publish("head");
    const child = await publish("budget-child");
    const inputs = await fixture("inputs");
    const workflow = await prepareSubworkflows(
      {
        schema: "aixand.workflow-composition/v2",
        root: head,
        definitions: [
          {
            reference: head,
            calls: [
              {
                id: "follow",
                child,
                results: [],
                arguments: Object.keys(inputs).map((name) => ({
                  input: name,
                  value: { source: "parent_input", name },
                })),
                ...(phase === "admission"
                  ? {}
                  : {
                      forEach: {
                        collection: {
                          source: "literal" as const,
                          value: ["one", "two"],
                        },
                        itemType: { kind: "string" as const },
                        maxItems: 2,
                        parallelism: 1,
                      },
                    }),
              },
            ],
          },
          { reference: child, calls: [] },
        ],
      },
      definitions,
      localAuthoring(irCli),
    );
    const policy = new SentinelPolicy({
      url,
      token: sentinel.client,
      project: "fixture-project",
      actor: "fixture-actor",
    });
    const control = new WorkflowControl({
      scope,
      journal,
      definitions,
      route: { id: "runner", request: runner.request },
      jobBudget: { policy, usageEstimate: { tokens: 10 }, heartbeatSeconds: 3 },
      ...(owner === "delegated" ? { policy } : {}),
    });
    await control.submit({ key, workflow, inputs });
    parentDecision = await vi.waitFor(
      async () => {
        const decision = (await control.lookup(key))?.reference.runDecisionId;
        expect(decision).toEqual(expect.any(String));
        return decision;
      },
      { timeout: 7_000 },
    );
    const headers = {
      authorization: `Bearer ${sentinel.operator}`,
      "content-type": "application/json",
    };
    const fundingReview =
      phase === "funding"
        ? await vi.waitFor(
            async () => {
              const response = await fetch(`${sentinel.url}/v1/approvals`, {
                headers,
              });
              const approvals = (await response.json()) as {
                approval_id: string;
                request: { operation: string };
              }[];
              const review = approvals.find(
                ({ request }) => request.operation === "runner.child.run",
              );
              expect(review).toBeDefined();
              return review;
            },
            { timeout: 7_000 },
          )
        : undefined;
    if (!fundingReview)
      await vi.waitFor(() => expect(handoff).toBe(true), { timeout: 7_000 });
    const children = async () =>
      (await control.events(key)).events.filter(
        ({ kind }) => kind === "subworkflow_admitted",
      );
    const before = await children();
    expect(before).toHaveLength(phase === "admission" ? 0 : 1);
    const meter = await fetch(`${sentinel.url}/v1/token-usage`, {
      method: "POST",
      headers: { ...headers, authorization: `Bearer ${sentinel.meter}` },
      body: JSON.stringify({
        schema_version: 1,
        decision_id: parentDecision,
        receipt_id: "parent-overrun",
        input_tokens: 11,
        output_tokens: 0,
      }),
    });
    expect(meter.status).toBe(200);
    outage = phase === "dispatch";
    if (fundingReview) {
      const reply = await fetch(
        `${sentinel.url}/v1/approvals/${fundingReview.approval_id}/review`,
        {
          method: "POST",
          headers,
          body: JSON.stringify({ resolution: "approved" }),
        },
      );
      expect(reply.status).toBe(200);
    }
    release.resolve();
    const id = (before[0]?.data as { job_id?: string } | undefined)?.job_id;
    if (outage) {
      await vi.waitFor(() => expect(unconfirmedChecks).toBeGreaterThan(0), {
        timeout: 6_000,
      });
      const unrelated = await runner.request({
        op: "submit",
        submission: { key: "unrelated", workflow: source, inputs },
      });
      await vi.waitFor(
        async () => {
          expect(
            await runner.request({ op: "inspect", id: unrelated.job.id }),
          ).toMatchObject({ state: "completed" });
        },
        { timeout: 6_000 },
      );
      expect(await runner.request({ op: "inspect", id })).toMatchObject({
        state: "queued",
        attempt_id: null,
      });
      outage = false;
    }
    const denial = {
      code: "budget_dispatch_blocked",
      details: {
        decision_id: parentDecision,
        reason: "budget_run_usage_exceeded",
      },
    };
    await vi.waitFor(
      async () => {
        expect(await control.result(key)).toMatchObject({
          state: "blocked",
          error:
            phase === "admission" ? denial : { code: "subworkflow_blocked" },
        });
      },
      { timeout: 9_000 },
    );
    expect(await children()).toEqual(before);
    if (id)
      expect(await runner.request({ op: "inspect", id })).toMatchObject({
        state: "blocked",
        attempt_id: null,
        error: denial,
      });
    expect(parentChecks).toContain(
      "/v1/runs/" +
        parentDecision +
        "/" +
        (owner === "delegated" ? "delegated-" : "") +
        "dispatch-budget",
    );
    if (phase === "dispatch") {
      expect(childDecision).toEqual(expect.any(String));
      await vi.waitFor(
        async () => {
          expect(await policy.inspectRun(String(childDecision))).toMatchObject({
            status: "failed",
          });
        },
        { timeout: 7_000 },
      );
    } else {
      expect(childDecision).toBeUndefined();
    }
  },
  45_000,
);

test.skipIf(!binary || !irCli || !sentinelPython).each([
  { owner: "conductor", phase: "approved child handoff" },
  { owner: "conductor", phase: "unanswered child review" },
  { owner: "runner", phase: "funded child claim" },
  { owner: "conductor", phase: "queued child budget" },
] as const)(
  "enforces a composition deadline at $phase under $owner ownership",
  async ({ owner, phase }) => {
    if (!irCli) throw new Error("Configure the IR executable.");
    const root = await scratch();
    const queuedBudget = phase === "queued child budget";
    const delayedChild = phase === "approved child handoff";
    const unanswered = phase === "unanswered child review";
    const childNeverAdmitted = delayedChild || unanswered;
    const sentinel = await startSentinel(root, undefined, {
      runDeadline: { seconds: unanswered ? 6 : 2 },
      jobLimit: queuedBudget ? 1 : 2,
      ...(queuedBudget && { jobQueue: { limit: 5, timeout: 60 } }),
    });
    functionExit.push(sentinel.close);
    const releaseHandoff = Promise.withResolvers<void>();
    let handoff: ServerResponse | undefined;
    let delivered = false;
    let childBudget: string | undefined;
    let ticket: string | undefined;
    let admissionReview: string | undefined;
    const budgetReplies: unknown[] = [];
    const proxy = createServer((incoming, outgoing) => {
      void (async () => {
        const chunks: Buffer[] = [];
        for await (const chunk of incoming) chunks.push(Buffer.from(chunk));
        const body = Buffer.concat(chunks).toString();
        const operation = body
          ? JSON.parse(body).request?.operation
          : undefined;
        const upstream = await fetch(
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
        const reply = await upstream.text();
        const decision = JSON.parse(reply);
        if (
          operation === "runner.subworkflow.admit" &&
          decision.effect === "REQUIRE_APPROVAL"
        )
          admissionReview = decision.approval_id;
        if (
          operation === "runner.child.run" ||
          incoming.url?.includes("job-queue")
        ) {
          budgetReplies.push({
            status: upstream.status,
            effect: decision.effect,
            reason: decision.reason,
            state: decision.state,
            error: decision.error,
          });
        }
        if (operation === "runner.child.run") {
          if (decision.started === true) childBudget = decision.decision_id;
          if (decision.job_queue?.id) ticket = decision.job_queue.id;
        }
        if (
          !handoff &&
          ((delayedChild &&
            operation === "runner.subworkflow.admit" &&
            decision.effect === "ALLOW") ||
            (phase === "funded child claim" &&
              operation === "runner.child.run" &&
              decision.started === true))
        ) {
          handoff = outgoing;
          await releaseHandoff.promise;
        }
        if (handoff === outgoing)
          outgoing.once("finish", () => {
            delivered = true;
          });
        outgoing
          .writeHead(upstream.status, { "content-type": "application/json" })
          .end(reply);
      })().catch(() => outgoing.destroy());
    });
    const listening = once(proxy, "listening");
    proxy.listen(0, "127.0.0.1");
    await listening;
    functionExit.unshift(async () => {
      releaseHandoff.resolve();
      const closed = once(proxy, "close");
      proxy.close();
      proxy.closeAllConnections();
      await closed;
    });
    const url = `http://127.0.0.1:${(proxy.address() as AddressInfo).port}`;
    const scope = "workspace:composition-deadline";
    const runner = await start(join(root, "runner"), {
      ...effectSettings(sentinel),
      RUNNER_SENTINEL_URL: url,
      RUNNER_SENTINEL_SCOPE: scope,
      RUNNER_SENTINEL_CHILD_BUDGETS: "1",
      ...(owner === "runner" ? { RUNNER_SENTINEL_ROOT_BUDGETS: "1" } : {}),
    });
    const definitions = openLocalWorkflowDefinitions({
      directory: root,
      scope,
      irCliPath: irCli,
    });
    const journal = new OperationJournal(root);
    close.push(
      () => definitions.close(),
      () => journal.close(),
    );
    const source = JSON.stringify(await fixture("verify"));
    const publish = async (definitionId: string) =>
      (await definitions.publish({ definitionId, source })).reference;
    const head = await publish("head");
    const child = await publish(unanswered ? "review-child" : "budget-child");
    const inputs = await fixture("inputs");
    const workflow = await prepareSubworkflows(
      {
        schema: "aixand.workflow-composition/v2",
        root: head,
        definitions: [
          {
            reference: head,
            calls: [
              {
                id: "follow",
                child,
                results: [],
                arguments: Object.keys(inputs).map((name) => ({
                  input: name,
                  value: { source: "parent_input", name },
                })),
                ...(childNeverAdmitted
                  ? {}
                  : {
                      forEach: {
                        collection: {
                          source: "literal" as const,
                          value: ["one", "two"],
                        },
                        itemType: { kind: "string" as const },
                        maxItems: 2,
                        parallelism: 1,
                      },
                    }),
              },
            ],
          },
          { reference: child, calls: [] },
        ],
      },
      definitions,
      localAuthoring(irCli),
    );
    const policy = new SentinelPolicy({
      url,
      token: sentinel.client,
      project: "fixture-project",
      actor: "fixture-actor",
    });
    const control = new WorkflowControl({
      scope,
      journal,
      definitions,
      route: { id: "runner", request: runner.request },
      jobBudget: { policy, heartbeatSeconds: 3 },
    });
    await control.submit({ key, workflow, inputs });
    const decisionId = await vi.waitFor(
      async () => {
        const admitted = await control.lookup(key);
        const decision = admitted?.reference.runDecisionId;
        expect(decision).toEqual(expect.any(String));
        return String(decision);
      },
      { timeout: 5_000 },
    );
    const deadline = (await policy.inspectRun(decisionId))?.wall_deadline_at;
    expect(deadline).toEqual(expect.any(String));
    const deadlineAt = Date.parse(String(deadline));
    await vi.waitFor(
      () => {
        if (queuedBudget) expect(ticket).toEqual(expect.any(String));
        else if (unanswered)
          expect(admissionReview).toEqual(expect.any(String));
        else
          expect(handoff?.destroyed, JSON.stringify(budgetReplies)).toBe(false);
      },
      { timeout: 5_000 },
    );
    const children = async () =>
      (await control.events(key)).events.filter(
        ({ kind }) => kind === "subworkflow_admitted",
      );
    expect(await children()).toHaveLength(childNeverAdmitted ? 0 : 1);
    const reviewUrl = `${sentinel.url}/v1/approvals/${admissionReview}`;
    const operator = { authorization: `Bearer ${sentinel.operator}` };
    if (unanswered) {
      const review = await (
        await fetch(reviewUrl, { headers: operator })
      ).json();
      expect(review).toMatchObject({ status: "pending" });
      expect(Date.parse(review.expires_at)).toBe(deadlineAt);
    }
    await vi.waitFor(() => expect(Date.now()).toBeGreaterThan(deadlineAt), {
      timeout: 9_000,
    });
    releaseHandoff.resolve();
    await vi.waitFor(
      async () => {
        expect(
          await control.result(key),
          JSON.stringify(budgetReplies),
        ).toMatchObject({
          state: "blocked",
          error: {
            code: childNeverAdmitted
              ? "run_deadline_exceeded"
              : "subworkflow_blocked",
          },
        });
      },
      { timeout: 9_000 },
    );
    if (!queuedBudget && !unanswered) expect(delivered).toBe(true);
    const parkedChildren = await children();
    expect(parkedChildren).toHaveLength(childNeverAdmitted ? 0 : 1);
    if (!childNeverAdmitted) {
      const id = (parkedChildren[0].data as { job_id: string }).job_id;
      expect(await runner.request({ op: "inspect", id })).toMatchObject({
        state: "blocked",
        attempt_id: null,
        error: { code: "run_deadline_exceeded" },
      });
    }
    if (queuedBudget) {
      expect(await policy.inspectJobQueue(String(ticket))).toMatchObject({
        state: "expired",
      });
    } else if (!childNeverAdmitted) {
      expect(childBudget).toEqual(expect.any(String));
      await vi.waitFor(
        async () => {
          const run = await policy.inspectRun(String(childBudget));
          expect(run).toMatchObject({ status: "failed" });
          expect(Date.parse(String(run?.wall_deadline_at))).toBeGreaterThan(
            deadlineAt,
          );
        },
        { timeout: 7_000 },
      );
    } else {
      expect(childBudget).toBeUndefined();
    }
    if (unanswered) {
      expect(
        await (await fetch(reviewUrl, { headers: operator })).json(),
      ).toMatchObject({ status: "expired" });
      const late = await fetch(`${reviewUrl}/review`, {
        method: "POST",
        headers: { ...operator, "content-type": "application/json" },
        body: JSON.stringify({ resolution: "approved" }),
      });
      expect(late.status).toBe(409);
    }
  },
  35_000,
);

test
  .skipIf(!binary || !irCli || !sentinelPython)
  .each([
    "restart",
    "protected restart",
    "capacity",
    "cancel",
    "cancel before commit",
    "queued review cancellation",
    "queued review expiry",
    "reconciled",
  ] as const)(
  "governs Runner child budgets through %s",
  async (scenario) => {
    if (!binary || !irCli || !sentinelPython)
      throw new Error("Configure Runner, IR, and Sentinel executables.");
    const protectedRestart = scenario === "protected restart";
    const beforeCommit = scenario === "cancel before commit";
    const expiredReview = scenario === "queued review expiry";
    const queuedReview =
      scenario === "queued review cancellation" || expiredReview;
    const root = await scratch();
    const sentinel = await startSentinel(
      root,
      scenario === "restart" ? 120 : undefined,
      {
        jobLimit:
          scenario === "capacity" || queuedReview
            ? 1
            : protectedRestart
              ? 3
              : 2,
        ...(queuedReview && {
          jobQueue: { limit: 5, timeout: expiredReview ? 7 : 60 },
        }),
        tokenEstimateRequired: scenario === "restart",
        budgetRecoveryRequired: protectedRestart,
      },
    );
    functionExit.push(sentinel.close);
    let dropStart = scenario !== "capacity" && !queuedReview;
    let closeAvailable = !beforeCommit;
    let closeAttempts = 0;
    let evaluationAttempts = 0;
    let delayedEvaluation: { path: string; body: string } | undefined;
    let budgetReview:
      | { approval: string; ticket: string; job: string }
      | undefined;
    let approvedWhileQueued = false;
    let closure:
      | { job_id: string; started: { decision_id: string } | null }
      | undefined;
    let droppedDecision: string | undefined;
    let droppedResource: string | undefined;
    const budgetDefinitions = new Map<string, unknown>();
    const childPolicyContexts: unknown[] = [];
    const proxy = createServer((incoming, outgoing) => {
      void (async () => {
        const chunks: Buffer[] = [];
        for await (const chunk of incoming) chunks.push(Buffer.from(chunk));
        const body = Buffer.concat(chunks).toString();
        const operation = body
          ? JSON.parse(body).request?.operation
          : undefined;
        const closing = incoming.url === "/v1/runner-budget-admissions/close";
        if (closing && operation === "runner.child.run") {
          closeAttempts += 1;
          if (!closeAvailable) {
            outgoing.destroy();
            return;
          }
        }
        if (!closing && operation === "runner.child.run") {
          evaluationAttempts += 1;
          if (beforeCommit) {
            delayedEvaluation = { path: incoming.url ?? "/", body };
            droppedResource = JSON.parse(body).request.resource_id;
            outgoing.destroy();
            return;
          }
        }
        if (incoming.url === "/v1/evaluate") {
          const { request } = JSON.parse(body);
          if (request.operation === "runner.child.run")
            budgetDefinitions.set(
              request.resource_id,
              request.context.definition,
            );
          if (
            request.operation === "runner.subworkflow.admit" ||
            request.operation === "runner.continuation.admit"
          )
            childPolicyContexts.push(request.context);
        }
        const upstream = await fetch(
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
        const reply = await upstream.text();
        const decision = JSON.parse(reply);
        if (closing && operation === "runner.child.run" && upstream.ok) {
          closure = decision;
        }
        if (
          queuedReview &&
          operation === "runner.child.run" &&
          decision.effect === "REQUIRE_APPROVAL"
        ) {
          budgetReview = {
            approval: decision.approval_id,
            ticket: decision.job_queue.id,
            job: JSON.parse(body).request.resource_id,
          };
        }
        if (
          expiredReview &&
          budgetReview &&
          operation === "runner.child.run" &&
          decision.reason === "budget_queue_waiting" &&
          JSON.parse(body).approval_id === budgetReview.approval
        )
          approvedWhileQueued = true;
        if (
          dropStart &&
          decision.started === true &&
          operation === "runner.child.run"
        ) {
          droppedDecision = decision.decision_id;
          droppedResource = JSON.parse(body).request.resource_id;
          if (!protectedRestart) outgoing.destroy();
          return;
        }
        outgoing
          .writeHead(upstream.status, { "content-type": "application/json" })
          .end(reply);
      })().catch(() => outgoing.destroy());
    });
    const listening = once(proxy, "listening");
    proxy.listen(0, "127.0.0.1");
    await listening;
    functionExit.unshift(async () => {
      const closed = once(proxy, "close");
      proxy.close();
      proxy.closeAllConnections();
      await closed;
    });
    const scope = `workspace:budget-${scenario.replaceAll(" ", "-")}`;
    const home = join(root, "runner");
    const config = {
      ...effectSettings(sentinel),
      RUNNER_SENTINEL_SCOPE: scope,
      RUNNER_SENTINEL_URL: `http://127.0.0.1:${(proxy.address() as AddressInfo).port}`,
    };
    const runnerSettings = {
      ...config,
      RUNNER_SENTINEL_CHILD_BUDGETS: "1",
      ...(protectedRestart ? { RUNNER_SENTINEL_WORKFLOW_CONTROLS: "1" } : {}),
      ...(scenario === "restart"
        ? {
            RUNNER_SENTINEL_CHILD_USAGE_ESTIMATE: '{"tokens":25}',
            RUNNER_WORKFLOW_DEFINITIONS_HOME: root,
            RUNNER_WORKFLOW_DEFINITIONS_SCOPE: scope,
          }
        : {}),
    };
    let runner = await start(home, runnerSettings);
    expect(await runner.request({ op: "health" })).toMatchObject({
      capabilities: { workflow_child_budgets: [1] },
    });
    const journal = new OperationJournal(root);
    const definitions = openLocalWorkflowDefinitions({
      directory: root,
      scope,
      irCliPath: irCli,
    });
    close.push(
      () => journal.close(),
      () => definitions.close(),
    );
    const source = JSON.stringify(await fixture("verify"));
    const publish = async (definitionId: string) =>
      (await definitions.publish({ definitionId, source })).reference;
    const head = await publish("head");
    const child = await publish("budget-child");
    const continuation = await publish("allowed-continuation");
    const inputs = await fixture("inputs");
    const args = Object.keys(inputs).map((name) => ({
      input: name,
      value: { source: "parent_input", name },
    }));
    const workflow = await prepareSubworkflows(
      {
        schema: "aixand.workflow-composition/v2",
        root: head,
        definitions: [
          {
            reference: head,
            calls: [
              {
                id: "follow",
                child,
                results: [],
                arguments: args,
                forEach: {
                  collection: { source: "literal", value: ["one", "two"] },
                  itemType: { kind: "string" },
                  maxItems: 2,
                  parallelism: protectedRestart ? 2 : 1,
                },
              },
            ],
          },
          { reference: child, calls: [] },
        ],
      },
      definitions,
      localAuthoring(irCli),
    );
    const policy = new SentinelPolicy({
      url: protectedRestart ? config.RUNNER_SENTINEL_URL : sentinel.url,
      token: sentinel.client,
      project: "fixture-project",
      actor: "fixture-actor",
    });
    const control = new WorkflowControl({
      scope,
      journal,
      definitions,
      route: { id: "runner", request: (request) => runner.request(request) },
      ...(protectedRestart ? { policy } : {}),
      jobBudget: {
        policy,
        heartbeatSeconds: 30,
        ...(scenario === "restart" ? { usageEstimate: { tokens: 40 } } : {}),
      },
    });
    const parent = await control.submit({ key, workflow, inputs });
    const parentDecision = parent.reference.runDecisionId;
    if (!parentDecision) throw new Error("Expected a parent budget decision.");
    if (protectedRestart) {
      const admitted = async () =>
        (await control.events(key)).events
          .filter(({ kind }) => kind === "subworkflow_admitted")
          .map(({ data }) => (data as { job_id: string }).job_id);
      const children = await vi.waitFor(
        async () => {
          expect(droppedResource).toEqual(expect.any(String));
          const ids = await admitted();
          expect(ids).toHaveLength(2);
          return ids;
        },
        { timeout: 6_000 },
      );
      const [funded, pending] = children;
      expect(droppedResource).toBe(funded);
      expect(droppedDecision).toEqual(expect.any(String));
      expect([...budgetDefinitions.keys()]).toEqual([funded]);
      await stop(runner.child);
      dropStart = false;
      runner = await start(home, runnerSettings);
      expect(
        await runner.request({ op: "inspect", id: parent.job.id }),
      ).toMatchObject({
        state: "uncertain",
        error: { code: "budget_recovery_authorization_required" },
      });
      await vi.waitFor(
        async () => {
          expect(
            await runner.request({ op: "events", id: funded }),
          ).toMatchObject({
            events: expect.arrayContaining([
              expect.objectContaining({
                kind: "child_budget_started",
                data: { decision_id: droppedDecision },
              }),
            ]),
          });
        },
        { timeout: 6_000 },
      );
      const unrelated = await runner.request({
        op: "submit",
        submission: {
          key: "unrelated",
          workflow: await fixture("verify"),
          inputs,
        },
      });
      await vi.waitFor(
        async () => {
          expect(
            await runner.request({ op: "inspect", id: unrelated.job.id }),
          ).toMatchObject({
            state: "completed",
          });
        },
        { timeout: 6_000 },
      );
      for (const id of [funded, pending])
        expect(await runner.request({ op: "inspect", id })).toMatchObject({
          state: "queued",
          attempt_id: null,
        });
      expect([...budgetDefinitions.keys()]).toEqual([funded]);
      expect(await policy.inspectRun(String(droppedDecision))).toMatchObject({
        status: "running",
      });
      const pendingReview = await control
        .resume(key)
        .catch((error: unknown) => error);
      expect(pendingReview).toBeInstanceOf(SentinelPolicyError);
      expect(pendingReview).toMatchObject({
        code: "policy_approval_required",
        decision: { approval_id: expect.any(String) },
      });
      const approvalId = (pendingReview as SentinelPolicyError).decision
        ?.approval_id;
      expect(
        (
          await fetch(`${sentinel.url}/v1/approvals/${approvalId}/review`, {
            method: "POST",
            headers: {
              authorization: `Bearer ${sentinel.operator}`,
              "content-type": "application/json",
            },
            body: JSON.stringify({ resolution: "approved" }),
          })
        ).status,
      ).toBe(200);
      await control.resume(key);
      await vi.waitFor(
        async () => {
          expect(await control.result(key)).toMatchObject({
            state: "completed",
          });
          expect(await policy.inspectRun(parentDecision)).toMatchObject({
            status: "succeeded",
          });
          expect(
            await policy.inspectRun(String(droppedDecision)),
          ).toMatchObject({ status: "succeeded" });
        },
        { timeout: 8_000 },
      );
      expect(await admitted()).toEqual(children);
      expect([...budgetDefinitions.keys()]).toEqual(children);
      return;
    }
    if (scenario === "capacity") {
      await vi.waitFor(async () =>
        expect(await control.result(key)).toMatchObject({
          state: "blocked",
          error: { code: "subworkflow_blocked" },
        }),
      );
      const opened = (await control.events(key)).events.find(
        (entry) => entry.kind === "subworkflow_admitted",
      );
      const childId = (opened?.data as { job_id?: string } | undefined)?.job_id;
      expect(
        await runner.request({ op: "inspect", id: childId }),
      ).toMatchObject({
        state: "blocked",
        attempt_id: null,
        error: { reason: "budget_concurrency_exhausted" },
      });
      expect(await policy.inspectRun(parentDecision)).toMatchObject({
        status: "running",
      });
      expect(budgetDefinitions.has(String(childId))).toBe(true);
      expect(budgetDefinitions.get(String(childId))).toBeUndefined();
      return;
    }
    if (scenario === "cancel" || beforeCommit) {
      await vi.waitFor(() =>
        expect(droppedResource).toEqual(expect.any(String)),
      );
      await control.cancel(key);
      dropStart = false;
      await vi.waitFor(() => expect(closeAttempts).toBeGreaterThan(0));
      if (beforeCommit) {
        await stop(runner.child);
        closeAvailable = true;
        runner = await start(home, runnerSettings);
      }
      await vi.waitFor(async () => {
        expect(closure).toMatchObject({
          job_id: droppedResource,
          started: beforeCommit ? null : { decision_id: droppedDecision },
        });
        expect(
          await runner.request({ op: "inspect", id: droppedResource }),
        ).toMatchObject({ state: "cancelled", attempt_id: null });
        if (!beforeCommit) {
          expect(
            await policy.inspectRun(String(droppedDecision)),
          ).toMatchObject({
            status: "failed",
          });
        }
      });
      if (beforeCommit) {
        expect(evaluationAttempts).toBe(1);
        if (!delayedEvaluation)
          throw new Error("Expected a retained evaluation attempt.");
        const stale = await fetch(
          new URL(delayedEvaluation.path, sentinel.url),
          {
            method: "POST",
            headers: {
              authorization: `Bearer ${sentinel.client}`,
              "content-type": "application/json",
            },
            body: delayedEvaluation.body,
          },
        );
        expect(await stale.json()).toMatchObject({
          effect: "DENY",
          reason: "budget_admission_closed",
        });
      }
      return;
    }
    if (queuedReview) {
      const { approval, ticket, job } = await vi.waitFor(() => {
        if (!budgetReview)
          throw new Error("Waiting for the child budget review.");
        return budgetReview;
      });
      expect(await policy.inspectJobQueue(ticket)).toMatchObject({
        state: "pending",
      });
      const reviewUrl = `${sentinel.url}/v1/approvals/${approval}`;
      const headers = { authorization: `Bearer ${sentinel.operator}` };
      const approve = () =>
        fetch(`${reviewUrl}/review`, {
          method: "POST",
          headers: { ...headers, "content-type": "application/json" },
          body: JSON.stringify({ resolution: "approved" }),
        });
      if (expiredReview) {
        expect((await approve()).status).toBe(200);
        await vi.waitFor(() => expect(approvedWhileQueued).toBe(true), {
          timeout: 5_000,
        });
      } else await control.cancel(key);
      await vi.waitFor(
        async () => {
          expect(await policy.inspectJobQueue(ticket)).toMatchObject({
            state: expiredReview ? "expired" : "withdrawn",
          });
          expect(
            await (await fetch(reviewUrl, { headers })).json(),
          ).toMatchObject({
            status: "closed",
          });
          expect(
            await runner.request({ op: "inspect", id: job }),
          ).toMatchObject({
            state: expiredReview ? "blocked" : "cancelled",
            attempt_id: null,
          });
        },
        { timeout: 10_000 },
      );
      expect((await approve()).status).toBe(409);
      return;
    }
    const operator = { authorization: `Bearer ${sentinel.operator}` };
    if (scenario === "reconciled") {
      await vi.waitFor(() =>
        expect(droppedDecision).toEqual(expect.any(String)),
      );
      await stop(runner.child);
      const operator = spawn(
        sentinelPython,
        [
          "-c",
          "from sentinel import Sentinel; import sys; Sentinel(sys.argv[1]).reconcile_job(sys.argv[2], operator_id='fixture-reviewer', reason='Confirmed the child has no execution attempt')",
          join(root, "sentinel.sqlite3"),
          String(droppedDecision),
        ],
        { stdio: "inherit" },
      );
      expect(await once(operator, "exit")).toEqual([0, null]);
      dropStart = false;
      await start(home, runnerSettings);
      await vi.waitFor(async () => {
        expect(
          await runner.request({ op: "inspect", id: droppedResource }),
        ).toMatchObject({
          state: "blocked",
          attempt_id: null,
          error: { code: "budget_closed" },
        });
      });
      expect(await policy.inspectRun(String(droppedDecision))).toMatchObject({
        status: "reconciled",
      });
      return;
    }
    const approvals = await vi.waitFor(async () => {
      const pending = await (
        await fetch(`${sentinel.url}/v1/approvals`, { headers: operator })
      ).json();
      expect(pending).toMatchObject([
        {
          request: {
            operation: "runner.child.run",
            parameters: {
              child: { parent_job_id: parent.job.id, item_index: 0 },
            },
          },
        },
      ]);
      return pending;
    });
    const firstChild = approvals[0].request.resource_id;
    expect(
      await runner.request({ op: "inspect", id: firstChild }),
    ).toMatchObject({ state: "queued", attempt_id: null });
    expect(
      (
        await fetch(
          `${sentinel.url}/v1/approvals/${approvals[0].approval_id}/review`,
          {
            method: "POST",
            headers: { ...operator, "content-type": "application/json" },
            body: JSON.stringify({ resolution: "approved" }),
          },
        )
      ).status,
    ).toBe(200);
    await vi.waitFor(
      () => expect(droppedDecision).toEqual(expect.any(String)),
      {
        timeout: 6_000,
      },
    );
    expect(
      await runner.request({ op: "inspect", id: firstChild }),
    ).toMatchObject({ state: "queued", attempt_id: null });
    expect(await policy.inspectRun(String(droppedDecision))).toMatchObject({
      status: "running",
      last_sequence: 1,
    });
    await expect(
      control.submit({
        key: "competing-root",
        workflow: await fixture("verify"),
        inputs,
      }),
    ).rejects.toMatchObject({
      code: "policy_denied",
      decision: { reason: "budget_concurrency_exhausted" },
    });
    await definitions.retire({
      reference: child,
      reason: "Retirement applies to new snapshots.",
    });
    await stop(runner.child);
    const weaker = spawn(binary, ["--home", home, "serve"], {
      stdio: "ignore",
      env: { ...process.env, ...config },
    });
    functionExit.push(() => stop(weaker));
    expect(await once(weaker, "exit")).toEqual([1, null]);
    dropStart = false;
    const restarted = await start(home, {
      ...runnerSettings,
      RUNNER_SENTINEL_CHILD_USAGE_ESTIMATE: '{"tokens":15}',
    });
    await vi.waitFor(
      async () =>
        expect(await control.result(key)).toMatchObject({ state: "completed" }),
      { timeout: 6_000 },
    );
    expect(await policy.inspectRun(parentDecision)).toMatchObject({
      status: "succeeded",
    });
    const receipt = await restarted.request({ op: "events", id: firstChild });
    expect(receipt).toMatchObject({
      events: expect.arrayContaining([
        expect.objectContaining({
          kind: "child_budget_started",
          data: { decision_id: droppedDecision },
        }),
      ]),
    });
    const mappedChildren = (await control.events(key)).events
      .filter((entry) => entry.kind === "subworkflow_admitted")
      .map((entry) => (entry.data as { job_id: string }).job_id);
    expect(mappedChildren).toHaveLength(2);
    for (const childId of mappedChildren)
      expect(budgetDefinitions.get(childId)).toEqual(child);
    const preparedContinuation = await prepareSubworkflows(
      {
        schema: "aixand.workflow-composition/v1",
        root: continuation,
        definitions: [{ reference: continuation, calls: [] }],
      },
      definitions,
      localAuthoring(irCli),
    );
    const prepared = await control.continue(key, {
      key: "next",
      target: { key: "continuation", workflow: preparedContinuation, inputs },
    });
    const taggedContinuation = await publish("tagged-continuation");
    const tagged = await control.continue(key, {
      key: "tagged-next",
      target: { key: "tagged", reference: taggedContinuation, inputs },
    });
    await vi.waitFor(async () => {
      const records = (await control.continuations(key)).continuations;
      expect(records).toHaveLength(2);
      for (const [registration, reference] of [
        [prepared, continuation],
        [tagged, taggedContinuation],
      ] as const) {
        const record = records.find(
          ({ id }) => id === registration.continuation.id,
        );
        expect(record).toMatchObject({
          state: "submitted",
          child_id: expect.any(String),
        });
        const id = record?.child_id;
        expect(await restarted.request({ op: "result", id })).toMatchObject({
          state: "completed",
        });
        expect(budgetDefinitions.get(String(id))).toEqual(reference);
      }
    });
    expect(childPolicyContexts.length).toBeGreaterThan(0);
    for (const context of childPolicyContexts)
      expect(context).not.toHaveProperty("definition");
    const audit = async () =>
      (await (
        await fetch(`${sentinel.url}/v1/audit?limit=100`, { headers: operator })
      ).json()) as {
        kind: string;
        payload: {
          request?: { operation: string; usage_estimate?: { tokens: number } };
          decision?: { started?: boolean; decision_id: string };
        };
      }[];
    await vi.waitFor(
      async () => {
        const decisions = (await audit()).filter(
          (row) =>
            row.kind === "decision" &&
            row.payload.request?.operation === "runner.child.run" &&
            row.payload.decision?.started,
        );
        expect(decisions).toHaveLength(4);
        expect(
          decisions
            .map(({ payload }) => payload.request?.usage_estimate?.tokens)
            .sort(),
        ).toEqual([15, 15, 15, 25]);
        expect(
          decisions.filter(
            (row) => row.payload.decision?.decision_id === droppedDecision,
          ),
        ).toHaveLength(1);
        for (const { payload } of decisions) {
          expect(
            await policy.inspectRun(String(payload.decision?.decision_id)),
          ).toMatchObject({ status: "succeeded" });
        }
      },
      { timeout: 6_000 },
    );
  },
  55_000,
);

test.skipIf(!binary || !irCli || !sentinelPython)(
  "governs Runner-owned mapped jobs and continuations across composition holds and interrupted approval",
  async () => {
    if (!binary || !irCli)
      throw new Error("Configure the Runner and IR executables.");
    const root = await scratch();
    const sentinel = await startSentinel(root);
    functionExit.push(sentinel.close);
    let unavailable = true;
    let attemptsDuringOutage = 0;
    let droppedRedemption = false;
    const continuationApprovals = new Map<string, string>();
    const mappedChecks: {
      key: string;
      decision: string;
      generation?: number;
    }[] = [];
    const releaseMappedCheck = Promise.withResolvers<void>();
    const gateResponses: { status: number; result: string }[] = [];
    const proxy = createServer((incoming, outgoing) => {
      void (async () => {
        const chunks: Buffer[] = [];
        for await (const chunk of incoming) chunks.push(Buffer.from(chunk));
        const body = Buffer.concat(chunks).toString();
        if (unavailable) {
          attemptsDuringOutage++;
          outgoing.writeHead(503).end();
          return;
        }
        const upstream = await fetch(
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
        const reply = await upstream.text();
        const outcome = JSON.parse(reply);
        const request = body ? JSON.parse(body).request : undefined;
        if (
          request?.operation === "runner.continuation.admit" &&
          outcome.effect === "REQUIRE_APPROVAL"
        ) {
          continuationApprovals.set(
            request.context.continuation_id,
            outcome.approval_id,
          );
        }
        gateResponses.push({
          status: upstream.status,
          result: outcome.effect ?? outcome.error ?? outcome.status,
        });
        if (
          !droppedRedemption &&
          request?.operation === "runner.subworkflow.admit" &&
          JSON.parse(body).approval_id &&
          outcome.effect === "ALLOW"
        ) {
          droppedRedemption = true;
          outgoing.destroy();
          return;
        }
        if (
          request?.operation === "runner.subworkflow.admit" &&
          request.context?.definition_id === "mapped-child" &&
          request.context.item_index === 0 &&
          outcome.effect === "ALLOW"
        ) {
          mappedChecks.push({
            key: request.parameters.operation_key,
            decision: outcome.decision_id,
            generation: request.context.dispatch_generation,
          });
          if (mappedChecks.length === 1) await releaseMappedCheck.promise;
        }
        outgoing
          .writeHead(upstream.status, { "content-type": "application/json" })
          .end(reply);
      })().catch(() => outgoing.destroy());
    });
    const listening = once(proxy, "listening");
    proxy.listen(0, "127.0.0.1");
    await listening;
    functionExit.push(async () => {
      const closed = once(proxy, "close");
      proxy.close();
      proxy.closeAllConnections();
      await closed;
    });
    const admission = {
      RUNNER_SENTINEL_URL: `http://127.0.0.1:${(proxy.address() as AddressInfo).port}`,
      RUNNER_SENTINEL_TOKEN: sentinel.client,
      RUNNER_SENTINEL_PROJECT: "fixture-project",
      RUNNER_SENTINEL_ACTOR: "fixture-actor",
      RUNNER_SENTINEL_SCOPE: "suite",
      RUNNER_SENTINEL_ROUTE: "native-admission-test",
      RUNNER_SENTINEL_WORKFLOW_CONTROLS: "1",
    };
    const home = join(root, "runner");
    let runner = await start(home, admission);
    expect(await runner.request({ op: "health" })).toMatchObject({
      capabilities: { workflow_child_policy: [1] },
    });
    const definitions = openLocalWorkflowDefinitions({
      directory: join(root, "definitions"),
      scope: "suite",
      irCliPath: irCli,
    });
    const authoring = localAuthoring(irCli);
    close.push(() => definitions.close());
    const source = {
      name: "scoped_workflow",
      ir_version: "0.1",
      inputs: { text: { type: { kind: "string" } } },
      body: { kind: "sequence", steps: [] },
      outputs: {
        echo: {
          type: { kind: "string" },
          value: { kind: "ref", source: "input", name: "text" },
        },
      },
    };
    const publish = async (definitionId: string) =>
      (
        await definitions.publish({
          definitionId,
          source: JSON.stringify(source),
        })
      ).reference;
    const parent = await publish("parent");
    async function prepare(definitionId: string, mapped = false) {
      const child = await publish(definitionId);
      return prepareSubworkflows(
        {
          schema: mapped
            ? "aixand.workflow-composition/v2"
            : "aixand.workflow-composition/v1",
          root: parent,
          definitions: [
            { reference: child, calls: [] },
            {
              reference: parent,
              calls: [
                {
                  id: "follow",
                  child,
                  results: [],
                  arguments: [
                    {
                      input: "text",
                      value: mapped
                        ? { source: "iteration_item" }
                        : { source: "parent_output", name: "echo" },
                    },
                  ],
                  ...(mapped && {
                    forEach: {
                      collection: {
                        source: "literal" as const,
                        value: ["one", "two", "three"],
                      },
                      itemType: { kind: "string" as const },
                      maxItems: 3,
                      parallelism: 1,
                    },
                  }),
                },
              ],
            },
          ],
        },
        definitions,
        authoring,
      );
    }
    const journal = new OperationJournal(root);
    close.push(() => journal.close());
    const control = () =>
      new WorkflowControl({
        scope: "suite",
        journal,
        route: { id: "runner", request: runner.request },
        definitions,
      });
    const approvedInput = {
      key: "approval-parent",
      workflow: await prepare("review-child"),
      inputs: { text: "private-mapped-input" },
    };
    await expect(
      runner.request({
        op: "submit",
        submission: {
          ...approvedInput,
          key: "other-scope",
          workflow: {
            ...approvedInput.workflow,
            root: { ...approvedInput.workflow.root, scope: "ungranted" },
          },
        },
      }),
    ).rejects.toMatchObject({ code: "policy_scope" });
    const approvedParent = await control().submit(approvedInput);
    const hold = (id: string) => runner.request({ op: "hold", id });
    const holdAfterReview = async (id: string) => {
      await reviewNativeControl(sentinel, () => hold(id));
      expect(
        await vi.waitFor(() => hold(id), { timeout: 6_000 }),
      ).toMatchObject({
        held: true,
      });
    };
    const approve = async (url: string) => {
      const reply = await fetch(`${url}/review`, {
        method: "POST",
        headers: { ...operator, "content-type": "application/json" },
        body: JSON.stringify({ resolution: "approved" }),
      });
      expect(reply.status).toBe(200);
    };
    await vi.waitFor(() => expect(attemptsDuringOutage).toBeGreaterThan(0));
    expect(await runner.request({ op: "list" })).toMatchObject({
      jobs: [expect.objectContaining({ state: "running" })],
    });
    unavailable = false;
    const requested = await vi.waitFor(
      async () => {
        const event = (await control().events(approvedInput.key)).events.find(
          (row) => row.kind === "policy_approval_required",
        );
        expect(event?.data, JSON.stringify(gateResponses)).toMatchObject({
          operation: "runner.subworkflow.admit",
          approval_id: expect.any(String),
        });
        return event?.data as { approval_id: string; submission_key: string };
      },
      { timeout: 5_000 },
    );
    expect(
      await runner.request({ op: "lookup", key: requested.submission_key }),
    ).toBeNull();
    const operator = { authorization: `Bearer ${sentinel.operator}` };
    const approvalUrl = `${sentinel.url}/v1/approvals/${requested.approval_id}`;
    const approval = await (
      await fetch(approvalUrl, { headers: operator })
    ).json();
    expect(approval).toMatchObject({
      request: {
        operation: "runner.subworkflow.admit",
        parameters: { operation_key: requested.submission_key },
        context: {
          producer_output: {
            kind: "composition",
            job_id: approvedParent.job.id,
            attempt_id: expect.stringMatching(/^ATT-/),
            binding_digest: expect.stringMatching(/^sha256:/),
          },
        },
      },
    });
    expect(JSON.stringify(approval)).not.toContain("private-mapped-input");
    await holdAfterReview(approvedParent.job.id);
    await vi.waitFor(
      async () =>
        expect(
          await (await fetch(approvalUrl, { headers: operator })).json(),
        ).toMatchObject({ status: "superseded" }),
      { timeout: 6_000 },
    );
    expect(
      (
        await fetch(`${approvalUrl}/review`, {
          method: "POST",
          headers: { ...operator, "content-type": "application/json" },
          body: JSON.stringify({ resolution: "approved" }),
        })
      ).status,
    ).toBe(409);
    await stop(runner.child);
    runner = await start(home, admission);
    expect(
      await runner.request({ op: "plan", id: approvedParent.job.id }),
    ).toMatchObject({ held: true });
    expect(
      await runner.request({ op: "lookup", key: requested.submission_key }),
    ).toBeNull();
    expect(await control().release(approvedInput.key)).toMatchObject({
      held: false,
    });
    const releasedApproval = await vi.waitFor(
      async () => {
        const event = (await control().events(approvedInput.key)).events.find(
          (row) =>
            row.kind === "policy_approval_required" &&
            (row.data as { operation: string; approval_id: string })
              .operation === "runner.subworkflow.admit" &&
            (row.data as { approval_id: string }).approval_id !==
              requested.approval_id,
        );
        expect(event?.data).toMatchObject({
          submission_key: requested.submission_key,
          dispatch_generation: expect.any(Number),
          approval_id: expect.any(String),
        });
        return event?.data as { approval_id: string };
      },
      { timeout: 6_000 },
    );
    const releasedApprovalUrl = `${sentinel.url}/v1/approvals/${releasedApproval.approval_id}`;
    await approve(releasedApprovalUrl);
    await vi.waitFor(() => expect(droppedRedemption).toBe(true), {
      timeout: 5_000,
    });
    await stop(runner.child);
    const withoutPolicy = spawn(binary, ["--home", home, "serve"], {
      stdio: "ignore",
    });
    functionExit.push(() => stop(withoutPolicy));
    expect(await once(withoutPolicy, "exit")).toEqual([1, null]);
    runner = await start(home, admission);
    await vi.waitFor(
      async () => {
        expect(await control().result(approvedInput.key)).toMatchObject({
          state: "completed",
        });
      },
      { timeout: 5_000 },
    );
    const redeemed = await (
      await fetch(releasedApprovalUrl, { headers: operator })
    ).json();
    expect(redeemed).toMatchObject({
      status: "redeemed",
      redeemed_decision_id: expect.any(String),
    });
    expect((await control().events(approvedInput.key)).events).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          kind: "subworkflow_admitted",
          data: expect.objectContaining({
            policy_decision_id: redeemed.redeemed_decision_id,
          }),
        }),
      ]),
    );

    const published = (await control().events(approvedInput.key)).events.find(
      (event) => event.kind === "subworkflow_published",
    );
    expect(published?.data).toMatchObject({
      parent_attempt_id: approval.request.context.producer_output.attempt_id,
      published_output_chain: expect.stringMatching(/^sha256:/),
      producers: [
        {
          job_id: expect.stringMatching(/^JOB-/),
          attempt_id: expect.stringMatching(/^ATT-/),
          result_digest: expect.stringMatching(/^sha256:/),
        },
      ],
    });
    const mapped = {
      key: "mapped-parent",
      workflow: await prepare("mapped-child", true),
      inputs: { text: "map" },
    };
    const mappedParent = await control().submit(mapped);
    try {
      await vi.waitFor(() => expect(mappedChecks).toHaveLength(1), {
        timeout: 6_000,
      });
      await holdAfterReview(mappedParent.job.id);
      expect(
        await runner.request({ op: "lookup", key: mappedChecks[0].key }),
      ).toBeNull();
      expect(await control().release(mapped.key)).toMatchObject({
        held: false,
      });
    } finally {
      releaseMappedCheck.resolve();
    }
    await vi.waitFor(
      async () => {
        expect(await control().result(mapped.key)).toMatchObject({
          state: "blocked",
          error: {
            code: "policy_denied",
            details: { reason: "deny_rule_matched" },
          },
        });
      },
      { timeout: 5_000 },
    );
    const itemEvents = (await control().events(mapped.key)).events.filter(
      (row) => row.kind === "subworkflow_admitted",
    );
    expect(itemEvents).toMatchObject([
      { data: { index: 0, policy_decision_id: mappedChecks[1]?.decision } },
    ]);
    expect(mappedChecks).toHaveLength(2);
    expect(mappedChecks[1]).toMatchObject({
      key: mappedChecks[0].key,
      generation: expect.any(Number),
      decision: expect.not.stringMatching(mappedChecks[0].decision),
    });
    await control().continue(approvedInput.key, {
      key: "fresh-continuation",
      target: { key: "child", workflow: source, inputs: { text: "blocked" } },
    });
    await vi.waitFor(
      async () => {
        expect(await control().continuations(approvedInput.key)).toMatchObject({
          continuations: [
            {
              state: "blocked",
              child_id: null,
              error: { code: "policy_denied" },
            },
          ],
        });
      },
      { timeout: 5_000 },
    );
    const nextRevision = await publish("allowed-continuation");
    const nextWorkflow = await prepareSubworkflows(
      {
        schema: "aixand.workflow-composition/v1",
        root: nextRevision,
        definitions: [{ reference: nextRevision, calls: [] }],
      },
      definitions,
      authoring,
    );
    const next = await control().continue(approvedInput.key, {
      key: "allowed-continuation",
      target: {
        key: "allowed-child",
        workflow: nextWorkflow,
        inputs: { text: "allowed" },
      },
    });
    await vi.waitFor(
      async () => {
        expect((await control().events(approvedInput.key)).events).toEqual(
          expect.arrayContaining([
            expect.objectContaining({
              kind: "continuation_submitted",
              data: expect.objectContaining({
                id: next.continuation.id,
                child_id: expect.any(String),
                policy_decision_id: expect.any(String),
              }),
            }),
          ]),
        );
      },
      { timeout: 5_000 },
    );
    expect(await runner.request({ op: "list" })).toMatchObject({
      jobs: Array.from({ length: 5 }, () => expect.any(Object)),
    });
    const reviewedDefinition = await publish("review-continuation");
    const reviewedWorkflow = await prepareSubworkflows(
      {
        schema: "aixand.workflow-composition/v1",
        root: reviewedDefinition,
        definitions: [{ reference: reviewedDefinition, calls: [] }],
      },
      definitions,
      authoring,
    );
    const registerReviewed = (name: string) =>
      control().continue(approvedInput.key, {
        key: name,
        target: {
          key: `${name}-child`,
          workflow: reviewedWorkflow,
          inputs: { text: name },
        },
      });
    const cancelled = await registerReviewed("cancelled-continuation");
    const sibling = await registerReviewed("sibling-continuation");
    const continuationReview = async (registration: typeof sibling) => {
      const approvalId = await vi.waitFor(
        () => {
          const approval = continuationApprovals.get(
            registration.continuation.id,
          );
          expect(approval).toEqual(expect.any(String));
          return approval;
        },
        { timeout: 5_000 },
      );
      return `${sentinel.url}/v1/approvals/${approvalId}`;
    };
    const cancelledReview = await continuationReview(cancelled);
    const siblingReview = await continuationReview(sibling);
    await expect(
      runner.request({
        op: "cancel_continuation",
        id: cancelled.continuation.id,
      }),
    ).resolves.toMatchObject({ state: "cancelled", child_id: null });
    await vi.waitFor(
      async () => {
        expect(
          await (await fetch(cancelledReview, { headers: operator })).json(),
        ).toMatchObject({ status: "closed" });
        expect(
          await (await fetch(siblingReview, { headers: operator })).json(),
        ).toMatchObject({ status: "pending" });
      },
      { timeout: 6_000 },
    );
    await approve(siblingReview);
    await vi.waitFor(
      async () => {
        expect(await control().continuations(approvedInput.key)).toMatchObject({
          continuations: expect.arrayContaining([
            expect.objectContaining({
              id: cancelled.continuation.id,
              state: "cancelled",
              child_id: null,
            }),
            expect.objectContaining({
              id: sibling.continuation.id,
              state: "submitted",
              child_id: expect.any(String),
            }),
          ]),
        });
      },
      { timeout: 6_000 },
    );
    const stopped = await control().submit({
      ...approvedInput,
      key: "cancel-held-parent",
    });
    await vi.waitFor(async () => {
      expect((await control().events("cancel-held-parent")).events).toEqual(
        expect.arrayContaining([
          expect.objectContaining({ kind: "composition_waiting" }),
        ]),
      );
    });
    await holdAfterReview(stopped.job.id);
    const cancelHeld = () =>
      runner.request({ op: "cancel", id: stopped.job.id });
    await reviewNativeControl(sentinel, cancelHeld);
    await vi.waitFor(cancelHeld, { timeout: 6_000 });
    await vi.waitFor(async () => {
      expect(await control().result("cancel-held-parent")).toMatchObject({
        state: "cancelled",
      });
    });
    expect((await control().events("cancel-held-parent")).events).not.toEqual(
      expect.arrayContaining([
        expect.objectContaining({ kind: "subworkflow_admitted" }),
      ]),
    );
  },
  60_000,
);

test.skipIf(!binary || !irCli || !sentinelPython)(
  "keeps a scheduled Runner workflow pending while token coverage is incomplete",
  async () => {
    const root = await scratch();
    const scope = "workspace:metered-workflow";
    const sentinel = await startSentinel(root, 100, { jobLimit: 2 });
    functionExit.push(sentinel.close);
    const policy = new SentinelPolicy({
      url: sentinel.url,
      token: sentinel.client,
      project: "fixture-project",
      actor: "fixture-actor",
    });
    const runner = await start(join(root, "runner"));
    const definitions = openLocalWorkflowDefinitions({
      directory: join(root, "definitions"),
      scope,
      irCliPath: irCli,
    });
    close.push(() => definitions.close());
    const workflow = await fixture("verify");
    const inputs = await fixture("inputs");
    const { reference } = await definitions.publish({
      definitionId: "approved",
      source: JSON.stringify(workflow),
    });
    const directory = join(root, "state");
    const route = "metered-runner";
    const local = openLocalWorkflowControl({
      directory,
      scope,
      route: { id: route, socket: runner.socket },
      definitions,
      jobBudget: { policy, heartbeatSeconds: 3 },
    });
    close.unshift(local.close);
    const accepted = await local.control.submit({
      key: "first",
      workflow,
      inputs,
    });
    const decision = accepted.reference.runDecisionId;
    if (!decision) throw new Error("Expected a workflow budget decision.");
    await vi.waitFor(async () => {
      expect(await policy.inspectRun(decision)).toMatchObject({
        status: "succeeded",
      });
    });

    const report = (
      sequence: number,
      inputTokens: number,
      outputTokens: number,
    ) =>
      fetch(`${sentinel.url}/v1/token-usage/checkpoints`, {
        method: "POST",
        headers: {
          authorization: `Bearer ${sentinel.meter}`,
          "content-type": "application/json",
        },
        body: JSON.stringify({
          schema_version: 1,
          source_id: "trusted-test-turn",
          decision_id: decision,
          sequence,
          input_tokens: inputTokens,
          output_tokens: outputTokens,
        }),
      });
    expect((await report(2, 34, 12)).status).toBe(409);
    await expect(
      local.control.submit({ key: "gap", workflow, inputs }),
    ).rejects.toMatchObject({
      decision: {
        reason: "budget_token_coverage_incomplete",
        usage_budgets: [{ metric: "tokens", incomplete_sources: 1 }],
      },
    });

    const scheduler = new AutomationService({
      directory,
      scope,
      policy,
      pollMs: 20,
      targets: {
        workflow: scheduledWorkflow({ control: local.control, scope, route }),
      },
    });
    close.unshift(() => scheduler.close());
    const schedule = await scheduler.createAuthorized({
      key: "wait-for-metering",
      timing: { at: 0 },
      target: {
        kind: "workflow",
        reference: reference.definitionId,
        input: { definition: reference, inputs },
      },
    });
    await scheduler.tick();
    const occurrence = scheduler.inspect(schedule.id)?.occurrences[0];
    if (!occurrence)
      throw new Error("Expected a retained workflow occurrence.");
    expect(scheduler.inspectOccurrence(occurrence.id)).toMatchObject({
      state: "pending",
      detail: "budget_token_coverage_incomplete",
      policyDecisionId: expect.any(String),
    });
    expect(await runner.request({ op: "list" })).toMatchObject({
      jobs: [{ id: accepted.job.id }],
    });
    expect((await report(1, 20, 5)).status).toBe(200);
    const recovered = await report(2, 34, 12);
    expect(recovered.status).toBe(200);
    expect(await recovered.json()).toMatchObject({
      input_delta: 14,
      output_delta: 7,
    });
    await vi.waitFor(async () => {
      await scheduler.tick();
      expect(scheduler.inspectOccurrence(occurrence.id)).toMatchObject({
        state: "admitted",
        ownerState: "settled",
      });
    });
    expect(await runner.request({ op: "list" })).toMatchObject({
      jobs: [expect.any(Object), expect.any(Object)],
    });
  },
  15_000,
);

test.skipIf(!binary || !irCli || !sentinelPython)(
  "shares a concurrency pool across projects, Runner children, and scheduled workflows",
  async () => {
    const root = await scratch();
    const scope = "workspace:shared-workflows";
    const sentinel = await startSentinel(root, undefined, {
      jobLimit: 3,
      sharedPool: { limit: 2, peerGuarantee: 1 },
    });
    functionExit.push(sentinel.close);
    if (!sentinel.peer)
      throw new Error("Expected the peer project credential.");

    const socket = join(root, "effects.sock");
    const active = new Set<string>();
    const finish = new Set<string>();
    await effectOwner(socket, ({ op, args }) => {
      const jobId = args.job_id;
      if (op === "start") active.add(jobId);
      const data =
        op === "start" || op === "inspect"
          ? finish.has(jobId)
            ? {
                state: "completed",
                result: { report: "Pool exercise complete" },
              }
            : { state: "running" }
          : {
              valid: true,
              acknowledged: true,
              ...workflowStopReceipt(op, args),
            };
      return { ok: true, data };
    });
    const settings = {
      ...effectSettings(sentinel),
      RUNNER_SENTINEL_SCOPE: scope,
    };
    const native = await start(
      join(root, "native"),
      { ...settings, RUNNER_SENTINEL_ROOT_BUDGETS: "1" },
      ["--suite-socket", socket],
    );
    const nativePeer = await start(
      join(root, "native-peer"),
      {
        ...settings,
        RUNNER_SENTINEL_TOKEN: sentinel.peer,
        RUNNER_SENTINEL_PROJECT: "fixture-peer-project",
        RUNNER_SENTINEL_CHILD_BUDGETS: "1",
      },
      ["--suite-socket", socket],
    );
    const workflow = {
      format: "aixand.chat-workflow",
      version: 1,
      name: "Shared pool fixture",
      profile: "work",
      project_id: "00000000-0000-4000-8000-000000000020",
      origin_chat_id: "00000000-0000-4000-8000-000000000010",
      steps: [{ id: "review", title: "Review", instruction: "Review." }],
      delivery_step: "review",
    };
    const submission = {
      workflow,
      inputs: {},
      metadata: {},
      key: "first-root",
    };
    const { job: first } = (await native.request({
      op: "submit",
      submission,
    })) as { job: { id: string } };
    await vi.waitFor(() => expect(active).toContain(first.id), {
      timeout: 6_000,
    });
    const { job: denied } = (await native.request({
      op: "submit",
      submission: { ...submission, key: "over-peer-guarantee" },
    })) as { job: { id: string } };
    await vi.waitFor(
      async () =>
        expect(
          await native.request({ op: "result", id: denied.id }),
        ).toMatchObject({
          state: "blocked",
          attempt_id: null,
          error: { reason: "budget_concurrency_exhausted" },
        }),
      { timeout: 6_000 },
    );
    expect(active).not.toContain(denied.id);

    const child = await startIncidentChild(nativePeer, {
      workflow,
      key: "peer-uses-guarantee",
    });
    await vi.waitFor(() => expect(active).toContain(child.id), {
      timeout: 6_000,
    });
    const verifier = await fixture("verify");
    const inputs = await fixture("inputs");
    const definitions = openLocalWorkflowDefinitions({
      directory: join(root, "definitions"),
      scope,
      irCliPath: irCli,
    });
    close.push(() => definitions.close());
    const { reference } = await definitions.publish({
      definitionId: "approved",
      source: JSON.stringify(verifier),
    });
    const policy = new SentinelPolicy({
      url: sentinel.url,
      token: sentinel.peer,
      project: "fixture-peer-project",
      actor: "fixture-actor",
    });
    const worker = await start(join(root, "scheduled"));
    const directory = join(root, "operations");
    const route = "scheduled-peer";
    const local = openLocalWorkflowControl({
      directory,
      scope,
      route: { id: route, socket: worker.socket },
      definitions,
      jobBudget: { policy, heartbeatSeconds: 3 },
    });
    close.unshift(local.close);
    const scheduler = new AutomationService({
      directory,
      scope,
      policy,
      pollMs: 20,
      targets: {
        workflow: scheduledWorkflow({ control: local.control, scope, route }),
      },
    });
    close.unshift(() => scheduler.close());
    const schedule = await scheduler.createAuthorized({
      key: "wait-for-pool-capacity",
      timing: { at: 0 },
      target: {
        kind: "workflow",
        reference: reference.definitionId,
        input: { definition: reference, inputs },
      },
    });
    await scheduler.tick();
    const occurrence = scheduler.inspect(schedule.id)?.occurrences[0];
    if (!occurrence)
      throw new Error("Expected the retained scheduled occurrence.");
    expect(scheduler.inspectOccurrence(occurrence.id)).toMatchObject({
      state: "pending",
      detail: "budget_concurrency_exhausted",
      policyDecisionId: expect.any(String),
    });
    expect(await worker.request({ op: "list" })).toMatchObject({ jobs: [] });
    expect(await native.request({ op: "submit", submission })).toMatchObject({
      job: { id: first.id },
      replayed: true,
    });
    finish.add(first.id);
    await vi.waitFor(
      async () =>
        expect(
          await native.request({ op: "inspect", id: first.id }),
        ).toMatchObject({
          state: "completed",
          root_budget: { state: "closed" },
        }),
      { timeout: 6_000 },
    );
    await vi.waitFor(
      async () => {
        await scheduler.tick();
        expect(scheduler.inspect(schedule.id)?.occurrences).toMatchObject([
          { id: occurrence.id, state: "admitted", ownerState: "settled" },
        ]);
      },
      { timeout: 6_000 },
    );
    expect(await worker.request({ op: "list" })).toMatchObject({
      jobs: [{ state: "completed" }],
    });
    finish.add(child.id);
    await vi.waitFor(
      async () =>
        expect(
          await nativePeer.request({ op: "result", id: child.id }),
        ).toMatchObject({ state: "completed" }),
      { timeout: 6_000 },
    );
  },
  process.platform === "win32" ? 90_000 : 30_000,
);

test
  .skipIf(!binary || !irCli || !sentinelPython)
  .each(["conductor", "runner"] as const)(
  "waits for a fresh estimate before %s-owned scheduled and manual workflows start",
  async (budgetOwner) => {
    const root = await scratch();
    const scope = "workspace:estimate-evidence";
    const route = "estimate-runner";
    const estimate = { tokens: 7, source: "plan" };
    const sentinel = await startSentinel(root, undefined, {
      jobLimit: 2,
      estimateAgeSeconds: 45,
      ...(budgetOwner === "runner"
        ? { jobQueue: { limit: 2, timeout: 30 } }
        : {}),
    });
    functionExit.push(sentinel.close);
    const runner = await start(join(root, "runner"), {
      ...effectSettings(sentinel),
      RUNNER_SENTINEL_SCOPE: scope,
      RUNNER_SENTINEL_ROUTE: route,
      ...(budgetOwner === "runner"
        ? {
            RUNNER_SENTINEL_ROOT_BUDGETS: "1",
            RUNNER_SENTINEL_ROOT_USAGE_ESTIMATE: JSON.stringify(estimate),
          }
        : {}),
    });
    const policy = new SentinelPolicy({
      url: sentinel.url,
      token: sentinel.client,
      project: "fixture-project",
      actor: "fixture-actor",
    });
    const directory = join(root, "operations");
    const definitions = openLocalWorkflowDefinitions({
      directory: join(root, "definitions"),
      scope,
      irCliPath: irCli,
    });
    close.push(() => definitions.close());
    const { reference: definition } = await definitions.publish({
      definitionId: "approved",
      source: JSON.stringify(await fixture("verify")),
    });
    const host = openLocalWorkflowControl({
      directory,
      scope,
      route: { id: route, socket: runner.socket },
      definitions,
      jobBudget: { policy, heartbeatSeconds: 3, usageEstimate: estimate },
    });
    close.unshift(() => host.close());
    const scheduler = new AutomationService({
      directory,
      scope,
      policy,
      pollMs: 20,
      targets: {
        workflow: scheduledWorkflow({ control: host.control, scope, route }),
      },
    });
    close.unshift(() => scheduler.close());

    async function attest(id: string, ageMs: number, operation = "job.run") {
      const response = await fetch(
        `${sentinel.url}/v1/usage-estimates/attestations`,
        {
          method: "POST",
          headers: {
            authorization: `Bearer ${sentinel.meter}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({
            schema_version: 1,
            attestation_id: id,
            source_ref: id,
            source: estimate.source,
            observed_at: new Date(Date.now() - ageMs).toISOString(),
            consumer_actor_id: "fixture-actor",
            operation,
            scope,
            owner_route: route,
            estimate: { tokens: estimate.tokens },
          }),
        },
      );
      expect(response.status, await response.text()).toBe(200);
    }

    await attest("stale-plan", 60_000);
    const inputs = await fixture("inputs");
    const manual = { key: "manual-forecast", reference: definition, inputs };
    let retainedManualId: string | undefined;
    if (budgetOwner === "conductor") {
      await expect(host.control.submit(manual)).rejects.toMatchObject({
        decision: { reason: "budget_estimate_stale" },
      });
    } else {
      const pending = await host.control.submit(manual);
      retainedManualId = pending.job.id;
      await vi.waitFor(async () => {
        expect(
          await runner.request({ op: "inspect", id: pending.job.id }),
        ).toMatchObject({
          state: "queued",
          attempt_id: null,
          root_budget: { queue_id: expect.any(String) },
        });
      });
    }
    const schedule = await scheduler.createAuthorized({
      key: "scheduled-forecast",
      timing: { at: 0 },
      target: {
        kind: "workflow",
        reference: definition.definitionId,
        input: { definition, inputs },
      },
    });
    await scheduler.tick();
    const occurrence = scheduler.inspect(schedule.id)?.occurrences[0];
    if (!occurrence) throw new Error("Expected one retained occurrence.");
    const occurrenceKey = `automation:${occurrence.id}`;
    const pending = await host.control.lookup(occurrenceKey);
    if (budgetOwner === "conductor") {
      expect(pending?.job).toBeNull();
      expect(occurrence).toMatchObject({
        state: "pending",
        detail: "budget_estimate_stale",
      });
    } else {
      expect(pending?.job).toMatchObject({ state: "queued", attempt_id: null });
    }

    await attest("fresh-plan", 40);
    const allowed = await host.control.submit(manual);
    if (retainedManualId) expect(allowed.job.id).toBe(retainedManualId);
    await vi.waitFor(
      async () => {
        await host.control.reconcileJobBudgets();
        await scheduler.tick();
        expect(
          await runner.request({ op: "result", id: allowed.job.id }),
        ).toMatchObject({ state: "completed" });
        expect(scheduler.inspect(schedule.id)?.occurrences).toMatchObject([
          { id: occurrence.id, state: "admitted", ownerState: "settled" },
        ]);
        expect((await host.control.lookup(occurrenceKey))?.job).toMatchObject({
          state: "completed",
          ...(pending?.job ? { id: pending.job.id } : {}),
        });
      },
      { timeout: 8_000 },
    );

    if (budgetOwner === "runner") {
      const childRunner = await start(join(root, "child-runner"), {
        ...effectSettings(sentinel),
        RUNNER_SENTINEL_SCOPE: scope,
        RUNNER_SENTINEL_ROUTE: route,
        RUNNER_SENTINEL_CHILD_BUDGETS: "1",
        RUNNER_SENTINEL_CHILD_USAGE_ESTIMATE: JSON.stringify(estimate),
      });
      const child = await startIncidentChild(childRunner, {
        key: "estimated-child",
        workflow: await fixture("verify"),
        inputs,
      });
      await vi.waitFor(async () => {
        const response = await fetch(`${sentinel.url}/v1/job-queue`, {
          headers: { authorization: `Bearer ${sentinel.operator}` },
        });
        expect(await response.json()).toMatchObject({ pending: 1 });
      });
      expect(
        await childRunner.request({ op: "inspect", id: child.id }),
      ).toMatchObject({
        state: "queued",
        attempt_id: null,
      });
      await attest("fresh-child-plan", 40, "runner.child.run");
      await vi.waitFor(
        async () => {
          expect(
            await childRunner.request({ op: "result", id: child.id }),
          ).toMatchObject({
            state: "completed",
          });
        },
        { timeout: 6_000 },
      );
    }
  },
  30_000,
);

test
  .skipIf(!binary || !irCli || !sentinelPython)
  .each(["conductor", "runner"] as const)(
  "preserves the pending budget queue across %s-owned scheduled and manual workflows",
  async (budgetOwner) => {
    const root = await scratch();
    const scope = "workspace:pending-budget-queue";
    const route = "queue-runner";
    const sentinel = await startSentinel(root, undefined, {
      jobQueue: { limit: 1, timeout: 30 },
    });
    functionExit.push(sentinel.close);
    const socket = join(root, "effects.sock");
    const active = new Set<string>();
    const finish = new Set<string>();
    await effectOwner(socket, ({ op, args }) => {
      const id = args.job_id;
      if (op === "start") active.add(id);
      if (op === "start" || op === "inspect")
        return {
          ok: true,
          data: finish.has(id)
            ? {
                state: "completed",
                result: { report: "Queue fixture finished" },
              }
            : { state: "running" },
        };
      return {
        ok: true,
        data: {
          valid: true,
          acknowledged: true,
          ...workflowStopReceipt(op, args),
        },
      };
    });
    const runner = await start(
      join(root, "runner"),
      {
        ...effectSettings(sentinel),
        RUNNER_SENTINEL_SCOPE: scope,
        ...(budgetOwner === "runner"
          ? { RUNNER_SENTINEL_ROOT_BUDGETS: "1" }
          : {}),
      },
      ["--suite-socket", socket],
    );
    const policy = new SentinelPolicy({
      url: sentinel.url,
      token: sentinel.client,
      project: "fixture-project",
      actor: "fixture-actor",
    });
    const directory = join(root, "operations");
    const definitions = openLocalWorkflowDefinitions({
      directory: join(root, "definitions"),
      scope,
      irCliPath: irCli,
    });
    close.push(() => definitions.close());
    const { reference } = await definitions.publish({
      definitionId: "approved",
      source: JSON.stringify(await fixture("verify")),
    });
    const open = () =>
      openLocalWorkflowControl({
        directory,
        scope,
        route: { id: route, socket: runner.socket },
        definitions,
        jobBudget: { policy, heartbeatSeconds: 3 },
      });
    let host = open();
    close.unshift(() => host.close());
    const workflow = {
      format: "aixand.chat-workflow",
      version: 1,
      name: "Queue fixture",
      profile: "work",
      project_id: "00000000-0000-4000-8000-000000000020",
      origin_chat_id: "00000000-0000-4000-8000-000000000010",
      steps: [{ id: "wait", title: "Wait", instruction: "Wait." }],
      delivery_step: "wait",
    };
    const held = await host.control.submit({ key: "held", workflow });
    await vi.waitFor(() => expect(active).toContain(held.job.id), {
      timeout: 5_000,
    });
    const cap = async () => {
      const result = await fetch(`${sentinel.url}/v1/job-queue`, {
        headers: { authorization: `Bearer ${sentinel.operator}` },
      });
      expect(result.status).toBe(200);
      return result.json();
    };
    const waiting = { key: "withdraw", workflow };
    if (budgetOwner === "conductor") {
      await expect(host.control.submit(waiting)).rejects.toMatchObject({
        decision: {
          reason: "budget_queue_waiting",
          job_queue: { id: expect.any(String) },
        },
      });
    } else {
      const pending = await host.control.submit(waiting);
      await vi.waitFor(async () => {
        expect(
          await runner.request({ op: "inspect", id: pending.job.id }),
        ).toMatchObject({
          state: "queued",
          attempt_id: null,
          root_budget: { queue_id: expect.any(String) },
        });
      });
    }
    expect(await cap()).toMatchObject({ pending: 1 });
    const overflow = { key: "overflow", workflow };
    if (budgetOwner === "conductor") {
      await expect(host.control.submit(overflow)).rejects.toMatchObject({
        decision: { reason: "budget_queue_full" },
      });
    } else {
      const denied = await host.control.submit(overflow);
      await vi.waitFor(async () => {
        expect(
          await runner.request({ op: "inspect", id: denied.job.id }),
        ).toMatchObject({
          state: "blocked",
          attempt_id: null,
          error: { reason: "budget_queue_full" },
        });
      });
    }
    host.close();
    host = open();
    await host.control.cancel(waiting.key);
    await vi.waitFor(async () =>
      expect(await cap()).toMatchObject({ pending: 0 }),
    );

    let webhookKey = randomBytes(32);
    const inbox = new WebhookInbox({
      directory,
      scope,
      channels: () => ({ releases: webhookKey.toString("hex") }),
    });
    close.unshift(() => inbox.close());
    const deliverWebhook = (id: string) => {
      const timestamp = String(Math.floor(Date.now() / 1000));
      const body = Buffer.from(
        JSON.stringify({ version: 1, id, type: "release", payload: null }),
      );
      const signature = createHmac("sha256", webhookKey)
        .update(`conductor.webhook.v1\nreleases\n${timestamp}\n`)
        .update(body)
        .digest("hex");
      return inbox.accept("releases", timestamp, `v1=${signature}`, body);
    };
    let webhookSchedule: string | undefined;
    const openScheduler = () =>
      new AutomationService({
        directory,
        scope,
        policy,
        pollMs: 20,
        sources: { webhook: inbox.source() },
        targets: {
          workflow: scheduledWorkflow({ control: host.control, scope, route }),
        },
      });
    let scheduler = openScheduler();
    close.unshift(() => scheduler.close());
    if (budgetOwner === "conductor") {
      const abandoned = await scheduler.createAuthorized({
        key: "withdraw-schedule",
        timing: { at: 0 },
        target: {
          kind: "workflow",
          reference: reference.definitionId,
          input: { definition: reference, inputs: await fixture("inputs") },
        },
      });
      await scheduler.tick();
      expect(await cap()).toMatchObject({ pending: 1 });
      await scheduler.cancelAuthorized(abandoned.id, abandoned.revision);
      scheduler.close();
      scheduler = openScheduler();
      await scheduler.tick();
      expect(await cap()).toMatchObject({ pending: 0 });
      expect(scheduler.inspect(abandoned.id)?.occurrences).toMatchObject([
        { state: "skipped", detail: "budget_queue_closed" },
      ]);
      expect([...active]).toEqual([held.job.id]);

      const webhook = await scheduler.createAuthorized({
        key: "release-webhook",
        event: { source: { kind: "webhook", reference: "releases" } },
        target: {
          kind: "workflow",
          reference: reference.definitionId,
          input: { definition: reference, inputs: await fixture("inputs") },
        },
      });
      webhookSchedule = webhook.id;
      deliverWebhook("old-release");
      await vi.waitFor(async () => {
        await scheduler.tick();
        expect(await cap()).toMatchObject({ pending: 1 });
      });
      const retained = scheduler.inspect(webhook.id)?.occurrences[0];
      if (!retained) throw new Error("Expected the queued webhook occurrence.");
      expect(retained).toMatchObject({
        state: "pending",
        detail: "budget_queue_waiting",
      });
      webhookKey = randomBytes(32);
      scheduler.close();
      scheduler = openScheduler();
      await vi.waitFor(async () => {
        await scheduler.tick();
        expect(scheduler.inspect(webhook.id)?.occurrences).toMatchObject([
          {
            id: retained.id,
            state: "skipped",
            receipt: { reason: "event_source_revoked" },
          },
        ]);
        expect(await cap()).toMatchObject({ pending: 0 });
      });
      expect(
        await host.control.lookup(`automation:${retained.id}`),
      ).toMatchObject({
        cancellationRequested: true,
        job: null,
      });
      expect([...active]).toEqual([held.job.id]);
    }
    const schedule = await scheduler.createAuthorized({
      key: "queued-schedule",
      timing: { at: 0 },
      target: {
        kind: "workflow",
        reference: reference.definitionId,
        input: { definition: reference, inputs: await fixture("inputs") },
      },
    });
    await scheduler.tick();
    const occurrence = scheduler.inspect(schedule.id)?.occurrences[0];
    if (!occurrence) throw new Error("Expected one retained occurrence.");
    await vi.waitFor(async () =>
      expect(await cap()).toMatchObject({ pending: 1 }),
    );
    const occurrenceKey = `automation:${occurrence.id}`;
    const queued = await host.control.lookup(occurrenceKey);
    if (budgetOwner === "conductor") {
      expect(queued?.job).toBeNull();
      expect(occurrence).toMatchObject({
        state: "pending",
        detail: "budget_queue_waiting",
      });
    } else {
      expect(queued?.job).toMatchObject({ state: "queued", attempt_id: null });
    }
    finish.add(held.job.id);
    await vi.waitFor(
      async () => {
        await host.control.reconcileJobBudgets();
        await scheduler.tick();
        expect(scheduler.inspect(schedule.id)?.occurrences).toMatchObject([
          { id: occurrence.id, state: "admitted", ownerState: "settled" },
        ]);
      },
      { timeout: 8_000 },
    );
    expect((await host.control.lookup(occurrenceKey))?.job).toMatchObject({
      state: "completed",
      ...(queued?.job ? { id: queued.job.id } : {}),
    });
    expect(await cap()).toMatchObject({ pending: 0 });
    if (webhookSchedule) {
      let revokedDecision: string | undefined;
      const report = policy.reportRun.bind(policy);
      const onBudgetStart = vi
        .spyOn(policy, "reportRun")
        .mockImplementation(async (...args) => {
          const confirmed = await report(...args);
          if (!revokedDecision && confirmed && args[1] === "started") {
            webhookKey = randomBytes(32);
            revokedDecision = args[0];
          }
          return confirmed;
        });
      try {
        deliverWebhook("revoked-at-handoff");
        await vi.waitFor(
          async () => {
            await scheduler.tick();
            const attempt = scheduler
              .inspect(webhookSchedule)
              ?.occurrences.find(
                (row) => row.event?.id === "revoked-at-handoff",
              );
            expect(attempt).toMatchObject({
              state: "skipped",
              receipt: { reason: "event_source_revoked" },
            });
            expect(
              attempt &&
                (await host.control.lookup(`automation:${attempt.id}`))?.job,
            ).toBeNull();
          },
          { timeout: 5_000 },
        );
        expect(
          revokedDecision && (await policy.inspectRun(revokedDecision))?.status,
        ).toBe("failed");
      } finally {
        onBudgetStart.mockRestore();
      }
      deliverWebhook("current-release");
      await vi.waitFor(
        async () => {
          await host.control.reconcileJobBudgets();
          await scheduler.tick();
          expect(
            scheduler.inspect(webhookSchedule)?.occurrences,
          ).toContainEqual(
            expect.objectContaining({
              event: expect.objectContaining({ id: "current-release" }),
              state: "admitted",
              ownerState: "settled",
            }),
          );
        },
        { timeout: 5_000 },
      );
    }
    if (budgetOwner === "runner") {
      const second = await host.control.submit({
        key: "child-holder",
        workflow,
      });
      await vi.waitFor(() => expect(active).toContain(second.job.id), {
        timeout: 5_000,
      });
      const childRunner = await start(
        join(root, "child-runner"),
        {
          ...effectSettings(sentinel),
          RUNNER_SENTINEL_SCOPE: scope,
          RUNNER_SENTINEL_CHILD_BUDGETS: "1",
        },
        ["--suite-socket", socket],
      );
      const child = await startIncidentChild(childRunner, {
        key: "child-pending",
        workflow,
      });
      await vi.waitFor(async () =>
        expect(await cap()).toMatchObject({ pending: 1 }),
      );
      expect(active).not.toContain(child.id);
      finish.add(second.job.id);
      await vi.waitFor(() => expect(active).toContain(child.id), {
        timeout: 6_000,
      });
      finish.add(child.id);
      await vi.waitFor(
        async () => {
          expect(
            await childRunner.request({ op: "result", id: child.id }),
          ).toMatchObject({ state: "completed" });
        },
        { timeout: 6_000 },
      );
    }
  },
  35_000,
);

test
  .skipIf(!binary || !irCli || !sentinelPython)
  .each(["conductor", "runner"] as const)(
  "protects reviewed emergency capacity for %s-owned workflows",
  async (owner) => {
    const root = await scratch();
    const scope = "workspace:shared-workflows";
    const sentinel = await startSentinel(root, undefined, {
      jobLimit: 4,
      sharedPool: { limit: 2, peerGuarantee: 0, emergencySlots: 1 },
    });
    functionExit.push(sentinel.close);
    const socket = join(root, "effects.sock");
    const active = new Set<string>();
    const finish = new Set<string>();
    await effectOwner(socket, ({ op, args }) => {
      const id = args.job_id;
      if (op === "start") active.add(id);
      if (op === "start" || op === "inspect")
        return {
          ok: true,
          data: finish.has(id)
            ? { state: "completed", result: { report: "Complete" } }
            : { state: "running" },
        };
      return {
        ok: true,
        data: {
          valid: true,
          acknowledged: true,
          ...workflowStopReceipt(op, args),
        },
      };
    });
    const settings = {
      ...effectSettings(sentinel),
      RUNNER_SENTINEL_SCOPE: scope,
    };
    const runner = await start(
      join(root, "runner"),
      owner === "runner"
        ? { ...settings, RUNNER_SENTINEL_ROOT_BUDGETS: "1" }
        : settings,
      ["--suite-socket", socket, "--workers", "2"],
    );
    const policy = new SentinelPolicy({
      url: sentinel.url,
      token: sentinel.client,
      project: "fixture-project",
      actor: "fixture-actor",
    });
    const directory = join(root, "operations");
    const route = "reserve-runner";
    const definitions = openLocalWorkflowDefinitions({
      directory: join(root, "definitions"),
      scope,
      irCliPath: irCli,
    });
    close.push(() => definitions.close());
    const { reference } = await definitions.publish({
      definitionId: "approved",
      source: JSON.stringify(await fixture("verify")),
    });
    const local = openLocalWorkflowControl({
      directory,
      scope,
      route: { id: route, socket: runner.socket },
      definitions,
      jobBudget: { policy, heartbeatSeconds: 3 },
    });
    close.unshift(local.close);
    const workflow = {
      format: "aixand.chat-workflow",
      version: 1,
      name: "Emergency capacity fixture",
      profile: "work",
      project_id: "00000000-0000-4000-8000-000000000020",
      origin_chat_id: "00000000-0000-4000-8000-000000000010",
      steps: [{ id: "recover", title: "Recover", instruction: "Recover." }],
      delivery_step: "recover",
    };
    const operator = { authorization: `Bearer ${sentinel.operator}` };
    const pool = "shared-workflows";
    const emergency = (reason: string) => ({ pool_id: pool, reason });
    async function review(reason: string) {
      const approvalId = await vi.waitFor(
        async () => {
          const reply = await fetch(`${sentinel.url}/v1/approvals`, {
            headers: operator,
          });
          expect(reply.status).toBe(200);
          const approvals = (await reply.json()) as {
            approval_id: string;
            request: {
              emergency_capacity?: { pool_id: string; reason: string };
            };
          }[];
          const pending = approvals.find(
            ({ request }) => request.emergency_capacity?.reason === reason,
          );
          expect(pending?.request.emergency_capacity).toEqual(
            emergency(reason),
          );
          return String(pending?.approval_id);
        },
        { timeout: 5_000 },
      );
      const reply = await fetch(
        `${sentinel.url}/v1/approvals/${approvalId}/review`,
        {
          method: "POST",
          headers: { ...operator, "content-type": "application/json" },
          body: JSON.stringify({ resolution: "approved" }),
        },
      );
      expect(reply.status).toBe(200);
    }
    const ordinary = await local.control.submit({ key: "ordinary", workflow });
    await vi.waitFor(() => expect(active).toContain(ordinary.job.id));
    if (owner === "conductor") {
      await expect(
        local.control.submit({ key: "over-ordinary-capacity", workflow }),
      ).rejects.toMatchObject({
        decision: { reason: "budget_concurrency_exhausted" },
      });
    } else {
      const denied = await local.control.submit({
        key: "over-ordinary-capacity",
        workflow,
      });
      await vi.waitFor(async () => {
        expect(
          await runner.request({ op: "inspect", id: denied.job.id }),
        ).toMatchObject({
          state: "blocked",
          attempt_id: null,
          error: { reason: "budget_concurrency_exhausted" },
        });
      });
    }
    const requested = {
      key: "urgent",
      workflow,
      metadata: { "sentinel.emergency_capacity": emergency("Restore service") },
    };
    if (owner === "conductor") {
      await expect(
        runner.request({
          op: "submit",
          submission: { ...requested, inputs: {} },
        }),
      ).rejects.toMatchObject({ code: "budget_owner_conflict" });
      await expect(local.control.submit(requested)).rejects.toMatchObject({
        code: "policy_approval_required",
        decision: { reason: "budget_emergency_approval_required" },
      });
    } else {
      const pending = await local.control.submit(requested);
      expect(pending.job).toMatchObject({ state: "queued", attempt_id: null });
    }
    expect([...active]).toEqual([ordinary.job.id]);
    await review("Restore service");
    const granted = await local.control.submit(requested);
    await vi.waitFor(() => expect(active).toContain(granted.job.id), {
      timeout: 6_000,
    });
    if (owner === "conductor") {
      const forged = { ...requested, key: "different-urgent-job", inputs: {} };
      const prepared = (await runner.request({
        op: "prepare_workflow_budget_metering",
        submission: forged,
      })) as { home: string; submission_digest: string };
      await expect(
        runner.request({
          op: "submit_with_budget",
          submission: forged,
          budget: {
            owner: "conductor",
            metering: {
              home: prepared.home,
              submission_digest: prepared.submission_digest,
              decision_id: String(granted.reference.runDecisionId),
            },
          },
        }),
      ).rejects.toMatchObject({ code: "budget_owner_conflict" });
    }
    finish.add(granted.job.id);
    await vi.waitFor(
      async () => {
        await local.control.reconcileJobBudgets();
        const accepted = await local.control.lookup(requested.key);
        expect(accepted?.job?.state).toBe("completed");
        expect(
          await policy.inspectRun(String(accepted?.reference.runDecisionId)),
        ).toMatchObject({
          status: "succeeded",
        });
      },
      { timeout: 6_000 },
    );
    await expect(local.control.submit(requested)).resolves.toMatchObject({
      replayed: true,
      job: { id: granted.job.id },
    });

    const scheduler = new AutomationService({
      directory,
      scope,
      policy,
      pollMs: 20,
      targets: {
        workflow: scheduledWorkflow({ control: local.control, scope, route }),
      },
    });
    close.unshift(() => scheduler.close());
    const schedule = await scheduler.createAuthorized({
      key: "scheduled-emergency",
      timing: { at: 0 },
      target: {
        kind: "workflow",
        reference: reference.definitionId,
        input: {
          definition: reference,
          inputs: await fixture("inputs"),
          emergency_capacity: emergency("Restore scheduled delivery"),
        },
      },
    });
    await scheduler.tick();
    const occurrence = scheduler.inspect(schedule.id)?.occurrences[0];
    if (!occurrence)
      throw new Error("Expected the original emergency occurrence.");
    const occurrenceKey = `automation:${occurrence.id}`;
    if (owner === "conductor") {
      expect(occurrence).toMatchObject({
        state: "pending",
        detail: "budget_emergency_approval_required",
      });
      expect(await local.control.lookup(occurrenceKey)).toMatchObject({
        job: null,
      });
    } else {
      expect(occurrence).toMatchObject({ state: "admitted" });
      expect((await local.control.lookup(occurrenceKey))?.job).toMatchObject({
        state: "queued",
        attempt_id: null,
      });
    }
    await review("Restore scheduled delivery");
    await vi.waitFor(
      async () => {
        await scheduler.tick();
        expect(scheduler.inspectOccurrence(occurrence.id)).toMatchObject({
          state: "admitted",
          ownerState: "settled",
        });
      },
      { timeout: 6_000 },
    );
    expect(scheduler.inspect(schedule.id)?.occurrences).toHaveLength(1);
    if (owner === "runner") {
      const childOwner = await start(
        join(root, "child-owner"),
        { ...settings, RUNNER_SENTINEL_CHILD_BUDGETS: "1" },
        ["--suite-socket", socket],
      );
      const child = await startIncidentChild(childOwner, {
        ...requested,
        key: "urgent-continuation",
        metadata: {
          "sentinel.emergency_capacity": emergency("Restore child work"),
        },
      });
      expect(active).not.toContain(child.id);
      await review("Restore child work");
      await vi.waitFor(() => expect(active).toContain(child.id), {
        timeout: 6_000,
      });
      finish.add(child.id);
      await vi.waitFor(
        async () => {
          expect(
            await childOwner.request({ op: "result", id: child.id }),
          ).toMatchObject({
            state: "completed",
          });
        },
        { timeout: 6_000 },
      );
    }
  },
  35_000,
);

test.skipIf(!binary || !sentinelPython).each(["conductor", "runner"] as const)(
  "reviews and commits additional usage for a %s-owned workflow through MCP",
  async (budgetOwner) => {
    const root = await scratch();
    const scope = "workspace:usage-extension";
    const sentinel = await startSentinel(root, 20, { jobLimit: 3 });
    functionExit.push(sentinel.close);
    const socket = join(root, "ext-effects.sock");
    let started: string | undefined;
    let complete = false;
    await effectOwner(socket, ({ op, args }) => {
      const jobId = args.job_id;
      if (op === "start") started = jobId;
      return {
        ok: true,
        data:
          op === "start" || op === "inspect"
            ? complete
              ? { state: "completed", result: { report: "Usage verified" } }
              : { state: "running" }
            : {
                valid: true,
                acknowledged: true,
                ...workflowStopReceipt(op, args),
              },
      };
    });
    const home = join(root, "runner");
    const runner = await start(
      home,
      budgetOwner === "runner"
        ? {
            ...effectSettings(sentinel),
            RUNNER_SENTINEL_ROOT_BUDGETS: "1",
            RUNNER_SENTINEL_SCOPE: scope,
            RUNNER_SENTINEL_ROOT_USAGE_ESTIMATE: '{"tokens":7}',
          }
        : {},
      ["--suite-socket", socket],
    );
    const client = await workflowMcp({
      CONDUCTOR_STATE_DIR: join(root, "operations"),
      CONDUCTOR_WORKFLOW_SCOPE: scope,
      WORKFLOW_RUNNER_HOME: home,
      CONDUCTOR_SENTINEL_URL: sentinel.url,
      CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
      CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
      CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
      CONDUCTOR_SENTINEL_WORKFLOW_HEARTBEAT_SECONDS: "3",
      CONDUCTOR_SENTINEL_WORKFLOW_USAGE_ESTIMATE: '{"tokens":7}',
    });
    const submit = await client.callTool({
      name: "submit_workflow",
      arguments: {
        key: "extend-running-work",
        workflow: {
          format: "aixand.chat-workflow",
          version: 1,
          name: "Usage extension fixture",
          profile: "work",
          project_id: "00000000-0000-4000-8000-000000000020",
          origin_chat_id: "00000000-0000-4000-8000-000000000010",
          steps: [{ id: "review", title: "Review", instruction: "Review." }],
          delivery_step: "review",
        },
      },
    });
    expect(submit).toMatchObject({
      structuredContent: { job: { id: expect.any(String) } },
    });
    const job = submit.structuredContent?.job as { id?: string } | undefined;
    if (!job?.id) throw new Error("Expected the retained workflow job.");
    const jobId = job.id;
    await vi.waitFor(() => expect(started).toBe(jobId), { timeout: 6_000 });
    const target = { key: "extend-running-work", jobId };
    const inspect = () =>
      client.callTool({
        name: "inspect_workflow_usage_reservation",
        arguments: target,
      });
    const initial = await inspect();
    expect(initial).toMatchObject({
      structuredContent: {
        revision: 0,
        reservations: [{ metric: "tokens", authorized: "7", remaining: "7" }],
      },
    });
    const runDecisionId = String(initial.structuredContent?.run_decision_id);
    const intent = {
      ...target,
      runDecisionId,
      extensionId: "review-phase-2",
      expectedRevision: 0,
      increase: { tokens: 5 },
      reason: "Authorize the second stage",
    };
    const extend = (args = intent) =>
      client.callTool({
        name: "extend_workflow_usage_reservation",
        arguments: args,
      });
    const pending = await extend();
    expect(pending).toMatchObject({
      isError: true,
      structuredContent: {
        code: "policy_approval_required",
        approvalId: expect.any(String),
      },
    });
    const approvalId = String(pending.structuredContent?.approvalId);
    const http = async (path: string, token: string, payload: unknown) => {
      const response = await fetch(`${sentinel.url}/v1/${path}`, {
        method: "POST",
        headers: {
          authorization: `Bearer ${token}`,
          "content-type": "application/json",
        },
        body: JSON.stringify(payload),
      });
      const result = await response.json();
      expect(response.status, JSON.stringify(result)).toBe(200);
      return result;
    };
    await http(`approvals/${approvalId}/review`, sentinel.operator, {
      resolution: "approved",
    });
    const contender = await http("evaluate", sentinel.client, {
      request: {
        schema_version: 1,
        operation: "job.run",
        resource_id: "contender",
        context: { conductor_operation: "workflow.submit" },
        usage_estimate: { tokens: 12 },
      },
    });
    expect(contender.effect).toBe("ALLOW");
    const reviewed = { ...intent, approvalId };
    expect(await extend(reviewed)).toMatchObject({
      isError: true,
      structuredContent: { code: "policy_denied" },
    });
    expect(await inspect()).toMatchObject({
      structuredContent: { revision: 0 },
    });
    await http(`runs/${contender.decision_id}/abandon`, sentinel.client, {});
    expect(
      await extend({ ...intent, runDecisionId: "another-run" }),
    ).toMatchObject({
      isError: true,
      structuredContent: { code: "owner_conflict" },
    });
    const committed = await extend(reviewed);
    expect(committed).toMatchObject({
      structuredContent: {
        revision: 1,
        run_decision_id: runDecisionId,
        extension_id: intent.extensionId,
        reservations: [{ metric: "tokens", authorized: "12", remaining: "12" }],
      },
    });
    await http("token-usage", sentinel.meter, {
      schema_version: 1,
      decision_id: runDecisionId,
      receipt_id: "first-stage-usage",
      input_tokens: 6,
      output_tokens: 2,
    });
    expect(await inspect()).toMatchObject({
      structuredContent: { revision: 1, reservations: [{ remaining: "4" }] },
    });
    expect(await extend(reviewed)).toEqual(committed);
    complete = true;
    await vi.waitFor(
      async () => {
        expect(await runner.request({ op: "result", id: jobId })).toMatchObject(
          { state: "completed" },
        );
        expect(await inspect()).toMatchObject({
          structuredContent: { revision: 1, reservations: [] },
        });
      },
      { timeout: 8_000 },
    );
    expect(await extend(reviewed)).toEqual(committed);
  },
  25_000,
);

test
  .skipIf(!binary || !irCli || !sentinelPython)
  .each([
    "daily cost",
    "billing cost",
    "weekly tokens",
    "missing billing window",
  ] as const)(
  "recovers scheduled workflow admission after a %s budget block",
  async (budget) => {
    if (!sentinelPython)
      throw new Error("Configure the Sentinel fixture interpreter.");
    const weekly = budget === "weekly tokens";
    const invoice = budget === "billing cost";
    const missingWindow = budget === "missing billing window";
    const utcDate = (offset: number) =>
      new Date(Date.now() + offset * 86_400_000).toISOString().slice(0, 10);
    const billing = {
      id: "fixture-invoice",
      startsOn: utcDate(-10),
      endsBefore: utcDate(10),
    };
    const root = await scratch();
    const scope = "workspace:cost-correction";
    const sentinel = await startSentinel(root, undefined, {
      jobLimit: 3,
      ...(weekly
        ? {
            periodBudget: {
              period: "week",
              metric: "tokens",
              limit: 2,
            } as const,
          }
        : invoice || missingWindow
          ? {
              periodBudget: {
                period: "billing",
                metric: "cost",
                limit: "0.10",
                ...(invoice ? { billing } : {}),
              } as const,
            }
          : { dailyCostLimit: "0.10" }),
    });
    functionExit.push(sentinel.close);
    const worker = await start(join(root, "worker"));
    const policy = new SentinelPolicy({
      url: sentinel.url,
      token: sentinel.client,
      project: "fixture-project",
      actor: "fixture-actor",
    });
    const definitions = openLocalWorkflowDefinitions({
      directory: join(root, "definitions"),
      scope,
      irCliPath: irCli,
    });
    close.push(() => definitions.close());
    const workflow = await fixture("verify");
    const inputs = await fixture("inputs");
    const { reference } = await definitions.publish({
      definitionId: "approved",
      source: JSON.stringify(workflow),
    });
    const route = "workflow-cost-fixture";
    const directory = join(root, "operations");
    const local = openLocalWorkflowControl({
      directory,
      scope,
      route: { id: route, socket: worker.socket },
      definitions,
      jobBudget: { policy, heartbeatSeconds: 3 },
    });
    close.unshift(local.close);
    const scheduler = new AutomationService({
      directory,
      scope,
      policy,
      pollMs: 20,
      targets: {
        workflow: scheduledWorkflow({ control: local.control, scope, route }),
      },
    });
    close.unshift(() => scheduler.close());
    async function queue(reason: string) {
      const schedule = await scheduler.createAuthorized({
        key: "wait-for-budget",
        timing: { at: 0 },
        target: {
          kind: "workflow",
          reference: reference.definitionId,
          input: { definition: reference, inputs },
        },
      });
      await scheduler.tick();
      const occurrence = scheduler.inspect(schedule.id)?.occurrences[0];
      if (!occurrence)
        throw new Error("Expected a retained workflow occurrence.");
      expect(scheduler.inspectOccurrence(occurrence.id)).toMatchObject({
        state: "pending",
        detail: reason,
        policyDecisionId: expect.any(String),
      });
      return { schedule, occurrence };
    }
    async function settleOccurrence(scheduleId: string, occurrenceId: string) {
      await vi.waitFor(
        async () => {
          await scheduler.tick();
          expect(scheduler.inspect(scheduleId)?.occurrences).toMatchObject([
            { id: occurrenceId, state: "admitted", ownerState: "settled" },
          ]);
        },
        { timeout: 6_000 },
      );
    }
    const adjustPeriod = async (args: string[]) => {
      const cli = spawn(
        sentinelPython,
        [
          "-m",
          "sentinel.cli",
          "--db",
          join(root, "sentinel.sqlite3"),
          "budget",
          "period",
          ...args,
        ],
        { stdio: ["ignore", "ignore", "inherit"] },
      );
      expect((await once(cli, "close"))[0]).toBe(0);
    };
    if (missingWindow) {
      await expect(
        local.control.submit({ key: "no-window", workflow, inputs }),
      ).rejects.toMatchObject({
        code: "policy_denied",
        decision: {
          reason: "budget_usage_period_required",
          usage_budgets: [
            { metric: "cost", used: null, period: { kind: "billing" } },
          ],
        },
      });
      const { schedule, occurrence } = await queue(
        "budget_usage_period_required",
      );
      expect(await worker.request({ op: "list" })).toMatchObject({ jobs: [] });
      await adjustPeriod([
        "add-billing",
        "fixture-project",
        billing.id,
        "--starts-on",
        billing.startsOn,
        "--ends-before",
        billing.endsBefore,
        "--reason",
        "Confirmed invoice dates",
      ]);
      await settleOccurrence(schedule.id, occurrence.id);
      expect(
        ((await worker.request({ op: "list" })) as { jobs: unknown[] }).jobs,
      ).toHaveLength(1);
      return;
    }
    const first = await local.control.submit({
      key: "initial-cost",
      workflow,
      inputs,
    });
    const decisionId = first.reference.runDecisionId;
    if (!decisionId)
      throw new Error("The original workflow has no budget decision.");
    await vi.waitFor(
      async () => {
        expect(await local.control.result("initial-cost")).toMatchObject({
          state: "completed",
        });
        expect(await policy.inspectRun(decisionId)).toMatchObject({
          status: "succeeded",
        });
      },
      { timeout: 6_000 },
    );

    const identity = {
      schema_version: 1,
      decision_id: decisionId,
      receipt_id: "fixture-billing-line",
      currency: "USD",
    };
    const report = async (path: string, body: Record<string, unknown>) => {
      const response = await fetch(`${sentinel.url}/v1/${path}`, {
        method: "POST",
        headers: {
          authorization: `Bearer ${sentinel.meter}`,
          "content-type": "application/json",
        },
        body: JSON.stringify(body),
      });
      const result = await response.json();
      expect(response.status, JSON.stringify(result)).toBe(200);
      return result;
    };
    if (weekly)
      await report("token-usage", {
        schema_version: 1,
        decision_id: decisionId,
        receipt_id: "fixture-weekly-tokens",
        input_tokens: 2,
        output_tokens: 0,
      });
    else
      await report("cost-usage", {
        ...identity,
        amount: "0.12",
        billing_period_id: "fixture-invoice",
      });
    await expect(
      local.control.submit({ key: "blocked-by-cost", workflow, inputs }),
    ).rejects.toMatchObject({
      code: "policy_denied",
      decision: {
        reason: "budget_usage_exhausted",
        usage_budgets: [
          weekly
            ? {
                metric: "tokens",
                used: "2",
                period: { kind: "week", starts_on: expect.any(String) },
              }
            : {
                metric: "cost",
                used: "120000",
                ...(invoice
                  ? {
                      period: {
                        kind: "billing",
                        billing_period_id: "fixture-invoice",
                      },
                    }
                  : {}),
              },
        ],
      },
    });
    const { schedule, occurrence } = await queue("budget_usage_exhausted");
    expect(await worker.request({ op: "list" })).toMatchObject({
      jobs: [{ id: first.job.id }],
    });

    const correction = {
      ...identity,
      correction_id: "fixture-credit-note-1",
      expected_revision: 0,
      source_ref: "fixture-credit-note",
      reason: "The finalized invoice reduced the charge",
      amount: "0.08",
    };
    const setWeeklyLimit = (limit: number) =>
      adjustPeriod([
        "set",
        "fixture-project",
        "week",
        "tokens",
        "--limit",
        String(limit),
        "--reason",
        "Reviewed project allocation",
      ]);
    if (weekly) await setWeeklyLimit(3);
    else {
      const confirmed = await report("cost-usage/corrections", correction);
      expect(confirmed).toMatchObject({
        revision: 1,
        previous_amount: "0.12",
        billing_period_id: "fixture-invoice",
      });
      expect(await report("cost-usage/corrections", correction)).toEqual(
        confirmed,
      );
    }
    await settleOccurrence(schedule.id, occurrence.id);
    const { jobs } = (await worker.request({ op: "list" })) as {
      jobs: { id: string }[];
    };
    expect(jobs).toHaveLength(2);

    if (weekly) await setWeeklyLimit(2);
    else
      await report("cost-usage/corrections", {
        ...correction,
        correction_id: "fixture-credit-note-2",
        expected_revision: 1,
        source_ref: "fixture-invoice-reconciliation",
        reason: "The reconciled invoice reinstated the remaining charge",
        amount: "0.13",
      });
    const native = await start(join(root, "native"), {
      ...effectSettings(sentinel),
      RUNNER_SENTINEL_SCOPE: scope,
      RUNNER_SENTINEL_ROOT_BUDGETS: "1",
    });
    const { job } = (await native.request({
      op: "submit",
      submission: {
        key: "native-corrected-cost",
        workflow,
        inputs,
        metadata: {},
      },
    })) as { job: { id: string } };
    await vi.waitFor(
      async () =>
        expect(
          await native.request({ op: "result", id: job.id }),
        ).toMatchObject({
          state: "blocked",
          attempt_id: null,
          error: { reason: "budget_usage_exhausted" },
        }),
      { timeout: 6_000 },
    );
  },
  25_000,
);

test.skipIf(!binary || !sentinelPython)(
  "applies reviewed queue and rolling start limits without losing a pending Runner submission",
  async () => {
    if (!sentinelPython) throw new Error("Configure the Sentinel fixture.");
    const root = await scratch();
    const sentinel = await startSentinel(root, undefined, {
      jobLimit: 2,
      jobQueue: { limit: 2, timeout: 180 },
      startRates: [{ scope: "project", window: 300, max: 1 }],
    });
    functionExit.push(sentinel.close);
    execFileSync(sentinelPython, [
      "-c",
      `from sentinel import Sentinel
import sys
s = Sentinel(sys.argv[1])
project = "fixture-project"
s.require_reviewed_budget_changes(project, required=True, reason="Protect the launch queue")
draft = s.save_draft(dict(schema_version=1, id="review-queue", operation="budget.adjust",
    scope=dict(type="project", id=project),
    rules=[dict(id="review", effect="REQUIRE_APPROVAL", independent_reviewer=True,
        reason="Review the exact start and queue settings.",
        when=dict(field="context.target_kind", op="in", value=["job_queue","start_rate"]))]))
s.publish("review-queue", expected_generation=draft["draft_generation"])`,
      join(root, "sentinel.sqlite3"),
    ]);
    const policy = new SentinelPolicy({
      url: sentinel.url,
      token: sentinel.client,
      project: "fixture-project",
      actor: "fixture-actor",
    });
    const runner = await start(join(root, "runner"));
    const host = openLocalWorkflowControl({
      directory: join(root, "state"),
      scope: "workspace:reviewed-queue",
      route: { id: "runner", socket: runner.socket },
      jobBudget: { policy, heartbeatSeconds: 3 },
    });
    close.unshift(host.close);
    const submit = (key: string) =>
      host.control.submit({ key, workflow: queueBudgetWorkflow, inputs: {} });
    const review = async (
      key: string,
      target: Parameters<typeof policy.currentBudgetChange>[0]["target"],
      replacement: Parameters<
        typeof policy.proposeBudgetChange
      >[0]["replacement"],
    ) => {
      const before = await policy.currentBudgetChange({ target });
      const change = await policy.proposeBudgetChange({
        target,
        replacement,
        change_key: key,
        expected_revision: before.revision,
        effective_at: new Date(Date.now() - 1000).toISOString(),
        reason: "Review the pending workflow",
      });
      if (!change.approval_id)
        throw new Error("Expected independent budget review.");
      const proof = { id: change.id, approval_id: change.approval_id };
      expect(
        await policy.scheduleBudgetChange(proof.id, proof.approval_id),
      ).toMatchObject({
        state: "pending",
      });
      expect(await policy.currentBudgetChange({ target })).toEqual(before);
      const response = await fetch(
        `${sentinel.url}/v1/approvals/${change.approval_id}/review`,
        {
          method: "POST",
          headers: {
            authorization: `Bearer ${sentinel.operator}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({ resolution: "approved" }),
        },
      );
      expect(response.status).toBe(200);
      expect(
        await policy.scheduleBudgetChange(proof.id, proof.approval_id),
      ).toMatchObject({
        state: "applied",
        replacement,
      });
      expect(
        await policy.scheduleBudgetChange(proof.id, proof.approval_id),
      ).toMatchObject({
        state: "applied",
        id: change.id,
      });
    };
    const original = await submit("original");
    await vi.waitFor(
      async () =>
        expect(await host.control.result("original")).toMatchObject({
          state: "completed",
        }),
      { timeout: 10000 },
    );
    const pending = await submit("pending").catch((error) => error);
    expect(pending).toMatchObject({
      decision: {
        reason: "budget_queue_waiting",
        job_queue: { blocked_by: "budget_start_rate_exhausted" },
      },
    });
    await review(
      "pause-queue",
      { kind: "job_queue" },
      { limit: "0", timeout_seconds: 2, priority: 1, aging_seconds: 20 },
    );
    await expect(submit("overflow")).rejects.toMatchObject({
      decision: { reason: "budget_queue_full" },
    });
    await expect(submit("pending")).rejects.toMatchObject({
      decision: {
        job_queue: {
          id: pending.decision.job_queue.id,
          expires_at: pending.decision.job_queue.expires_at,
        },
      },
    });
    expect(await runner.request({ op: "list" })).toMatchObject({
      jobs: [{ id: original.job.id }],
    });
    await review(
      "second-start",
      {
        kind: "start_rate",
        scope: "project",
        target: null,
        window_seconds: "300",
      },
      { limit: "2" },
    );
    const next = await submit("pending");
    await vi.waitFor(
      async () =>
        expect(await host.control.result("pending")).toMatchObject({
          state: "completed",
        }),
      { timeout: 10000 },
    );
    expect(await submit("pending")).toMatchObject({
      replayed: true,
      job: { id: next.job.id },
    });
    expect(await runner.request({ op: "list" })).toMatchObject({
      jobs: [expect.any(Object), expect.any(Object)],
    });
  },
  45_000,
);

test.skipIf(!binary || !irCli || !sentinelPython)(
  "shares start-rate budgets across manual, scheduled, and Runner child workflows",
  async () => {
    const root = await scratch();
    const scope = "workspace:start-rate";
    const sentinel = await startSentinel(root, undefined, {
      jobLimit: 3,
      startRates: [
        { scope: "project", window: 60, max: 3 },
        { scope: "route", target: "manual-and-scheduled", window: 5, max: 1 },
        { scope: "route", target: "native-effect-test", window: 60, max: 1 },
      ],
    });
    functionExit.push(sentinel.close);
    const policy = new SentinelPolicy({
      url: sentinel.url,
      token: sentinel.client,
      project: "fixture-project",
      actor: "fixture-actor",
    });
    const settings = {
      ...effectSettings(sentinel),
      RUNNER_SENTINEL_SCOPE: scope,
      RUNNER_SENTINEL_ROOT_BUDGETS: "1",
      RUNNER_SENTINEL_CHILD_BUDGETS: "1",
    };
    const nativeHome = join(root, "native");
    const owned = await start(nativeHome, settings);
    const runner = await start(join(root, "runner"));
    const directory = join(root, "state");
    const definitions = openLocalWorkflowDefinitions({
      directory: join(root, "definitions"),
      scope,
      irCliPath: irCli,
    });
    close.push(() => definitions.close());
    const input = {
      workflow: await fixture("verify"),
      inputs: await fixture("inputs"),
      metadata: {},
    };
    const { reference } = await definitions.publish({
      definitionId: "approved",
      source: JSON.stringify(input.workflow),
    });
    const route = "manual-and-scheduled";
    const local = openLocalWorkflowControl({
      directory,
      scope,
      route: { id: route, socket: runner.socket },
      definitions,
      jobBudget: { policy, heartbeatSeconds: 3 },
    });
    close.unshift(local.close);
    const accepted = await local.control.submit({
      ...input,
      key: "manual-first",
    });
    await vi.waitFor(async () =>
      expect(await local.control.result("manual-first")).toMatchObject({
        state: "completed",
      }),
    );

    const scheduler = new AutomationService({
      directory,
      scope,
      policy,
      pollMs: 20,
      targets: {
        workflow: scheduledWorkflow({ control: local.control, scope, route }),
      },
    });
    close.unshift(() => scheduler.close());
    const schedule = await scheduler.createAuthorized({
      key: "wait-for-start-window",
      timing: { at: 0 },
      target: {
        kind: "workflow",
        reference: reference.definitionId,
        input: { definition: reference, inputs: input.inputs },
      },
    });
    await scheduler.tick();
    const waiting = scheduler.inspect(schedule.id)?.occurrences[0];
    if (!waiting) throw new Error("Expected a retained workflow occurrence.");
    expect(scheduler.inspectOccurrence(waiting.id)).toMatchObject({
      state: "pending",
      detail: "budget_start_rate_exhausted",
      policyDecisionId: expect.any(String),
    });
    expect(await runner.request({ op: "list" })).toMatchObject({
      jobs: [{ id: accepted.job.id }],
    });
    expect(
      await local.control.submit({ ...input, key: "manual-first" }),
    ).toMatchObject({
      reference: accepted.reference,
      replayed: true,
    });

    const nativeSubmit = {
      op: "submit",
      submission: { ...input, key: "native-parent" },
    };
    const { job: parent } = (await owned.request(nativeSubmit)) as {
      job: { id: string };
    };
    await vi.waitFor(
      async () => {
        expect(
          await owned.request({ op: "inspect", id: parent.id }),
        ).toMatchObject({
          state: "completed",
          root_budget: { state: "closed" },
        });
      },
      { timeout: 5_000 },
    );
    await owned.request({
      op: "continue",
      id: parent.id,
      key: "rate-child",
      target: { ...input, key: "rate-child" },
      input_map: {},
    });
    const childId = await vi.waitFor(async () => {
      const { continuations } = (await owned.request({
        op: "continuations",
        id: parent.id,
      })) as {
        continuations: { child_id: string | null }[];
      };
      expect(continuations[0]?.child_id).toEqual(expect.any(String));
      return String(continuations[0]?.child_id);
    });
    await vi.waitFor(
      async () => {
        expect(
          await owned.request({ op: "result", id: childId }),
        ).toMatchObject({
          state: "blocked",
          error: { reason: "budget_start_rate_exhausted" },
        });
      },
      { timeout: 5_000 },
    );
    await stop(owned.child);
    const reopened = await start(nativeHome, settings);
    expect(await reopened.request(nativeSubmit)).toMatchObject({
      job: { id: parent.id },
      replayed: true,
    });

    await vi.waitFor(
      async () => {
        await scheduler.tick();
        expect(scheduler.inspect(schedule.id)?.occurrences).toMatchObject([
          {
            id: waiting.id,
            state: "admitted",
            ownerState: "settled",
            receipt: { state: "completed" },
          },
        ]);
      },
      { timeout: 9_000, interval: 100 },
    );
    await expect(
      local.control.submit({ ...input, key: "too-many-project-starts" }),
    ).rejects.toMatchObject({
      code: "policy_denied",
      decision: {
        reason: "budget_start_rate_exhausted",
        start_rate_budgets: expect.arrayContaining([
          {
            scope: "project",
            window_seconds: 60,
            max_starts: 3,
            started: 3,
            reserved: 0,
          },
        ]),
      },
    });
    expect(await runner.request({ op: "list" })).toMatchObject({
      jobs: [expect.any(Object), expect.any(Object)],
    });
  },
  25_000,
);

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

    const retiring = scheduler.create({
      key: "retired-before-due",
      timing: { at: 0 },
      target,
    });
    await definitions.retire({
      reference,
      reason: "Retire before dispatching the next occurrence.",
    });
    await expect
      .poll(async () => {
        await scheduler.tick();
        return scheduler.inspect(retiring.id);
      })
      .toMatchObject({
        occurrences: [{ state: "failed", detail: "definition_retired" }],
      });
    const rejected = scheduler.inspect(retiring.id)?.occurrences[0];
    expect(
      await workflows.control.lookup(`automation:${rejected?.id}`),
    ).toMatchObject({ job: null });
    expect(await workflows.control.result(key)).toMatchObject({
      result: { echo: "Scheduled" },
    });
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
  expect(resolve.mock.calls).toEqual([[reference], [reference]]);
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

test
  .skipIf(!binary || !irCli || !sentinelPython)
  .each(["Sentinel admission", "Runner handoff", "evaluation pause"])(
  "seals a workflow rejected at %s and releases the unsubmitted budget",
  async (boundary) => {
    if (!irCli) throw new Error("Configure the Workflow IR CLI.");
    const root = await scratch();
    const sentinel = await startSentinel(root);
    functionExit.push(sentinel.close);
    const definitions = openLocalWorkflowDefinitions({
      directory: root,
      scope: "suite",
      irCliPath: irCli,
    });
    const runner = await start(join(root, "runner"), {
      RUNNER_WORKFLOW_DEFINITIONS_HOME: root,
      RUNNER_WORKFLOW_DEFINITIONS_SCOPE: "suite",
    });
    const journal = new OperationJournal(root);
    close.push(
      () => definitions.close(),
      () => journal.close(),
    );
    const policy = new SentinelPolicy({
      url: sentinel.url,
      token: sentinel.client,
      project: "fixture-project",
      actor: "fixture-actor",
    });
    const { reference } = await definitions.publish({
      definitionId: "verifier",
      source: JSON.stringify(await fixture("verify")),
    });
    const recordRun = policy.reportRun.bind(policy);
    const reportRun = vi.spyOn(policy, "reportRun");
    let authorized = true;
    const retire = () =>
      definitions.retire({
        reference,
        reason: "Retire in the admission window.",
      });
    if (boundary !== "Runner handoff") {
      reportRun.mockImplementationOnce(async (...args) => {
        const accepted = await recordRun(...args);
        expect(accepted).toBe(true);
        if (boundary === "evaluation pause") authorized = false;
        else await retire();
        return accepted;
      });
    }
    const request: typeof runner.request = async (message) => {
      if (
        boundary === "Runner handoff" &&
        message.op === "submit_with_budget" &&
        message.submission.metadata["conductor.definition_ref"]
      )
        await retire();
      return runner.request(message);
    };
    const control = new WorkflowControl({
      scope: "suite",
      journal,
      route: { id: "local", request },
      definitions,
      jobBudget: { policy, heartbeatSeconds: 3 },
    });
    const inputs = await fixture("inputs");
    await expect(
      control.submit({ key, reference, inputs }, { admit: () => authorized }),
    ).rejects.toMatchObject({
      code:
        boundary === "evaluation pause"
          ? "authority_revoked"
          : "definition_retired",
    });
    const [decision] = reportRun.mock.calls[0] ?? [];
    expect(typeof decision).toEqual("string");
    expect(await policy.inspectRun(String(decision))).toMatchObject({
      status: "failed",
    });
    expect(await runner.request({ op: "list" })).toMatchObject({ jobs: [] });
    await expect(
      control.submit({
        key: "replacement",
        workflow: await fixture("verify"),
        inputs,
      }),
    ).resolves.toMatchObject({
      reference: {
        jobId: expect.any(String),
        runDecisionId: expect.any(String),
      },
    });
  },
);

test.skipIf(!binary || !irCli)(
  "recovers only an exact accepted continuation after its target revision is retired",
  async () => {
    if (!irCli) throw new Error("Configure the Workflow IR CLI.");
    const root = await scratch();
    const runner = await start(join(root, "runner"));
    const journal = new OperationJournal(root);
    const definitions = openLocalWorkflowDefinitions({
      directory: root,
      scope: "suite",
      irCliPath: irCli,
    });
    close.push(
      () => journal.close(),
      () => definitions.close(),
    );
    const workflow = await fixture("verify");
    const inputs = await fixture("inputs");
    const { reference } = await definitions.publish({
      definitionId: "report",
      source: JSON.stringify(workflow),
    });
    const droppedReply = new RunnerTransportError(
      "Injected lost registration response.",
      "runner_connection",
    );
    let allowReplay = false;
    const request = vi.fn<typeof runner.request>(async (message) => {
      if (
        message.op === "continuations" ||
        (message.op === "replay_continuation" && !allowReplay)
      )
        throw droppedReply;
      const reply = await runner.request(message);
      if (message.op === "continue") throw droppedReply;
      return reply;
    });
    const control = new WorkflowControl({
      scope: "suite",
      journal,
      route: { id: "runner", request },
      definitions,
    });
    const parent = await control.submit({ key, workflow, inputs });
    const follow = {
      key: "follow",
      target: { key: "child", reference, inputs },
    };
    await expect(control.continue(key, follow)).rejects.toThrow(droppedReply);
    const accepted = await runner.request({
      op: "continuations",
      id: parent.reference.jobId,
    });
    expect(accepted).toMatchObject({
      continuations: [{ id: expect.any(String) }],
    });

    await definitions.retire({
      reference,
      reason: "Retire before retrying the registration.",
    });
    allowReplay = true;
    const replayed = await control.continue(key, follow);
    expect(accepted).toMatchObject({
      continuations: [{ id: replayed.continuation.id }],
    });
    await expect(
      control.continue(key, { ...follow, key: "fresh" }),
    ).rejects.toMatchObject({ code: "definition_retired" });
    expect(
      request.mock.calls.filter(([message]) => message.op === "continue"),
    ).toHaveLength(1);
    expect(
      await runner.request({ op: "continuations", id: parent.reference.jobId }),
    ).toMatchObject({ continuations: [{ id: replayed.continuation.id }] });
  },
);

test.skipIf(!binary || !sentinelPython)(
  "binds a protected cancellation after a lost submit reply without permission to read the submission",
  async () => {
    if (!sentinelPython) throw new Error("Configure the Sentinel fixture.");
    const root = await scratch();
    const sentinel = await startSentinel(root);
    functionExit.push(sentinel.close);
    execFileSync(sentinelPython, [
      "-c",
      `
from sentinel import Sentinel
import sys
sentinel = Sentinel(sys.argv[1])
current = sentinel.get_policy("runner-workflow-read-lookup")
policy = current["draft"]
policy["rules"][0]["effect"] = "DENY"
draft = sentinel.save_draft(policy, expected_generation=current["draft_generation"])
sentinel.publish(policy["id"], expected_generation=draft["draft_generation"])
`,
      join(root, "sentinel.sqlite3"),
    ]);
    const runner = await start(join(root, "owner"), {
      ...effectSettings(sentinel),
      RUNNER_SENTINEL_ROUTE: "fixture-controlled-root",
      RUNNER_SENTINEL_ROOT_BUDGETS: "1",
      RUNNER_SENTINEL_WORKFLOW_CONTROLS: "1",
      RUNNER_SENTINEL_WORKFLOW_ACCESS: "1",
    });
    const journal = new OperationJournal(join(root, "operations"));
    close.push(() => journal.close());
    const dropped = new RunnerTransportError(
      "Submit reply lost",
      "runner_connection",
    );
    const control = new WorkflowControl({
      scope: "suite",
      journal,
      route: {
        id: "owner",
        request: async (request) => {
          const reply = await runner.request(request);
          if (request.op === "submit") throw dropped;
          return reply;
        },
      },
    });
    await expect(
      control.submit({
        key,
        workflow: await fixture("verify"),
        inputs: await fixture("inputs"),
        metadata: {
          note: "private workflow intent",
          stableOrder: [
            {
              "10": true,
              "2": false,
              "01": 1e-7,
              "4294967294": null,
              "4294967295": 1e-6,
              "": 3,
              𐀀: 4,
            },
          ],
        },
      }),
    ).rejects.toBe(dropped);
    const identity = { scope: "suite", kind: "workflow", key };
    const pending = journal.lookup(identity);
    expect(pending).toMatchObject({
      externalId: null,
      digest: expect.any(String),
    });
    await expect(control.lookup(key)).rejects.toMatchObject({
      code: "policy_denied",
    });

    await reviewNativeControl(sentinel, () => control.cancel(key));
    const accepted = await vi.waitFor(() => control.cancel(key), {
      timeout: 3_500,
    });
    expect(accepted.job).toMatchObject({
      state: "cancelled",
      submission: null,
      submission_binding: { key: pending?.ownerKey, digest: pending?.digest },
      result: null,
      result_payload_withheld: true,
    });
    expect(JSON.stringify(accepted)).not.toContain("private workflow intent");
    expect(journal.lookup(identity)).toMatchObject({
      externalId: accepted.reference.jobId,
    });
    await expect(control.lookup(key)).rejects.toMatchObject({
      code: "policy_denied",
    });
  },
  20_000,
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

test.skipIf(!binary)(
  "withholds legacy Runner payloads from cancel and resume receipts after binding",
  async () => {
    const root = await scratch();
    const runner = await start(join(root, "owner"));
    const journal = new OperationJournal(join(root, "operations"));
    close.push(() => journal.close());
    let mismatch = false;
    const control = new WorkflowControl({
      scope: "suite",
      journal,
      route: {
        id: "owner",
        request: async (request) => {
          if (request.op !== "cancel_key" && request.op !== "resume")
            return runner.request(request);
          const raw = (await runner.request(
            request.op === "resume"
              ? { op: "inspect", id: request.id }
              : request,
          )) as { submission: { metadata: object } };
          expect(raw.submission.metadata).toMatchObject({
            note: "private input",
          });
          return {
            ...raw,
            ...(mismatch && {
              submission: { ...raw.submission, metadata: {} },
            }),
            result: { message: "private result" },
            error: { code: "cancelled", details: "private details" },
            diagnostic: "private diagnostic",
          };
        },
      },
    });
    const submitted = await control.submit({
      key,
      workflow: await fixture("verify"),
      inputs: await fixture("inputs"),
      metadata: { note: "private input" },
    });
    const record = journal.lookup({ scope: "suite", kind: "workflow", key });
    for (const receipt of [
      await control.resume(key),
      (await control.cancel(key)).job,
    ]) {
      expect(receipt).toMatchObject({
        id: submitted.job.id,
        submission: null,
        submission_binding: { key: record?.ownerKey, digest: record?.digest },
        result: null,
        result_payload_withheld: true,
        error: { code: "cancelled" },
      });
      expect(JSON.stringify(receipt)).not.toContain("private");
    }
    mismatch = true;
    await expect(control.resume(key)).rejects.toMatchObject({
      code: "owner_conflict",
    });
  },
);

test.skipIf(!binary || !sentinelPython)(
  "cancels an exact continuation without history access after a lost reply and restart",
  async () => {
    if (!sentinelPython) throw new Error("Configure Sentinel.");
    const root = await scratch();
    const sentinel = await startSentinel(root);
    functionExit.push(sentinel.close);
    const home = join(root, "runner");
    const settings = {
      ...effectSettings(sentinel),
      RUNNER_SENTINEL_ROUTE: "fixture-controlled-root",
      RUNNER_SENTINEL_ROOT_BUDGETS: "1",
      RUNNER_SENTINEL_WORKFLOW_CONTROLS: "1",
      RUNNER_SENTINEL_WORKFLOW_ACCESS: "1",
    };
    let runner = await start(home, settings);
    const path = join(root, "operations");
    const journal = new OperationJournal(path);
    close.push(() => journal.close());
    let loseFirst = true;
    const request = vi.fn<typeof runner.request>(async (message) => {
      const reply = await runner.request(message);
      if (message.op === "continue" && loseFirst) {
        loseFirst = false;
        throw new RunnerTransportError("Reply lost", "runner_connection");
      }
      return reply;
    });
    const route = { id: "owner", request };
    const control = new WorkflowControl({ scope: "suite", journal, route });
    const workflow = await fixture("verify");
    const inputs = await fixture("inputs");
    const parent = await control.submit({ key, workflow, inputs });
    const follow = {
      key: "follow",
      target: { key: "child", workflow, inputs },
    };
    const first = await control.continue(key, follow);
    const sibling = await control.continue(key, { ...follow, key: "second" });
    const id = first.continuation.id;
    expect(request.mock.calls.map(([r]) => r.op)).toContain(
      "replay_continuation",
    );
    expect(request.mock.calls.map(([r]) => r.op)).not.toContain(
      "continuations",
    );
    await expect(control.continuations(key)).rejects.toMatchObject({
      code: "policy_denied",
    });
    const bound = {
      op: "cancel_bound_continuation",
      id,
      parent_id: parent.job.id,
      submission_key: parent.job.submission.key,
      registration_key: first.continuation.key,
    };
    for (const change of [
      { parent_id: "different" },
      { submission_key: "wrong" },
      { id: sibling.continuation.id },
      { registration_key: sibling.continuation.key },
    ]) {
      await expect(
        runner.request({ ...bound, ...change }),
      ).rejects.toMatchObject({ code: "not_found" });
    }
    await stop(runner.child);
    runner = await start(home, settings);
    const reopened = new OperationJournal(path);
    close.push(() => reopened.close());
    const restored = new WorkflowControl({
      scope: "suite",
      journal: reopened,
      route,
    });
    request.mockClear();
    expect((await restored.continue(key, follow)).continuation.id).toBe(id);
    const env = {
      CONDUCTOR_STATE_DIR: path,
      CONDUCTOR_WORKFLOW_SCOPE: "suite",
      CONDUCTOR_WORKFLOW_ROUTE: route.id,
      WORKFLOW_RUNNER_HOME: home,
      CONDUCTOR_SENTINEL_URL: sentinel.url,
      CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
      CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
      CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
      CONDUCTOR_SENTINEL_MODE: "enforce",
    };
    let client = await workflowMcp(env);
    const cancel = (continuationId: string) =>
      client.callTool({
        name: "cancel_workflow_continuation",
        arguments: { key, id: continuationId },
      });
    expect(await cancel(id)).toMatchObject({
      isError: true,
      structuredContent: { code: "policy_denied" },
    });
    const permit = (parentId: string, generation: number) =>
      execFileSync(sentinelPython, [
        "-c",
        `
from sentinel import Sentinel
import sys
service = Sentinel(sys.argv[1])
def target(parent_field, parent_id):
    return {"all": [
        {"field": parent_field, "op": "eq", "value": parent_id},
        {"field": "context.continuation_id", "op": "eq", "value": sys.argv[2]},
    ]}
emergency = {"reviewer_ids": ["fixture-reviewer"], "expires_in_seconds": 90}
policy = {"schema_version": 1, "id": "one-continuation", "operation": "workflow.cancel_continuation",
          "scope": {"type": "project", "id": "fixture-project"},
          "rules": [{"id": "one", "effect": "REQUIRE_APPROVAL", "reason": "Cancel this registration only.",
                     "independent_reviewer": True, "emergency_review": emergency,
                     "when": {"all": [target("context.parent_job_id", sys.argv[3]),
                                      {"field": "resource_id", "op": "eq", "value": sys.argv[2]}]}}]}
draft = service.save_draft(policy, expected_generation=int(sys.argv[4]))
service.publish(policy["id"], expected_generation=draft["draft_generation"])
if int(sys.argv[4]):
    sys.exit(0)
current = service.get_policy("runner-workflow-control-cancel-continuation")
native = current["draft"]
native["rules"][0].update(effect="REQUIRE_APPROVAL", independent_reviewer=True, emergency_review=emergency, when=target("context.job_id", sys.argv[5]))
draft = service.save_draft(native, expected_generation=current["draft_generation"])
service.publish(native["id"], expected_generation=draft["draft_generation"])
`,
        join(root, "sentinel.sqlite3"),
        id,
        parentId,
        String(generation),
        parent.job.id,
      ]);
    permit("different-parent", 0);
    expect(await cancel(id)).toMatchObject({
      isError: true,
      structuredContent: { code: "policy_denied" },
    });
    permit(parent.job.id, 1);
    expect(await cancel(sibling.continuation.id)).toMatchObject({
      isError: true,
      structuredContent: { code: "policy_denied" },
    });
    expect(
      await client.callTool({
        name: "list_workflow_continuations",
        arguments: { key },
      }),
    ).toMatchObject({
      isError: true,
      structuredContent: { code: "policy_denied" },
    });
    const reviewAt = async (operation: string, approvalId: string) => {
      const reviewed = await fetch(
        `${sentinel.url}/v1/approvals/${approvalId}/review`,
        {
          method: "POST",
          headers: {
            authorization: `Bearer ${sentinel.operator}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({
            resolution: "approved",
            emergency_reason: "Stop follow-up for INC-42",
          }),
        },
      );
      expect(reviewed.status).toBe(200);
      expect(await reviewed.json()).toMatchObject({ request: { operation } });
    };
    const local = await cancel(id);
    expect(local).toMatchObject({
      isError: true,
      structuredContent: {
        code: "policy_approval_required",
        approvalId: expect.any(String),
      },
    });
    const localApproval = String(local.structuredContent?.approvalId);
    await reviewAt("workflow.cancel_continuation", localApproval);
    client = await workflowMcp({
      ...env,
      CONDUCTOR_SENTINEL_APPROVAL_ID: localApproval,
      CONDUCTOR_SENTINEL_APPROVAL_OPERATION: key,
    });
    const native = await cancel(id);
    expect(native).toMatchObject({
      isError: true,
      structuredContent: {
        code: "policy_approval_required",
        details: { approval_id: expect.any(String) },
      },
    });
    const details = native.structuredContent?.details as {
      approval_id: string;
    };
    expect(details.approval_id).not.toBe(localApproval);
    await reviewAt("runner.workflow.cancel_continuation", details.approval_id);
    expect(await cancel(sibling.continuation.id)).toMatchObject({
      isError: true,
      structuredContent: { code: "policy_denied" },
    });
    const confirmed = await vi.waitFor(
      async () => {
        const response = await cancel(id);
        expect(response).toMatchObject({
          structuredContent: { id, state: "cancelled" },
        });
        return response;
      },
      { timeout: 4000 },
    );
    expect(confirmed).toMatchObject({
      structuredContent: { id, state: "cancelled" },
    });
    expect(JSON.stringify(confirmed)).not.toContain(sibling.continuation.id);
    expect(await cancel(id)).toMatchObject({
      structuredContent: { id, state: "cancelled" },
    });
    permit("different-parent", 2);
    expect(await cancel(id)).toMatchObject({
      isError: true,
      structuredContent: { code: "policy_denied" },
    });
    await stop(runner.child);
    runner = await start(home, settings);
    const cancelled = await restored.cancelContinuation(key, id);
    expect(cancelled).toMatchObject({
      id,
      parent_id: parent.job.id,
      state: "cancelled",
      child_id: null,
    });
    expect(await restored.cancelContinuation(key, id)).toEqual(cancelled);
    expect(request.mock.calls.map(([r]) => r.op)).not.toContain(
      "continuations",
    );
    expect(request.mock.calls.map(([r]) => r)).toContainEqual(bound);
    expect(
      (await restored.continue(key, { ...follow, key: "second" })).continuation
        .state,
    ).not.toBe("cancelled");
    await expect(restored.continuations(key)).rejects.toMatchObject({
      code: "policy_denied",
    });
  },
  45_000,
);

test.skipIf(!binary || !sentinelPython)(
  "separates plan control receipts from plan reads across MCP and replay",
  async () => {
    const root = await scratch();
    const sentinel = await startSentinel(root);
    functionExit.push(sentinel.close);
    const home = join(root, "runner");
    const runner = await start(home, {
      ...effectSettings(sentinel),
      RUNNER_SENTINEL_ROUTE: "fixture-controlled-root",
      RUNNER_SENTINEL_ROOT_BUDGETS: "1",
    });
    const path = join(root, "operations");
    const journal = new OperationJournal(path);
    close.push(() => journal.close());
    const route = { id: "owner", request: runner.request };
    const control = new WorkflowControl({ scope: "suite", journal, route });
    const submitted = await control.submit({
      key,
      workflow: queueBudgetWorkflow,
      inputs: {},
    });
    const id = submitted.job.id;
    const client = await workflowMcp({
      CONDUCTOR_STATE_DIR: path,
      CONDUCTOR_WORKFLOW_SCOPE: "suite",
      CONDUCTOR_WORKFLOW_ROUTE: route.id,
      WORKFLOW_RUNNER_HOME: home,
    });
    const invoke = async (name: string, args: object = {}) => {
      const result = await client.callTool({
        name,
        arguments: { key, ...args },
      });
      expect(result.isError, JSON.stringify(result)).not.toBe(true);
      expect(JSON.stringify(result)).not.toContain("private");
      return result.structuredContent;
    };
    const summary = {
      id,
      held: true,
      revision: 1,
      plan_payload_withheld: true,
    };
    expect(await invoke("hold_workflow")).toMatchObject(summary);
    const workflow = structuredClone(queueBudgetWorkflow);
    workflow.workflow.body.steps[0].inputs.value.value =
      "private amended value";
    const edit = {
      amendmentKey: "edit",
      expectedRevision: 1,
      workflow,
      authoring: { note: "private authoring" },
    };
    for (const replayed of [false, true]) {
      expect(await invoke("amend_workflow", edit)).toMatchObject({
        revision: 2,
        replayed,
        plan: { ...summary, revision: 2 },
      });
    }
    const adopted = await invoke("enable_workflow_edits", { editKey: "adopt" });
    expect(adopted).toMatchObject({ ...summary, revision: 2 });
    expect(await invoke("release_workflow")).toMatchObject({
      ...summary,
      held: false,
      revision: 2,
    });
    expect(await control.plan(key)).toMatchObject({
      id,
      workflow,
      authoring: edit.authoring,
    });
    const invalid = new WorkflowControl({
      scope: "suite",
      journal,
      route: {
        ...route,
        request: async (message) => {
          if (message.op === "amend")
            throw new RunnerError("private group", "step_locked", {
              operations: "private details",
            });
          return {
            ...summary,
            id: "wrong-job",
            status_sequence: 1,
            phase: "open",
          };
        },
      },
    });
    await expect(invalid.hold(key)).rejects.toMatchObject({
      code: "owner_conflict",
    });
    await expect(
      invalid.amend(key, { key: "other", expected_revision: 2, workflow }),
    ).rejects.toMatchObject({
      code: "step_locked",
      details: undefined,
      message: "A started step cannot be changed.",
    });
  },
  30_000,
);

test.skipIf(!binary || !sentinelPython)(
  "controls a bound continuation through unified operations without sibling history",
  async () => {
    if (!sentinelPython) throw new Error("Configure Sentinel.");
    const root = await scratch();
    const sentinel = await startSentinel(root);
    functionExit.push(sentinel.close);
    const home = join(root, "runner");
    const settings = {
      ...effectSettings(sentinel),
      RUNNER_SENTINEL_ROUTE: "fixture-controlled-root",
      RUNNER_SENTINEL_ROOT_BUDGETS: "1",
      RUNNER_SENTINEL_WORKFLOW_CONTROLS: "1",
      RUNNER_SENTINEL_WORKFLOW_ACCESS: "1",
    };
    let runner = await start(home, settings);
    const directory = join(root, "operations");
    const journal = new OperationJournal(directory);
    close.push(() => journal.close());
    const route = {
      id: "owner",
      request: vi.fn<typeof runner.request>((input) => runner.request(input)),
    };
    const control = new WorkflowControl({ scope: "suite", journal, route });
    const workflow = await fixture("verify");
    const inputs = await fixture("inputs");
    const parent = await control.submit({ key, workflow, inputs });
    const register = (name: string) =>
      control.continue(key, {
        key: name,
        target: { key: "child", workflow, inputs },
      });
    const retained = await register("follow");
    const sibling = await register("other");
    const continuation = retained.continuation;
    const env = {
      CONDUCTOR_STATE_DIR: directory,
      CONDUCTOR_WORKFLOW_SCOPE: "suite",
      CONDUCTOR_WORKFLOW_ROUTE: route.id,
      WORKFLOW_RUNNER_HOME: home,
      CONDUCTOR_OPERATIONS_SCOPE: "fixture-operations",
      CONDUCTOR_MCP_GROUPS: "operations",
      CONDUCTOR_MCP_OPERATION_CONTROLS: "1",
      CONDUCTOR_SENTINEL_OPERATION_ACCESS: "1",
      CONDUCTOR_SENTINEL_URL: sentinel.url,
      CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
      CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
      CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
      CONDUCTOR_SENTINEL_MODE: "enforce",
    };
    const client = await workflowMcp(env, "orchestration");
    const invoke = (name: string, args: Record<string, unknown>) =>
      client.callTool({ name, arguments: args });
    const list = await invoke("list_operations", { kind: "workflow" });
    const views = (list.structuredContent?.operations ?? []) as {
      id: string;
      externalId: string;
      revision: number;
      canCancel: boolean;
    }[];
    const selected = views.find((v) => v.externalId === continuation.id);
    const other = views.find((v) => v.externalId === sibling.continuation.id);
    if (!selected || !other)
      throw new Error("The operation list is missing a continuation binding.");
    expect(selected.canCancel).toBe(true);
    const id = selected.id;
    const input = {
      id,
      key: "cancel-follow",
      expectedRevision: selected.revision,
    };
    const cancel = () => invoke("cancel_operation", input);
    expect(await cancel()).toMatchObject({
      isError: true,
      structuredContent: { code: "policy_denied" },
    });
    await expect(
      control.cancelRetainedContinuation(
        retained.operationId,
        sibling.continuation.id,
      ),
    ).rejects.toMatchObject({ code: "owner_conflict" });
    const database = join(root, "sentinel.sqlite3");
    execFileSync(sentinelPython, [
      "-c",
      `
from sentinel import Sentinel
import sys
service = Sentinel(sys.argv[1])
def allow(operation, resource, field, value):
    policy = {"schema_version": 1, "id": "exact-" + operation.replace(".", "-"), "operation": operation,
              "scope": {"type": "project", "id": "fixture-project"},
              "rules": [{"id": "exact", "effect": "ALLOW", "reason": "Only the designated registration.",
                         "when": {"all": [
                            {"field": "resource_id", "op": "eq", "value": resource},
                            {"field": field, "op": "eq", "value": value}]}}]}
    draft = service.save_draft(policy)
    service.publish(policy["id"], expected_generation=draft["draft_generation"])
for action in ("cancel", "inspect", "result", "controls"):
    allow("operations." + action, sys.argv[2], "context.owner_kind", "runner_continuation")
allow("workflow.cancel_continuation", sys.argv[3], "context.parent_job_id", sys.argv[4])
current = service.get_policy("runner-workflow-control-cancel-continuation")
native = current["draft"]
native["rules"][0].update(effect="REQUIRE_APPROVAL", independent_reviewer=True)
draft = service.save_draft(native, expected_generation=current["draft_generation"])
service.publish(native["id"], expected_generation=draft["draft_generation"])
`,
      database,
      id,
      continuation.id,
      parent.job.id,
    ]);
    expect(
      await invoke("cancel_operation", { ...input, id: other.id }),
    ).toMatchObject({
      isError: true,
      structuredContent: { code: "policy_denied" },
    });
    const pending = await cancel();
    expect(pending).toMatchObject({
      structuredContent: {
        receipt: { state: "uncertain", code: "policy_approval_required" },
        approvalId: expect.any(String),
        operation: {
          availability: { state: "unavailable", code: "policy_denied" },
        },
      },
    });
    const approval = pending.structuredContent?.approvalId;
    const response = await fetch(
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
    expect(response.status).toBe(200);
    await stop(runner.child);
    runner = await start(home, settings);
    const cli = fileURLToPath(
      new URL(
        "../packages/orchestration/operation-management/dist/cli.js",
        import.meta.url,
      ),
    );
    const retried = JSON.parse(
      execFileSync(process.execPath, [cli, "cancel"], {
        env: { ...process.env, ...env },
        input: JSON.stringify(input),
        encoding: "utf8",
        timeout: 15000,
      }),
    );
    expect(retried).toMatchObject({
      receipt: { state: "acknowledged" },
      operation: {
        availability: { state: "unavailable", code: "policy_denied" },
      },
    });
    expect(await cancel()).toMatchObject({
      structuredContent: { receipt: retried.receipt },
    });
    expect(await invoke("list_operation_controls", { id })).toMatchObject({
      structuredContent: {
        controls: [{ key: input.key, receipt: retried.receipt }],
      },
    });
    execFileSync(sentinelPython, [
      "-c",
      `
from sentinel import Sentinel
import sys
service = Sentinel(sys.argv[1])
policy = {"schema_version": 1, "id": "read-one", "operation": "runner.workflow.continuation",
          "scope": {"type": "project", "id": "fixture-project"},
          "rules": [{"id": "single", "effect": "REQUIRE_APPROVAL", "independent_reviewer": True, "reason": "Inspect just this registration.",
                     "when": {"all": [
                        {"field": "resource_id", "op": "eq", "value": sys.argv[2]},
                        {"field": "context.query.parent_job_id", "op": "eq", "value": sys.argv[3]},
                        {"field": "context.query.registration_key_digest", "op": "exists"},
                        {"field": "context.query.submission_key_digest", "op": "exists"},
                        {"field": "context.page_digest", "op": "exists"}]}}]}
draft = service.save_draft(policy)
service.publish(policy["id"], expected_generation=draft["draft_generation"])
`,
      database,
      continuation.id,
      parent.job.id,
    ]);
    const review = await invoke("inspect_operation", { id });
    expect(review).toMatchObject({
      structuredContent: {
        availability: {
          state: "unavailable",
          code: "policy_approval_required",
          approvalId: expect.any(String),
        },
      },
    });
    const readApproval = (
      review.structuredContent?.availability as
        | { approvalId: string }
        | undefined
    )?.approvalId;
    if (!readApproval) throw new Error("Expected the exact read review.");
    expect(readApproval).not.toBe(approval);
    const page = await invoke("list_operations", { kind: "workflow" });
    expect(page.isError).not.toBe(true);
    expect(JSON.stringify(page)).not.toContain(readApproval);
    const reviewUrl = `${sentinel.url}/v1/approvals/${readApproval}`;
    const headers = { authorization: `Bearer ${sentinel.operator}` };
    const evidence = await (await fetch(reviewUrl, { headers })).json();
    expect(evidence.request).toMatchObject({
      operation: "runner.workflow.continuation",
      resource_id: continuation.id,
      parameters: {
        read: {
          query: {
            parent_job_id: parent.job.id,
            registration_key_digest: expect.any(String),
            submission_key_digest: expect.any(String),
          },
          page_digest: expect.any(String),
        },
      },
    });
    expect(JSON.stringify(evidence.request)).not.toContain(continuation.key);
    expect(JSON.stringify(evidence.request)).not.toContain(
      parent.job.submission.key,
    );
    const release = await fetch(`${reviewUrl}/review`, {
      headers: { ...headers, "content-type": "application/json" },
      method: "POST",
      body: JSON.stringify({ resolution: "approved" }),
    });
    expect(release.status).toBe(200);
    const result = await vi.waitUntil(
      async () => {
        const reply = await invoke("get_operation_result", { id });
        if (reply.structuredContent?.result !== null) return reply;
        expect(reply).toMatchObject({
          structuredContent: {
            operation: {
              availability: {
                code: "policy_approval_required",
                approvalId: readApproval,
              },
            },
          },
        });
        return false;
      },
      { timeout: 4000 },
    );
    expect(result).toMatchObject({
      structuredContent: {
        operation: { id, phase: "cancelled", canCancel: false, settled: true },
        result: {
          id: continuation.id,
          parent_id: parent.job.id,
          state: "cancelled",
          child_id: null,
        },
      },
    });
    expect(JSON.stringify(result)).not.toContain(sibling.continuation.id);
    route.request.mockClear();
    await expect(
      control.inspectRetainedContinuation(sibling.operationId),
    ).rejects.toMatchObject({ code: "policy_denied" });
    expect(route.request.mock.calls.map(([message]) => message.op)).toEqual([
      "health",
      "inspect_bound_continuation",
    ]);
    const query = {
      op: "inspect_bound_continuation",
      id: continuation.id,
      parent_id: parent.job.id,
      registration_key: continuation.key,
      submission_key: parent.job.submission.key,
    };
    // A mismatched binding needs a different review even to release the not-found response.
    const changed = [
      { ...query, registration_key: sibling.continuation.key },
      { ...query, submission_key: "different" },
    ];
    for (const request of changed)
      await reviewNativeControl(sentinel, () => runner.request(request));
    await vi.waitFor(
      async () => {
        for (const request of changed)
          await expect(runner.request(request)).rejects.toMatchObject({
            code: "not_found",
          });
      },
      { timeout: 4000 },
    );
    await expect(control.continuations(key)).rejects.toMatchObject({
      code: "policy_denied",
    });
    expect((await register("other")).continuation.state).not.toBe("cancelled");
  },
  60000,
);

test.skipIf(!binary || !sentinelPython)(
  "checks managed continuation resources against parent and destination across restart",
  async () => {
    if (!sentinelPython) throw new Error("Configure Sentinel");
    const root = await scratch();
    const sentinel = await startSentinel(root);
    functionExit.push(sentinel.close);
    const socket = join(root, "effects.sock");
    const started: unknown[] = [];
    await effectOwner(socket, ({ op, args }) => {
      if (op === "start") started.push(args);
      return {
        ok: true,
        data:
          op === "start"
            ? { state: "running" }
            : op === "inspect"
              ? { state: "completed", result: { report: "done" } }
              : {
                  acknowledged: true,
                  ...workflowStopReceipt(op, args),
                },
      };
    });
    const home = join(root, "runner");
    const launch = () =>
      start(
        home,
        {
          ...effectSettings(sentinel),
          RUNNER_SENTINEL_SCOPE: "workspace:budget-restart",
        },
        ["--suite-socket", socket],
      );
    let runner = await launch();
    const journal = new OperationJournal(join(root, "operations"));
    close.push(() => journal.close());
    const control = new WorkflowControl({
      scope: "workspace:budget-restart",
      journal,
      route: {
        id: "native-effect-test",
        request: (request) => runner.request(request),
      },
    });
    const target = {
      kind: "managed",
      store: join(root, "private-library"),
      publisher_id: "local",
      revision: `sha256:${"1".repeat(64)}`,
    };
    const selection = {
      schema: "agent-manager/resource-request-2",
      inherit_profile: false,
      instructions: {
        mode: "replace",
        required: true,
        target: { ...target, package_id: "review", prompt: "audit" },
        inputs: { label: "private-input" },
      },
      skills: {
        add: [{ target: { ...target, skill_id: "audit" }, required: true }],
      },
      mcp: {
        add: [{ target: { ...target, server_id: "reports" }, required: true }],
      },
    };
    const workflow = (resources: unknown) => ({
      format: "aixand.chat-workflow",
      version: 2,
      name: "Scoped continuation",
      profile: "work",
      project_id: "00000000-0000-4000-8000-000000000020",
      origin_chat_id: "00000000-0000-4000-8000-000000000010",
      resource_capture: "workflow",
      steps: [
        {
          id: "review",
          title: "Review",
          instruction: "Review this.",
          profile_requirements: resources,
        },
      ],
      delivery_step: "review",
    });
    for (const kind of ["skills", "mcp"]) {
      await expect(
        control.submit({
          key: `implicit-${kind}`,
          workflow: workflow({
            ...selection,
            [kind]: { inherit: true, add: [] },
          }),
        }),
      ).rejects.toThrow(/immutable resources/);
    }
    expect(started).toHaveLength(0);
    const key = "grant-parent";
    await control.submit({ key, workflow: workflow(selection) });
    await vi.waitFor(
      async () =>
        expect(await control.result(key)).toMatchObject({ state: "completed" }),
      { timeout: 8000 },
    );
    const subset = { ...selection, mcp: { add: [] } };
    const register = (name: string, selected: unknown) =>
      control.continue(key, {
        key: name,
        target: { key: name, workflow: workflow(selected) },
      });
    const check = (id: string, state: string) =>
      vi.waitFor(
        async () => {
          const record = (await control.continuations(key)).continuations.find(
            (row) => row.id === id,
          );
          expect(record).toMatchObject({ state });
          return record;
        },
        { timeout: 8000 },
      );
    const blocked = async (name: string, selected: unknown, code: string) => {
      const { continuation } = await register(name, selected);
      expect(await check(continuation.id, "blocked")).toMatchObject({
        child_id: null,
        error: { code },
      });
    };
    await blocked("ungranted", subset, "policy_denied");
    await blocked(
      "changed-input",
      {
        ...subset,
        instructions: { ...subset.instructions, inputs: { label: "other" } },
      },
      "resource_scope",
    );
    await blocked(
      "changed-revision",
      {
        ...subset,
        skills: {
          add: [
            {
              required: true,
              target: {
                ...target,
                skill_id: "audit",
                revision: `sha256:${"2".repeat(64)}`,
              },
            },
          ],
        },
      },
      "resource_scope",
    );
    const policy = (revoke = false) =>
      promisify(execFile)(sentinelPython, [
        "-c",
        `
import sys
from sentinel import Sentinel
s=Sentinel(sys.argv[1])
for op in ("runner.continuation.share","runner.continuation.admit"):
    name="managed-"+op.split(".")[-1]
    if sys.argv[2]=="true" and op.endswith("admit"): continue
    rules=[dict(id="review",effect="DENY" if sys.argv[2]=="true" else "REQUIRE_APPROVAL",
                reason="Review exact resources.",when=dict(field="context.continuation_resources",op="exists"))]
    if sys.argv[2]=="false": rules[0]["independent_reviewer"]=True
    if op.endswith("admit"):
        rules.append(dict(id="no-mcp",effect="DENY",reason="No inherited servers at this destination.",
                          when=dict(field="context.continuation_resources.mcp_count",op="gt",value=0)))
    saved=s.save_draft(dict(schema_version=1,id=name,operation=op,scope=dict(type="project",id="fixture-project"),
                            rules=rules),expected_generation=s.get_policy(name)["draft_generation"] if sys.argv[2]=="true" else 0)
    s.publish(name,expected_generation=saved["draft_generation"])
`,
        join(root, "sentinel.sqlite3"),
        String(revoke),
      ]);
    await policy();
    const reviewed = new Set<string>();
    const review = async (operation: string, id: string) => {
      const approval = await vi.waitFor(
        async () => {
          const events = (await control.events(key)).events;
          const event = events
            .filter((e) => e.kind === "policy_approval_required")
            .map((e) => e.data as { operation: string; approval_id: string })
            .find(
              (row) =>
                row.operation === operation && !reviewed.has(row.approval_id),
            );
          if (!event)
            throw new Error(
              JSON.stringify(
                (await control.continuations(key)).continuations.find(
                  (row) => row.id === id,
                ),
              ),
            );
          return event.approval_id;
        },
        { timeout: 8000 },
      );
      reviewed.add(approval);
      const headers = {
        authorization: `Bearer ${sentinel.operator}`,
        "content-type": "application/json",
      };
      const url = `${sentinel.url}/v1/approvals/${approval}`;
      const body = await (await fetch(url, { headers })).json();
      expect(JSON.stringify(body)).not.toContain("private-");
      expect(body.request.context).toMatchObject({
        continuation_id: id,
        continuation_resources: {
          instruction_count: 1,
          skill_count: 1,
          stage_count: 1,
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
      return body.request.context.continuation_resources;
    };
    const share = "runner.continuation.share";
    const admit = "runner.continuation.admit";
    const withheld = (await register("no-servers", selection)).continuation.id;
    await review(share, withheld);
    expect(await check(withheld, "blocked")).toMatchObject({
      error: { code: "policy_denied" },
    });
    const id = (await register("accepted", subset)).continuation.id;
    const shared = await review(share, id);
    await stop(runner.child);
    runner = await launch();
    expect(await review(admit, id)).toEqual(shared);
    const child = await check(id, "submitted");
    await vi.waitFor(
      async () =>
        expect(
          await runner.request({ op: "inspect", id: child?.child_id }),
        ).toMatchObject({ state: "completed" }),
      { timeout: 8000 },
    );
    expect((await register("accepted", subset)).continuation.id).toEqual(id);
    expect(started).toHaveLength(2);
    expect(started[1]).toMatchObject({
      step: { profile_requirements: subset },
    });
    const receipts = (await control.events(key)).events.filter(
      (row) => row.kind === "continuation_submitted",
    );
    expect(receipts).toMatchObject([
      {
        data: {
          id,
          policy_decision_id: expect.any(String),
          resource_grant_decision_id: expect.any(String),
          continuation_resources: shared,
        },
      },
    ]);
    const revoked = (await register("revoked", subset)).continuation.id;
    await review(share, revoked);
    await vi.waitFor(
      async () =>
        expect(
          (await control.events(key)).events.filter(
            (row) => row.kind === "policy_approval_required",
          ),
        ).toHaveLength(5),
      { timeout: 8000 },
    );
    await policy(true);
    expect(await check(revoked, "blocked")).toMatchObject({
      child_id: null,
      error: { code: "policy_denied" },
    });
    expect(started).toHaveLength(2);
  },
  60000,
);

test.skipIf(!binary || !sentinelPython).each(["conductor", "runner"])(
  "preserves %s workflow receipts after project history compaction",
  async (owner) => {
    if (!sentinelPython) throw new Error("Configure Sentinel.");
    const root = await scratch();
    const sentinel = await startSentinel(root, 100, { jobLimit: 1 });
    functionExit.push(sentinel.close);
    const runner = await start(
      join(root, "runner"),
      owner === "runner"
        ? { ...effectSettings(sentinel), RUNNER_SENTINEL_ROOT_BUDGETS: "1" }
        : {},
    );
    const project = "fixture-project";
    const policy = new SentinelPolicy({
      url: sentinel.url,
      project,
      token: sentinel.client,
      actor: "fixture-actor",
    });
    const journal = new OperationJournal(join(root, "operations"));
    close.push(() => journal.close());
    const control = new WorkflowControl({
      scope: "suite",
      journal,
      route: { id: "native-effect-test", request: runner.request },
      jobBudget: { policy, heartbeatSeconds: 3 },
    });
    const submission = reviewedSubmission();
    const { job } = await control.submit(submission);
    const settled = await vi.waitFor(
      async () => {
        await control.reconcileJobBudgets();
        const record = await control.lookup(submission.key);
        expect(record?.job).toMatchObject({ id: job.id, state: "completed" });
        const decision = record?.reference.runDecisionId;
        if (!decision) throw new Error("Missing workflow decision.");
        const run = await policy.inspectRun(decision);
        if (run?.status !== "succeeded") throw new Error("Not settled.");
        return { decision, sequence: run.last_sequence };
      },
      { timeout: 15_000 },
    );
    const meter = async (input: number) => {
      const response = await fetch(`${sentinel.url}/v1/token-usage`, {
        method: "POST",
        headers: {
          authorization: `Bearer ${sentinel.meter}`,
          "content-type": "application/json",
        },
        body: JSON.stringify({
          schema_version: 1,
          decision_id: settled.decision,
          receipt_id: "private-metered-run",
          input_tokens: input,
          output_tokens: 2,
        }),
      });
      return { status: response.status, receipt: await response.json() };
    };
    const original = await meter(11);
    expect(original.status).toBe(200);
    // Advance only the disposable local maintenance process by three days.
    const maintain = (...args: string[]) =>
      JSON.parse(
        execFileSync(
          sentinelPython,
          [
            "-c",
            `from datetime import UTC, datetime, timedelta
from sentinel import clock_bounds, cli
future = datetime.now(UTC) + timedelta(days=3)
clock_bounds._utc = lambda: future
raise SystemExit(cli.main())`,
            "--db",
            join(root, "sentinel.sqlite3"),
            "retention",
            args[0],
            project,
            "--operator",
            "fixture-admin",
            ...args.slice(1),
          ],
          { encoding: "utf8" },
        ),
      );
    maintain(
      "set",
      "--usage-days",
      "1",
      "--events-days",
      "1",
      "--decisions-days",
      "1",
    );
    const plan = maintain("compact");
    expect(plan.counts).toMatchObject({ usage: 1, events: settled.sequence });
    expect(maintain("compact", "--confirm", plan.sha256)).toMatchObject({
      applied: true,
      sha256: plan.sha256,
    });
    expect(maintain("compact").counts).toMatchObject({ usage: 0, events: 0 });
    expect(
      await policy.reportRun(settled.decision, "succeeded", settled.sequence),
    ).toBe(true);
    expect(
      await policy.reportRun(settled.decision, "failed", settled.sequence),
    ).toBe(false);
    expect(await meter(11)).toEqual(original);
    expect((await meter(12)).status).toBe(409);
    expect((await control.submit(submission)).job.id).toBe(job.id);
    expect(await runner.request({ op: "list" })).toMatchObject({
      jobs: [{ id: job.id }],
    });
    expect(await policy.inspectRun(settled.decision)).toMatchObject({
      status: "succeeded",
    });
  },
  60_000,
);

test.skipIf(!binary || !sentinelPython)(
  "separates project duties for publishing a workflow policy and releasing a stopped job",
  async () => {
    if (!sentinelPython) throw new Error("Configure the Sentinel fixture.");
    const root = await scratch();
    const marker = join(root, "advance");
    const sentinel = await startSentinel(root, undefined, {
      jobLimit: 1,
      clock: {
        before: "2030-01-01T00:00:00+00:00",
        after: "2030-01-01T00:01:00+00:00",
        marker,
      },
    });
    functionExit.push(sentinel.close);
    const project = "fixture-project";
    const tokens = JSON.parse(
      execFileSync(
        sentinelPython,
        [
          "-c",
          `import json, sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
project = "fixture-project"
roles = {"authors":["author"],"publishers":["publisher"],
         "reviewers":["fixture-reviewer"],"reconcilers":["reconciler"]}
s.set_project_duties(project, roles, expected_revision=0, reason="Separate workflow duties")
print(json.dumps({actor: s.issue_credential(project, actor, role)["token"]
                  for actor,role in (("author","client"),("publisher","client"),("reconciler","operator"))}))`,
          join(root, "sentinel.sqlite3"),
        ],
        { encoding: "utf8" },
      ),
    );
    const post = async (
      path: string,
      token: string,
      body: object,
      status = 200,
    ) => {
      const reply = await fetch(`${sentinel.url}/v1/${path}`, {
        method: "POST",
        headers: {
          authorization: `Bearer ${token}`,
          "content-type": "application/json",
        },
        body: JSON.stringify(body),
      });
      const result = await reply.json();
      expect(reply.status, JSON.stringify(result)).toBe(status);
      return result;
    };
    const review = (id: string, token = sentinel.operator, status = 200) =>
      post(`approvals/${id}/review`, token, { resolution: "approved" }, status);
    const draft = {
      expected_generation: 0,
      policy: {
        id: "restrict-key",
        schema_version: 1,
        scope: { type: "project", id: project },
        operation: "job.run",
        rules: [
          {
            id: "blocked",
            effect: "DENY",
            reason: "Stop a retired workload",
            guard: {
              field: "context.conductor_operation",
              op: "eq",
              value: "workflow.submit",
            },
            when: { field: "resource_id", op: "eq", value: "retired" },
          },
        ],
      },
    };
    await post("policy-drafts", sentinel.client, draft, 403);
    await post("policy-drafts", tokens.author, draft);
    const proposal = await post("policy-changes", tokens.publisher, {
      policy_id: draft.policy.id,
      change_key: "review-key",
      reason: "Block the retired workflow",
      expected_generation: 1,
      expected_active_revision: null,
      cases: [
        {
          id: "retired",
          request: {
            schema_version: 1,
            operation: "job.run",
            actor_id: "fixture-actor",
            resource_id: "retired",
            context: { conductor_operation: "workflow.submit" },
          },
          expected_effect: "DENY",
        },
      ],
    });
    expect(proposal.author_id).toBe("author");
    await review(proposal.approval_id, tokens.reconciler, 403);
    await review(proposal.approval_id);
    await post(`policy-changes/${proposal.id}/apply`, tokens.publisher, {});
    const runner = await start(join(root, "runner"));
    const journal = new OperationJournal(join(root, "journal"));
    close.push(() => journal.close());
    const policy = new SentinelPolicy({
      url: sentinel.url,
      token: sentinel.client,
      project,
      actor: "fixture-actor",
    });
    const control = new WorkflowControl({
      scope: "suite",
      journal,
      policy,
      route: { id: "native-effect-test", request: runner.request },
      jobBudget: { policy, heartbeatSeconds: 5 },
    });
    const submission = reviewedSubmission();
    await expect(
      control.submit({ ...submission, key: "retired" }),
    ).rejects.toMatchObject({
      code: "policy_denied",
      decision: { reason: "deny_rule_matched" },
    });
    // Drop a terminal report while leaving the owner and its receipt intact.
    const report = policy.reportRun.bind(policy);
    const interrupted = vi
      .spyOn(policy, "reportRun")
      .mockImplementation((...args) =>
        args[1] === "succeeded" ? Promise.resolve(false) : report(...args),
      );
    const accepted = await control.submit(submission);
    const decision = accepted.reference.runDecisionId;
    if (!decision) throw new Error("Missing workflow budget decision");
    await vi.waitFor(
      async () => {
        const record = await control.lookup(submission.key);
        expect(record?.job).toMatchObject({
          id: accepted.job.id,
          state: "completed",
        });
        expect(
          interrupted.mock.calls.some(([, kind]) => kind === "succeeded"),
        ).toBe(true);
      },
      { timeout: 10000 },
    );
    const run = await policy.inspectRun(decision);
    expect(run?.status).toBe("running");
    const confirmation = {
      decision_id: decision,
      last_sequence: run?.last_sequence,
      stopped_evidence: accepted.job.id,
      reason: "Verified the terminal receipt on Runner",
    };
    const reconcile = (body: object, status = 200) =>
      post("job-reconciliations", tokens.reconciler, body, status);
    await reconcile(confirmation, 409);
    await writeFile(marker, "advance");
    const pending = await reconcile(confirmation);
    expect(pending.status).toBe("pending");
    await review(pending.approval_id, tokens.reconciler, 403);
    await review(pending.approval_id);
    await expect(
      control.submit({ ...submission, key: "capacity-held" }),
    ).rejects.toMatchObject({
      decision: { reason: "budget_concurrency_exhausted" },
    });
    const exact = { ...confirmation, approval_id: pending.approval_id };
    await reconcile({ ...exact, stopped_evidence: "other-job" }, 409);
    const receipt = await reconcile(exact);
    expect(receipt).toMatchObject({
      status: "reconciled",
      reconciled_by: "reconciler",
      reviewed_by: "fixture-reviewer",
    });
    expect(await reconcile(exact)).toEqual(receipt);
    interrupted.mockRestore();
    expect((await policy.inspectRun(decision))?.status).toBe("reconciled");
    await control.reconcileJobBudgets();
    const next = await control.submit({
      ...submission,
      key: "capacity-released",
    });
    expect(next.job.id).not.toBe(accepted.job.id);
    const nextDecision = next.reference.runDecisionId;
    if (!nextDecision) throw new Error("Missing next budget decision");
    await vi.waitFor(
      async () => {
        await control.reconcileJobBudgets();
        expect((await policy.inspectRun(nextDecision))?.status).toBe(
          "succeeded",
        );
      },
      { timeout: 10000 },
    );
  },
  40_000,
);

test.skipIf(!binary || !sentinelPython).each([false, true])(
  "publishes only a reviewed, settled Runner artifact and never overwrites it (classified %s)",
  async (classified) => {
    if (!sentinelPython) throw new Error("Configure Sentinel.");
    const root = await scratch();
    const sentinel = await startSentinel(root, undefined, { jobLimit: 2 });
    functionExit.push(sentinel.close);
    const scope = "workspace:release";
    const project = "fixture-project";
    const actor = "fixture-actor";
    const route = "runner";
    const directory = join(root, "state");
    const home = join(root, "runner");
    const runner = await start(home);
    const policy = new SentinelPolicy({
      url: sentinel.url,
      token: sentinel.client,
      project,
      actor,
    });
    const host = openLocalWorkflowControl({
      directory,
      scope,
      route: { id: route, socket: runner.socket },
      jobBudget: { policy, heartbeatSeconds: 3 },
    });
    close.unshift(host.close);
    const workflow = structuredClone(queueBudgetWorkflow);
    workflow.workflow.outputs = {
      result: {
        type: { kind: "json" },
        value: { kind: "ref", source: "step", step: "step", output: "value" },
      },
    };
    const key = "private-build-key";
    const { reference, job } = await host.control.submit({
      key,
      workflow,
      inputs: {},
    });
    const attemptId = await vi.waitFor(
      async () => {
        const current = await host.control.lookup(key);
        expect(current?.job?.state).toBe("completed");
        expect(current?.job?.result).toEqual({ result: "ran" });
        expect(current?.reference.runDecisionId).toBeTruthy();
        expect(
          (await policy.inspectRun(current?.reference.runDecisionId ?? ""))
            ?.status,
        ).toBe("succeeded");
        return current?.job?.attempt_id;
      },
      { timeout: 10000 },
    );
    const content = JSON.stringify({ result: "ran" });
    const query = {
      key,
      operationId: reference.operationId,
      jobId: job.id,
      attemptId,
      contentDigest: createHash("sha256").update(content).digest("hex"),
    };
    const classification = {
      label: "internal",
      jobId: job.id,
      attemptId,
      contentDigest: query.contentDigest,
    };
    const config = {
      ...(classified && { classification }),
      directory: join(root, "release"),
      scope,
      project,
      route,
      destination: "reports",
      fields: { result: ["ran"] },
    };
    const file = "workflow-artifacts.sqlite3";
    const output = join(config.directory, file);
    // Provision a private destination with the same access checks as other local stores.
    openPrivateDatabase(config.directory, "bootstrap.sqlite3").close();
    const cli = fileURLToPath(
      new URL(
        "../packages/orchestration/operation-management/dist/cli.js",
        import.meta.url,
      ),
    );
    const execute = promisify(execFile);
    const run = async (
      approvalId = "",
      overrides = {},
      settings = {},
      env = {},
      command = "publish-result",
    ) => {
      const child = execute(process.execPath, [cli, command], {
        env: {
          ...process.env,
          CONDUCTOR_WORKFLOW_STATE_DIR: directory,
          WORKFLOW_RUNNER_HOME: home,
          CONDUCTOR_WORKFLOW_SCOPE: scope,
          CONDUCTOR_WORKFLOW_ROUTE: route,
          CONDUCTOR_WORKFLOW_ARTIFACT: JSON.stringify({
            ...config,
            ...settings,
          }),
          CONDUCTOR_SENTINEL_URL: sentinel.url,
          CONDUCTOR_SENTINEL_ACTOR: actor,
          CONDUCTOR_SENTINEL_PROJECT: project,
          CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
          CONDUCTOR_SENTINEL_MODE: "enforce",
          ...(approvalId && {
            CONDUCTOR_SENTINEL_APPROVAL_OPERATION: `${command === "delete-result" ? "delete-artifact" : "artifact"}:${reference.operationId}`,
            CONDUCTOR_SENTINEL_APPROVAL_ID: approvalId,
          }),
          ...env,
        },
        timeout: 15000,
      });
      child.child.stdin?.end(JSON.stringify({ ...query, ...overrides }));
      return JSON.parse((await child).stdout);
    };
    const refusal = async (result: ReturnType<typeof run>, code: string) => {
      const response = await result.catch((error) => error);
      expect(response.stdout).toBe("");
      const error = JSON.parse(response.stderr);
      expect(error.code).toBe(code);
      return error;
    };
    await refusal(
      run("", {}, {}, { CONDUCTOR_SENTINEL_MODE: "observe" }),
      "configuration",
    );
    await refusal(run("", { directory: root }), "validation");
    await refusal(
      run("", { attemptId: `ATT-${randomUUID()}` }),
      "source_changed",
    );
    await refusal(
      run("", { contentDigest: "0".repeat(64) }),
      "digest_mismatch",
    );
    await refusal(run("", {}, { scope: "elsewhere" }), "configuration");
    await refusal(
      run("", {}, { fields: { result: "integer" } }),
      "content_rejected",
    );
    await refusal(
      run("", {}, { fields: { other: ["ran"] } }),
      "content_rejected",
    );
    await refusal(run(""), "policy_denied");
    execFileSync(sentinelPython, [
      "-c",
      `from sentinel import Sentinel
from importlib.resources import files
import json,sys
s=Sentinel(sys.argv[1])
if sys.argv[2]:
    grant=json.loads(files("sentinel").joinpath("examples/workflow-artifact-classified.json").read_text())
    grant["scope"]["id"]="fixture-project"
    fields=grant["rules"][1]["when"]["not"]["all"]
    fields[0]["value"]="fixture-actor"
    fields[-1]["value"]=sys.argv[2]
    draft=s.save_draft(grant)
    s.publish(grant["id"],expected_generation=draft["draft_generation"])
policy=json.loads(files("sentinel").joinpath("examples/workflow-artifact.json").read_text())
policy["scope"]["id"]="fixture-project"
policy["rules"][0]["when"]["all"][0]["value"]="fixture-actor"
draft=s.save_draft(policy)
s.publish(policy["id"],expected_generation=draft["draft_generation"])
policy=json.loads(files("sentinel").joinpath("examples/workflow-artifact-delete.json").read_text())
policy["scope"]["id"]="fixture-project"
policy["rules"][0]["when"]["all"][0]["value"]="fixture-actor"
draft=s.save_draft(policy)
s.publish(policy["id"],expected_generation=draft["draft_generation"])`,
      join(root, "sentinel.sqlite3"),
      classified
        ? canonicalDigest([await realpath(config.directory), file])
        : "",
    ]);
    if (classified) {
      await refusal(run("", { classification }), "validation");
      await refusal(
        run("", {}, { classification: undefined }),
        "policy_denied",
      );
      await refusal(
        run(
          "",
          {},
          { classification: { ...classification, label: "restricted" } },
        ),
        "policy_denied",
      );
      await refusal(run("", {}, { directory }), "policy_denied");
      for (const changed of [
        { jobId: `JOB-${randomUUID()}` },
        { attemptId: `ATT-${randomUUID()}` },
        { contentDigest: "a".repeat(64) },
      ]) {
        await refusal(
          run("", {}, { classification: { ...classification, ...changed } }),
          "classification_mismatch",
        );
      }
    }
    const { approvalId } = await refusal(run(), "policy_approval_required");
    const url = `${sentinel.url}/v1/approvals/${approvalId}`;
    const headers = {
      authorization: `Bearer ${sentinel.operator}`,
      "content-type": "application/json",
    };
    const review = await (await fetch(url, { headers })).json();
    expect(review.request.context.workflow_artifact.classification).toBe(
      classified ? "internal" : undefined,
    );
    expect(review.request.context.workflow_artifact).toMatchObject({
      operation_id: query.operationId,
      attempt_id: attemptId,
      content_digest: query.contentDigest,
      destination: "reports",
      checks_digest: canonicalDigest(config.fields),
    });
    expect(JSON.stringify(review)).not.toContain(key);
    expect(JSON.stringify(review)).not.toContain('"ran"');
    expect(
      (
        await fetch(`${url}/review`, {
          method: "POST",
          headers,
          body: JSON.stringify({ resolution: "approved" }),
        })
      ).status,
    ).toBe(200);
    if (classified) {
      await refusal(
        run(approvalId, {}, { classification: undefined }),
        "policy_denied",
      );
      await refusal(
        run(
          approvalId,
          {},
          { classification: { ...classification, label: "restricted" } },
        ),
        "policy_denied",
      );
    }
    await refusal(run(approvalId, {}, { directory }), "policy_denied");
    await refusal(
      run(approvalId, {}, { fields: { result: ["ran", "other"] } }),
      "policy_denied",
    );
    await expect(readFile(output)).rejects.toMatchObject({ code: "ENOENT" });
    const results = await Promise.all([run(approvalId), run(approvalId)]);
    expect(results.map((item) => item.replayed).sort()).toEqual([false, true]);
    expect(results[0].receipt).toEqual(results[1].receipt);
    expect(results[0].receipt).toMatchObject({ approvalId, jobId: job.id });
    const db = openPrivateDatabase(config.directory, file);
    try {
      expect(
        db.prepare("SELECT content FROM workflow_artifacts").all(),
      ).toEqual([{ content }]);
      const publicationDecisionId = results[0].receipt.decisionId;
      if (classified) {
        expect(results[0].receipt.workflow_artifact.classification).toBe(
          "internal",
        );
        await refusal(
          run(
            "",
            { publicationDecisionId, publicationApprovalId: approvalId },
            { classification: undefined },
            {},
            "delete-result",
          ),
          "policy_denied",
        );
      }
      const remove = (id = "", grant = publicationDecisionId) =>
        run(
          id,
          { publicationApprovalId: approvalId, publicationDecisionId: grant },
          {},
          {},
          "delete-result",
        );
      await refusal(remove(approvalId), "policy_denied");
      await refusal(remove("", randomUUID()), "policy_denied");
      const removal = await refusal(remove(), "policy_approval_required");
      expect(removal.approvalId).not.toBe(approvalId);
      const removalURL = `${sentinel.url}/v1/approvals/${removal.approvalId}`;
      const details = await (await fetch(removalURL, { headers })).json();
      expect(details.request).toMatchObject({
        operation: "workflow.artifact.delete",
        context: {
          publication_receipt: {
            approval_id: approvalId,
            decision_id: publicationDecisionId,
          },
        },
      });
      expect(
        db.prepare("SELECT content FROM workflow_artifacts").all(),
      ).toEqual([{ content }]);
      expect(
        (
          await fetch(`${removalURL}/review`, {
            method: "POST",
            headers,
            body: JSON.stringify({ resolution: "approved" }),
          })
        ).status,
      ).toBe(200);
      db.prepare("UPDATE workflow_artifacts SET content='changed'").run();
      await refusal(remove(removal.approvalId), "publication_conflict");
      await refusal(run(approvalId), "publication_conflict");
      expect(
        db.prepare("SELECT content FROM workflow_artifacts").get(),
      ).toEqual({ content: "changed" });
      db.prepare("UPDATE workflow_artifacts SET content=?").run(content);
      const removed = await Promise.all([
        remove(removal.approvalId),
        remove(removal.approvalId),
      ]);
      expect(removed.map((item) => item.replayed).sort()).toEqual([
        false,
        true,
      ]);
      expect(removed[0].receipt).toEqual(removed[1].receipt);
      expect(removed[0].receipt.approvalId).toBe(removal.approvalId);
      await refusal(run(approvalId), "artifact_deleted");
      expect(db.prepare("SELECT * FROM workflow_artifacts").all()).toEqual([]);
      const records = db
        .prepare("SELECT receipt FROM workflow_artifact_deletions")
        .all();
      expect(records).toEqual([
        { receipt: JSON.stringify(removed[0].receipt) },
      ]);
      expect(JSON.stringify(removed[0].receipt)).not.toContain('"ran"');
    } finally {
      db.close();
    }
  },
  120000,
);

test
  .skipIf(!binary || !sentinelPython)
  .each(["native", "reporter", "delegated", "legacy", "failed"])(
  "holds mapped outputs until the exact %s producer settles",
  async (owner) => {
    const root = await scratch();
    const sentinel = await startSentinel(root, undefined, { jobLimit: 3 });
    functionExit.push(sentinel.close);
    const scope = "workspace:budget-restart";
    let paused = true;
    let held = 0;
    const facts: Record<string, unknown> = {};
    const responses: string[] = [];
    const listen = async () => {
      const proxy = createServer((incoming, outgoing) => {
        void (async () => {
          const chunks: Buffer[] = [];
          for await (const chunk of incoming) chunks.push(Buffer.from(chunk));
          const body = Buffer.concat(chunks).toString();
          const payload = body ? JSON.parse(body) : {};
          if (paused && payload.kind === "succeeded") {
            held++;
            outgoing.writeHead(503).end();
            return;
          }
          if (payload.request?.context?.producer_output)
            facts[payload.request.operation] =
              payload.request.context.producer_output;
          const upstream = await fetch(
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
          const info = await upstream.clone().json();
          responses.push(
            [
              incoming.url,
              upstream.status,
              info?.reason,
              info?.status,
              info?.settlement,
            ].join(" "),
          );
          outgoing
            .writeHead(upstream.status, { "content-type": "application/json" })
            .end(await upstream.text());
        })().catch(() => outgoing.destroy());
      });
      const ready = once(proxy, "listening");
      proxy.listen(0, "127.0.0.1");
      await ready;
      functionExit.unshift(async () => {
        const closed = once(proxy, "close");
        proxy.close();
        proxy.closeAllConnections();
        await closed;
      });
      return `http://127.0.0.1:${(proxy.address() as AddressInfo).port}`;
    };
    const url = await listen();
    const native = owner === "native" || owner === "failed";
    const env = {
      ...effectSettings(sentinel),
      RUNNER_SENTINEL_URL: owner === "delegated" ? await listen() : url,
      RUNNER_SENTINEL_SCOPE: scope,
      RUNNER_SENTINEL_CHILD_BUDGETS: "1",
      ...(native ? { RUNNER_SENTINEL_ROOT_BUDGETS: "1" } : {}),
    };
    const home = join(root, "runner");
    let runner = await start(home, env);
    const workflow = structuredClone(queueBudgetWorkflow);
    workflow.workflow.outputs = {
      result: {
        type: { kind: "json" },
        value: { kind: "ref", source: "step", step: "step", output: "value" },
      },
    };
    const policy = new SentinelPolicy({
      url,
      token: sentinel.client,
      actor: "fixture-actor",
      project: "fixture-project",
    });
    const host = openLocalWorkflowControl({
      directory: join(root, "journal"),
      scope,
      route: { id: env.RUNNER_SENTINEL_ROUTE, socket: runner.socket },
      jobBudget: { policy, heartbeatSeconds: 3 },
    });
    close.unshift(host.close);
    const parentKey = "producer";
    const { job } = await host.control.submit({
      key: parentKey,
      workflow,
      inputs: {},
    });
    const parent = await vi.waitFor(
      async () => {
        const observed = await host.control.lookup(parentKey);
        expect(observed?.job?.state).toBe("completed");
        expect(observed?.reference.runDecisionId).toBeTruthy();
        expect(held).toBeGreaterThan(0);
        if (!observed?.job || !observed.reference.runDecisionId)
          throw new Error("Missing producer");
        return {
          attempt: observed.job.attempt_id,
          decision: observed.reference.runDecisionId,
        };
      },
      { timeout: 10000 },
    );
    const { id } = (await runner.request({
      op: "continue",
      id: job.id,
      key: "after-settlement",
      target: reviewedSubmission(),
      input_map: { text: "/result" },
    })) as { id: string };
    const inspect = async () =>
      (
        (await runner.request({ op: "continuations", id: job.id })) as {
          continuations: {
            id: string;
            state: string;
            child_id: string | null;
          }[];
        }
      ).continuations.find((row) => row.id === id);
    await new Promise((resolve) => setTimeout(resolve, 700));
    expect(await inspect()).toMatchObject({ state: "ready", child_id: null });
    expect(facts).toEqual({});
    await stop(runner.child);
    if (owner === "legacy") {
      if (!sentinelPython) throw new Error("Missing Sentinel");
      execFileSync(sentinelPython, [
        "-c",
        `
import sqlite3, sys
with sqlite3.connect(sys.argv[1]) as db:
    changed = db.execute("""UPDATE audit_events SET payload=json_remove(payload,'$.conductor_output_binding')
        WHERE kind='decision' AND reference=? AND json_extract(payload,'$.conductor_metering_digest') IS NOT NULL
        AND json_extract(payload,'$.conductor_output_binding') IS NOT NULL""", (sys.argv[2],))
    assert changed.rowcount == 1
`,
        join(root, "sentinel.sqlite3"),
        parent.decision,
      ]);
    }
    if (owner === "failed") {
      const status = await policy.inspectRun(parent.decision);
      const reply = await fetch(`${sentinel.url}/v1/events`, {
        method: "POST",
        headers: {
          authorization: `Bearer ${sentinel.client}`,
          "content-type": "application/json",
        },
        body: JSON.stringify({
          schema_version: 1,
          event_id: "failed-settlement",
          sequence: (status?.last_sequence ?? 0) + 1,
          decision_id: parent.decision,
          kind: "failed",
        }),
      });
      expect(reply.status).toBe(200);
    }
    paused = false;
    runner = await start(home, env);
    if (!native) await host.control.lookup(parentKey);
    if (owner === "failed") {
      await vi.waitFor(
        async () =>
          expect(await inspect()).toMatchObject({
            state: "blocked",
            child_id: null,
            error: { code: "output_unsettled" },
          }),
        { timeout: 10000 },
      );
      expect(facts).toEqual({});
      return;
    }
    await vi.waitFor(
      async () => {
        const inspection = await inspect();
        const child = inspection?.child_id;
        expect(
          child,
          JSON.stringify({ inspection, tail: responses.slice(-7) }),
        ).toBeTruthy();
        expect(
          await runner.request({ op: "inspect", id: child }),
        ).toMatchObject({
          state: "completed",
          submission: { inputs: { text: "ran" } },
        });
      },
      { timeout: 12000 },
    );
    if (owner === "delegated")
      expect(
        responses.some(
          (line) =>
            line.includes("delegated-dispatch-budget 200") &&
            line.endsWith("succeeded"),
        ),
      ).toBe(true);
    const proof = facts["runner.continuation.admit"];
    expect(proof).toMatchObject({
      job_id: job.id,
      attempt_id: parent.attempt,
      budget_decision_id: parent.decision,
      kind: "continuation",
      result_digest: expect.stringMatching(/^sha256:[a-f0-9]{64}$/),
      binding_digest: expect.stringMatching(/^sha256:[a-f0-9]{64}$/),
    });
    if (!native)
      expect(proof).toMatchObject({
        conductor_contract_digest: expect.stringMatching(
          /^sha256:[a-f0-9]{64}$/,
        ),
        conductor_binding: expect.stringMatching(/^sha256:[a-f0-9]{64}$/),
      });
    expect(facts["runner.child.run"]).toEqual(proof);
    const submitted = (await host.control.events(parentKey)).events.filter(
      (event) => event.kind === "continuation_submitted",
    );
    expect(submitted).toMatchObject([
      { data: { producer_output: proof, parent_attempt_id: parent.attempt } },
    ]);
    expect(JSON.stringify(submitted)).not.toContain('"ran"');
  },
  45000,
);

test
  .skipIf(!binary || !sentinelPython || !irCli)
  .each(["current", "upgrade", "altered", "completed", "missing-attempt"])(
  "records every settled producer before a mapped result feeds a second child (%s)",
  async (scenario) => {
    if (!irCli) throw new Error("Configure the IR tool.");
    const root = await scratch();
    const sentinel = await startSentinel(root, undefined, { jobLimit: 5 });
    functionExit.push(sentinel.close);
    const scope = "workspace:verified-producers";
    const home = join(root, "runner");
    const gated = scenario === "upgrade" || scenario === "altered";
    const env = {
      ...effectSettings(sentinel),
      RUNNER_SENTINEL_SCOPE: scope,
      RUNNER_SENTINEL_ROOT_BUDGETS: "1",
      RUNNER_SENTINEL_CHILD_BUDGETS: "1",
    };
    let runner = await start(home, env);
    const definitions = openLocalWorkflowDefinitions({
      scope,
      directory: join(root, "definitions"),
      irCliPath: irCli,
    });
    close.push(() => definitions.close());
    const publish = async (definitionId: string) =>
      (
        await definitions.publish({
          definitionId,
          source: JSON.stringify({
            name: "echo",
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
    const parent = await publish("producer-head");
    const child = await publish("budget-child");
    const workflow = await prepareSubworkflows(
      {
        schema: gated
          ? "aixand.workflow-composition/v3"
          : "aixand.workflow-composition/v2",
        root: parent,
        definitions: [
          {
            reference: parent,
            calls: [
              {
                id: "gather",
                child,
                arguments: [
                  { input: "text", value: { source: "iteration_item" } },
                ],
                results: [
                  { output: "echo", as: "collected", type: { kind: "string" } },
                ],
                forEach: {
                  collection: {
                    source: "literal",
                    value: ["private-first", "private-second"],
                  },
                  itemType: { kind: "string" },
                  maxItems: 2,
                  parallelism: 2,
                },
              },
              {
                id: "consume",
                child,
                ...(gated && {
                  humanWait: {
                    prompt: "Release collected values?",
                    responder: "local-operator",
                    timeoutMs: 120000,
                  },
                }),
                arguments: [
                  {
                    input: "text",
                    value: {
                      source: "call_result",
                      call: "gather",
                      name: "collected",
                      path: [1],
                    },
                  },
                ],
                results: [
                  { output: "echo", as: "selected", type: { kind: "string" } },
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
    const { job } = (await runner.request({
      op: "submit",
      submission: {
        key: "ordered",
        workflow,
        inputs: { text: "parent" },
        metadata: {},
      },
    })) as { job: { id: string } };
    const reopenLegacy = async (count: number) => {
      await stop(runner.child);
      const db = openPrivateDatabase(home, "jobs.sqlite3");
      try {
        expect(
          Number(
            db
              .prepare(
                `UPDATE checkpoints SET data=json_remove(data,'$.published_output_chain') WHERE job_id=?`,
              )
              .run(job.id).changes,
          ),
        ).toBe(1);
        expect(
          Number(
            db
              .prepare(`UPDATE events SET data=json_remove(data,'$.published_output_chain','$.producers','$.parent_attempt_id')
            WHERE job_id=? AND kind='subworkflow_published'`)
              .run(job.id).changes,
          ),
        ).toBe(count);
        db.prepare("DELETE FROM checkpoints WHERE job_id=? AND data='{}'").run(
          job.id,
        );
        db.prepare(`UPDATE events SET data=json_remove(data,'$.producer_output','$.parent_attempt_id')
              WHERE job_id=? AND kind='subworkflow_admitted'`).run(job.id);
        if (scenario === "missing-attempt") {
          expect(
            Number(
              db
                .prepare(`UPDATE events SET data=json_remove(data,'$.attempt_id')
              WHERE kind='finished' AND job_id=(SELECT child_id FROM composition_calls
                WHERE job_id=? AND call_id='consume')`)
                .run(job.id).changes,
            ),
          ).toBe(1);
        }
        if (scenario === "altered")
          db.prepare(
            `UPDATE composition_jobs SET aliases=json_set(aliases,'$.gather.collected[1]','tampered') WHERE job_id=?`,
          ).run(job.id);
      } finally {
        db.close();
      }
      runner = await start(home, env);
    };
    if (gated) {
      const wait = await vi.waitFor(
        async () => {
          const { waits } = (await runner.request({
            op: "human_waits",
            id: job.id,
          })) as { waits: { wait: { id: string; state: string } }[] };
          expect(waits[0]?.wait.state).toBe("pending");
          return waits[0].wait.id;
        },
        { timeout: 12000 },
      );
      await reopenLegacy(1);
      if (scenario === "altered") {
        await vi.waitFor(
          async () =>
            expect(
              await runner.request({ op: "inspect", id: job.id }),
            ).toMatchObject({
              state: "blocked",
              error: { code: "output_conflict" },
            }),
          { timeout: 10000 },
        );
        const { events } = (await runner.request({
          op: "events",
          id: job.id,
          after: 0,
          limit: 100,
        })) as { events: { kind: string }[] };
        expect(
          events.filter((event) => event.kind === "subworkflow_admitted"),
        ).toHaveLength(2);
        expect(
          events.some(
            (event) => event.kind === "subworkflow_publication_recovered",
          ),
        ).toBe(false);
        return;
      }
      await runner.request({
        op: "answer_human_wait",
        id: job.id,
        wait_id: wait,
        answer: {
          key: "approve-after-upgrade",
          responder: "local-operator",
          decision: "approve",
        },
      });
    }
    await vi.waitFor(
      async () => {
        expect(
          await runner.request({ op: "result", id: job.id }),
        ).toMatchObject({
          state: "completed",
          result: { calls: { consume: { selected: "private-second" } } },
        });
      },
      { timeout: 18000 },
    );
    if (scenario === "completed" || scenario === "missing-attempt") {
      await reopenLegacy(2);
      await runner.request({
        op: "continue",
        id: job.id,
        key: "after-upgrade",
        target: reviewedSubmission(),
        input_map: { text: "/calls/consume/selected" },
      });
      if (scenario === "missing-attempt") {
        await vi.waitFor(
          async () =>
            expect(
              await runner.request({ op: "continuations", id: job.id }),
            ).toMatchObject({
              continuations: [
                {
                  state: "blocked",
                  child_id: null,
                  error: { code: "output_conflict" },
                },
              ],
            }),
          { timeout: 10000 },
        );
        const { events } = (await runner.request({
          op: "events",
          id: job.id,
          after: 0,
          limit: 100,
        })) as { events: { kind: string }[] };
        expect(
          events.some(
            (event) => event.kind === "subworkflow_publication_recovered",
          ),
        ).toBe(false);
        return;
      }
      await vi.waitFor(
        async () => {
          const { continuations } = (await runner.request({
            op: "continuations",
            id: job.id,
          })) as { continuations: { child_id: string }[] };
          expect(
            continuations[0]?.child_id,
            JSON.stringify(continuations),
          ).toBeTruthy();
          expect(
            await runner.request({
              op: "inspect",
              id: continuations[0].child_id,
            }),
          ).toMatchObject({
            state: "completed",
            submission: { inputs: { text: "private-second" } },
          });
        },
        { timeout: 10000 },
      );
    }
    const { events } = (await runner.request({
      op: "events",
      id: job.id,
      after: 0,
      limit: 100,
    })) as { events: { kind: string; data: Record<string, unknown> }[] };
    const recovered = events.filter(
      (event) => event.kind === "subworkflow_publication_recovered",
    );
    expect(recovered).toHaveLength(
      scenario === "completed" ? 2 : gated ? 1 : 0,
    );
    const released = events.filter(
      (event) =>
        event.kind === "subworkflow_publication_recovered" ||
        (event.kind === "subworkflow_published" &&
          event.data.published_output_chain),
    );
    const admitted = events.filter(
      (event) => event.kind === "subworkflow_admitted",
    );
    expect(released).toHaveLength(2);
    expect(admitted).toHaveLength(3);
    if (scenario !== "completed")
      expect(events.indexOf(released[0])).toBeLessThan(
        events.indexOf(admitted[2]),
      );
    const producers = released[0].data.producers as {
      job_id: string;
      attempt_id: string;
      budget_decision_id: string;
    }[];
    expect(producers.map((row) => row.job_id)).toEqual(
      admitted.slice(0, 2).map((row) => row.data.job_id),
    );
    const client = new SentinelPolicy({
      url: sentinel.url,
      project: "fixture-project",
      actor: "fixture-actor",
      token: sentinel.client,
    });
    for (const row of producers) {
      expect(
        await runner.request({ op: "inspect", id: row.job_id }),
      ).toMatchObject({ state: "completed", attempt_id: row.attempt_id });
      expect(await client.inspectRun(row.budget_decision_id)).toMatchObject({
        status: "succeeded",
      });
    }
    expect(released[0].data.published_output_chain).not.toBe(
      released[1].data.published_output_chain,
    );
    expect(JSON.stringify([...released, ...admitted])).not.toContain(
      "private-",
    );
  },
  35000,
);
