import { execFileSync, spawn, spawnSync } from "node:child_process";
import { createHmac, randomBytes } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { Client } from "@modelcontextprotocol/client";
import { StdioClientTransport } from "@modelcontextprotocol/client/stdio";
import { expect, it, vi } from "vitest";
import { OperationJournal } from "../packages/core/operations/dist/index.js";
import {
  SentinelPolicy,
  SentinelPolicyError,
} from "../packages/core/operations/dist/sentinel.js";
import { localWorkManager } from "../packages/integrations/manager-suite/dist/work-manager.js";
import {
  localRunnerTransport,
  RunnerTransportError,
} from "../packages/integrations/runner/dist/index.js";
import { AutomationService } from "../packages/orchestration/automation/dist/index.js";
import { scheduledWork } from "../packages/orchestration/automation-host/dist/targets.js";
import { WebhookInbox } from "../packages/orchestration/automation-host/dist/webhooks.js";
import { operationEventSource } from "../packages/orchestration/operation-management/dist/automation-source.js";
import {
  automationOperations,
  workDispatchOperations,
  workOperations,
} from "../packages/orchestration/operation-management/dist/domain-sources.js";
import { OperationManagement } from "../packages/orchestration/operation-management/dist/index.js";
import {
  WorkDispatcher,
  WorkService,
} from "../packages/orchestration/work/dist/index.js";
import { WorkflowControl } from "../packages/orchestration/workflows/dist/index.js";
import { openLocalWorkflowControl } from "../packages/orchestration/workflows/dist/local.js";
import { openLocalWorkflowDefinitions } from "../packages/workflow/definitions/dist/local.js";
import { sentinelPython, startSentinel } from "./fixtures/sentinel.js";
import {
  workflowEffectOwner,
  workflowStopReceipt,
} from "./fixtures/workflow-effect-owner.js";

const python = process.env.CONDUCTOR_WORK_MANAGER_TEST_PYTHON;
const runnerBinary = process.env.CONDUCTOR_RUNNER_BINARY;
const irCli = process.env.CONDUCTOR_IR_CLI;
const fixture = fileURLToPath(
  new URL("./fixtures/work-manager.py", import.meta.url),
);

it
  .skipIf(!python || !sentinelPython || !runnerBinary || !irCli)
  .each(["budget threshold", "source grant", "runner incident"] as const)(
  "checks guarded Work executions after restart and preserves a partially accepted batch (%s)",
  async (mode) => {
    if (!python || !sentinelPython || !runnerBinary || !irCli)
      throw new Error(
        "Configure Work Manager, Sentinel, Runner, and the IR CLI.",
      );
    const directory = await mkdtemp(join(tmpdir(), "work-budget-"));
    const clockMarker = join(directory, "incident-clock");
    const nowAtStart = Date.now();
    const sentinel = await startSentinel(
      directory,
      100,
      mode === "runner incident"
        ? {
            incidentGrace: 0,
            clock: {
              before: new Date(nowAtStart).toISOString(),
              after: new Date(nowAtStart + 7_200_000).toISOString(),
              marker: clockMarker,
            },
          }
        : undefined,
    );
    const close: (() => void | Promise<void>)[] = [sentinel.close];
    try {
      execFileSync(sentinelPython, [
        "-c",
        `import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
s.set_job_limit("fixture-project", 2)
s.configure_automation_capacity("fixture-project", 1, reason="Count each Work wake once.")`,
        join(directory, "sentinel.sqlite3"),
      ]);
      const database = join(directory, "manager.sqlite3");
      const seed = JSON.parse(
        execFileSync(python, ["-B", fixture, database, "seed"], {
          encoding: "utf8",
        }),
      );
      const manager = localWorkManager({
        python,
        database,
        workspaceId: seed.workspace,
        actorId: seed.actor,
      });
      const policy = new SentinelPolicy({
        url: sentinel.url,
        token: sentinel.client,
        actor: "fixture-actor",
        project: "fixture-project",
      });
      const scope = "work:automation-project-budget";
      const runnerHome = join(directory, "runner");
      let finishExecution = false;
      let blockerStarted = false;
      const effectSocket = join(directory, "effects.sock");
      if (mode === "runner incident") {
        await workflowEffectOwner(
          effectSocket,
          ({ op, args }) => {
            if (op === "start") blockerStarted = true;
            return {
              ok: true,
              data:
                op === "start" || op === "inspect"
                  ? finishExecution
                    ? {
                        state: "completed",
                        result: { report: "Finished blocker" },
                      }
                    : { state: "running" }
                  : {
                      valid: true,
                      acknowledged: true,
                      ...workflowStopReceipt(op, args),
                    },
            };
          },
          (cleanup) => close.unshift(cleanup),
        );
        execFileSync(sentinelPython, [
          "-c",
          `
import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
policy = {"schema_version": 1, "id": "work-incident-suspension", "operation": "automation.suspend",
          "scope": {"type": "project", "id": "fixture-project"},
          "rules": [{"id": "review-work-incident", "effect": "REQUIRE_APPROVAL", "independent_reviewer": True,
                     "reason": "Review the exact accepted Work execution incident.",
                     "when": {"field": "context.work_attempt_id", "op": "exists"}}]}
draft = s.save_draft(policy)
s.publish(policy["id"], expected_generation=draft["draft_generation"])
`,
          join(directory, "sentinel.sqlite3"),
        ]);
      }
      const child = spawn(
        runnerBinary,
        [
          "--home",
          runnerHome,
          "serve",
          ...(mode === "runner incident"
            ? ["--suite-socket", effectSocket, "--workers", "1"]
            : []),
        ],
        {
          stdio: ["ignore", "ignore", "inherit"],
        },
      );
      const exited = once(child, "exit");
      close.unshift(async () => {
        if (child.exitCode === null && child.signalCode === null) child.kill();
        await exited;
      });
      const runner = localRunnerTransport(
        join(runnerHome, "runner.sock"),
        5_000,
      );
      await vi.waitFor(
        async () => {
          expect(await runner({ op: "health" })).toMatchObject({ protocol: 1 });
        },
        { timeout: 6_000 },
      );
      if (mode === "runner incident") {
        await runner({
          op: "submit",
          submission: {
            key: "incident-fixture-worker-blocker",
            inputs: {},
            metadata: {},
            workflow: {
              format: "aixand.chat-workflow",
              version: 2,
              name: "Fixture worker blocker",
              profile: "work",
              project_id: "00000000-0000-4000-8000-000000000020",
              origin_chat_id: "00000000-0000-4000-8000-000000000010",
              steps: [
                {
                  id: "hold",
                  title: "Hold",
                  instruction: "Hold the fixture worker.",
                },
              ],
              delivery_step: "hold",
            },
          },
        });
        await vi.waitFor(() => expect(blockerStarted).toBe(true), {
          timeout: 10_000,
        });
      }
      const definitions = openLocalWorkflowDefinitions({
        directory: join(directory, "definitions"),
        scope,
        irCliPath: irCli,
      });
      close.unshift(() => definitions.close());
      const { reference } = await definitions.publish({
        definitionId: "report",
        source: await readFile(
          new URL("../workflow/runner/examples/verify.json", import.meta.url),
          "utf8",
        ),
      });
      let submitted = 0;
      let seals = 0;
      const route = {
        id: "runner:work-budget",
        async request(request: Parameters<typeof runner>[0]) {
          if (request.op === "submit" || request.op === "submit_with_budget")
            submitted++;
          const result = await runner(request);
          if (request.op === "seal_unsubmitted" && ++seals === 1)
            throw new RunnerTransportError(
              "Runner seal reply was lost.",
              "runner_connection",
            );
          return result;
        },
      };
      const journal = new OperationJournal(directory);
      close.unshift(() => journal.close());
      const workflows = new WorkflowControl({
        journal,
        scope,
        route,
        definitions,
        policy,
        jobBudget: {
          policy,
          heartbeatSeconds: mode === "runner incident" ? 3_600 : 30,
        },
      });
      let now = Date.now();
      let sourceAllowed = true;
      const open = () => {
        const work = new WorkService({
          directory,
          scope,
          workManager: manager,
          runnerRoute: route.id,
          policy,
          workflows,
        });
        const dispatcher = new WorkDispatcher({
          directory,
          scope,
          workManager: manager,
          work,
          policy,
          now: () => now,
        });
        const scheduler = new AutomationService({
          directory,
          scope,
          policy,
          now: () => now,
          pollMs: 1,
          targets: { work: scheduledWork(dispatcher) },
          sources: {
            fixture: {
              validate: (source) => ({
                ...source,
                route: "fixture:work-budget-source",
              }),
              async observe(_source, checkpoint) {
                return {
                  checkpoint: "seen",
                  events: checkpoint
                    ? []
                    : [{ id: "work-event", data: null, lineage: [] }],
                };
              },
              async authorizeDispatch() {
                return sourceAllowed;
              },
            },
          },
        });
        return {
          work,
          dispatcher,
          scheduler,
          close() {
            scheduler.close();
            dispatcher.close();
            work.close();
          },
        };
      };
      let host = open();
      close.unshift(() => host.close());
      await host.dispatcher.createAuthorized({
        key: "approved",
        concurrency: 2,
        onAutomation: true,
        routes: [seed.ready.id, seed.race.id].map((workItemId) => ({
          workItemId,
          target: {
            kind: "workflow",
            reference,
            inputs: { title: "Budgeted Work", body: "Review the report." },
          },
        })),
      });
      const schedule = await host.scheduler.createAuthorized({
        key: "batch-budget-guard",
        ...(mode === "source grant"
          ? { event: { source: { kind: "fixture", reference: "work-events" } } }
          : {
              timing: {
                at: now,
                ...(mode === "runner incident" && { intervalSeconds: 30 }),
              },
            }),
        target: { kind: "work", reference: "approved" },
        ...(mode === "runner incident" && {
          suspendOnIncident: "heartbeat_missing" as const,
        }),
        suspendOnBudget: { metric: "tokens", period: "day", percent: 60 },
      });
      const report = policy.reportRun.bind(policy);
      const staged: string[] = [];
      const reports = vi
        .spyOn(policy, "reportRun")
        .mockImplementation(async (...args) => {
          const confirmed = await report(...args);
          if (confirmed && args[1] === "started") staged.push(args[0]);
          return confirmed;
        });
      close.unshift(() => reports.mockRestore());
      const recheck = policy.recheckAutomationBudgetDispatch.bind(policy);
      let interrupt = true;
      const check = vi
        .spyOn(policy, "recheckAutomationBudgetDispatch")
        .mockImplementation(async (id) => {
          if (interrupt && staged.length === 2)
            throw new SentinelPolicyError(
              "policy_unavailable",
              "Budget check interrupted before handoff.",
            );
          return recheck(id);
        });
      close.unshift(() => check.mockRestore());
      const occurrence = () =>
        host.scheduler.inspect(schedule.id)?.occurrences[0];
      await host.scheduler.tick(1);
      expect(occurrence()).toMatchObject({
        state: "uncertain",
        detail: "work_budget_handoff_pending",
      });
      const capacity = await fetch(`${sentinel.url}/v1/automation-capacity`, {
        headers: { authorization: `Bearer ${sentinel.operator}` },
      });
      expect(capacity.status).toBe(200);
      expect(await capacity.json()).toMatchObject({
        maximum: 1,
        active: [{ operation_key: `automation:${occurrence()?.id}` }],
      });
      expect(staged).toHaveLength(2);
      const pending = host.dispatcher
        .inspect("approved")
        ?.runs.find((run) => !host.work.hasAcceptedAdmission(run.key));
      if (!pending)
        throw new Error("The second Work attempt was not retained.");
      expect(submitted).toBe(1);

      host.close();
      host = open();
      now += 1_000;
      const checksBeforePoll = check.mock.calls.length;
      await host.dispatcher.tick("approved");
      expect(check).toHaveBeenCalledTimes(checksBeforePoll);
      expect(submitted).toBe(1);
      const retained = await host.work.inspect(pending.key);
      if (!retained)
        throw new Error("The work journal lost the second attempt.");
      await expect(
        host.work.run(retained.attempt.intent),
      ).rejects.toMatchObject({
        code: "automation_authority_required",
      });
      expect(await policy.inspectRun(staged[1])).toMatchObject({
        status: "running",
      });

      if (mode === "runner incident") {
        const accepted = host.dispatcher
          .inspect("approved")
          ?.runs.find(({ key }) => host.work.hasAcceptedAdmission(key));
        if (!accepted) throw new Error("Expected the accepted Work execution.");
        const view = await host.work.inspect(accepted.key);
        const reference = view?.attempt.reference;
        if (reference?.schema !== "aixand.workflow-job-ref/v1")
          throw new Error("Expected the retained Runner receipt.");
        expect(reference.runDecisionId).toBe(staged[0]);
        const pendingOccurrence = occurrence();
        expect(pendingOccurrence?.id).toEqual(expect.any(String));
        await writeFile(clockMarker, "late");
        const unsubmittedIncident = await policy.checkRunIncident(
          staged[1],
          "heartbeat_missing",
        );
        expect(unsubmittedIncident).toMatchObject({
          review_requested_at: expect.any(String),
        });
        expect(
          await host.dispatcher.inspectAutomationRunIncidents(
            "approved",
            "automation:unrelated",
            "heartbeat_missing",
          ),
        ).toEqual({ incidents: [], complete: false });
        const exactIncident = await policy.checkRunIncident(
          staged[0],
          "heartbeat_missing",
        );
        expect(exactIncident).toMatchObject({
          id: expect.any(String),
          review_requested_at: expect.any(String),
        });
        expect(
          await host.dispatcher.inspectAutomationRunIncidents(
            "approved",
            `automation:${pendingOccurrence?.id}`,
            "heartbeat_missing",
          ),
        ).toMatchObject({
          complete: true,
          incidents: [
            {
              id: exactIncident?.id,
              work: { attemptId: view?.attempt.id, jobId: reference.jobId },
            },
          ],
        });
        const unavailable = vi
          .spyOn(host.work, "supportsWorkflowRunIncidents", "get")
          .mockReturnValue(false);
        expect(
          await host.dispatcher.inspectAutomationRunIncidents(
            "approved",
            `automation:${pendingOccurrence?.id}`,
            "heartbeat_missing",
          ),
        ).toEqual({ complete: false, incidents: [] });
        unavailable.mockRestore();
        const authorization = vi.spyOn(policy, "authorize");
        await host.scheduler.tick(1);
        expect(
          authorization.mock.calls.some(
            ([operation]) => operation.operation === "automation.suspend",
          ),
        ).toBe(true);
        expect(host.scheduler.inspect(schedule.id)?.schedule).toMatchObject({
          enabled: true,
          revision: 1,
        });
        const headers = { authorization: `Bearer ${sentinel.operator}` };
        const response = await fetch(`${sentinel.url}/v1/approvals`, {
          headers,
        });
        expect(response.status).toBe(200);
        const [approval] = await response.json();
        expect(approval).toMatchObject({
          status: "pending",
          request: {
            operation: "automation.suspend",
            parameters: {
              incident_id: exactIncident?.id,
              work_attempt_id: view?.attempt.id,
              work_item_id: view?.attempt.workItemId,
              runner_job_id: reference.jobId,
              run_decision_id: staged[0],
            },
          },
        });
        expect(approval.request.parameters.incident_id).not.toBe(
          unsubmittedIncident?.id,
        );
        expect(
          (
            await fetch(
              `${sentinel.url}/v1/approvals/${approval.approval_id}/review`,
              {
                method: "POST",
                headers: { ...headers, "content-type": "application/json" },
                body: JSON.stringify({ resolution: "approved" }),
              },
            )
          ).status,
        ).toBe(200);
        host.close();
        host = open();
        now += 1_000;
        await host.scheduler.tick(1);
        expect(host.scheduler.inspect(schedule.id)?.schedule).toMatchObject({
          enabled: false,
          revision: 2,
          lastSuspension: {
            reason: "verified_run_incident",
            incidentId: exactIncident?.id,
            occurrenceId: pendingOccurrence?.id,
          },
        });
        expect(occurrence()).toMatchObject({
          id: pendingOccurrence?.id,
          state: "uncertain",
          detail: "automation_incident_handoff_cleanup",
        });
        now += 1_000;
        await host.scheduler.tick(1);
        expect(seals).toBe(1);
        expect(occurrence()).toMatchObject({
          id: pendingOccurrence?.id,
          state: "uncertain",
          detail: "automation_incident_handoff_cleanup",
        });
        host.close();
        host = open();
        await vi.waitFor(async () => {
          now += 1_000;
          await host.scheduler.tick(1);
          expect(occurrence()).toMatchObject({
            id: pendingOccurrence?.id,
            state: "admitted",
            ownerState: "active",
          });
        });
        expect(
          host.dispatcher
            .inspect("approved")
            ?.runs.find(({ key }) => key === pending.key),
        ).toMatchObject({
          state: "rejected",
          detail: "verified_run_incident",
        });
        expect(await host.work.inspect(accepted.key)).toMatchObject({
          attempt: { reference },
          state: "queued",
        });
        expect(await policy.inspectRun(staged[1])).toMatchObject({
          status: "failed",
        });
        finishExecution = true;
        await vi.waitFor(
          async () => {
            now += 31_000;
            await host.scheduler.tick(1);
            expect(
              host.scheduler.inspect(schedule.id)?.occurrences,
            ).toMatchObject([
              {
                id: pendingOccurrence?.id,
                state: "admitted",
                ownerState: "settled",
              },
            ]);
          },
          { timeout: 8_000 },
        );
        const after = await fetch(`${sentinel.url}/v1/automation-capacity`, {
          headers,
        });
        expect(after.status).toBe(200);
        expect(await after.json()).toMatchObject({ active: [] });
        const retainedApproval = await fetch(
          `${sentinel.url}/v1/approvals/${approval.approval_id}`,
          { headers },
        );
        expect(await retainedApproval.json()).toMatchObject({
          status: "redeemed",
        });
        const {
          operation_key: _key,
          intent_digest: _digest,
          ...facts
        } = approval.request.parameters;
        const staleReview = await fetch(`${sentinel.url}/v1/evaluate`, {
          method: "POST",
          headers: {
            authorization: `Bearer ${sentinel.client}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({
            request: {
              ...approval.request,
              context: {
                ...facts,
                conductor_scope: scope,
                owner_route: schedule.target.route,
              },
            },
            approval_id: approval.approval_id,
            evaluation_key: "late-incident-review",
          }),
        });
        expect(await staleReview.json()).toMatchObject({
          effect: "DENY",
          reason: "admission_review_closed",
        });
        expect(submitted).toBe(1);
        return;
      }

      if (mode === "source grant") {
        let checks = 0;
        check.mockImplementation(async (id) => {
          const decision = await recheck(id);
          // The scheduler's budget check passes before the second Work execution prepares.
          if (++checks === 2) sourceAllowed = false;
          return decision;
        });
        await host.scheduler.tick(1);
        expect(sourceAllowed).toBe(false);
        expect(submitted).toBe(1);
        expect(occurrence()).toMatchObject({
          state: "uncertain",
          detail: "event_source_revoked",
        });
        expect(host.scheduler.inspect(schedule.id)?.schedule.enabled).toBe(
          true,
        );
        sourceAllowed = true;
        await vi.waitFor(async () => {
          now += 1_000;
          await host.scheduler.tick(1);
          expect(occurrence()).toMatchObject({
            state: "admitted",
            receipt: { state: "admitted" },
          });
        });
        expect(await policy.inspectRun(staged[1])).toMatchObject({
          status: "failed",
        });
        expect(
          host.dispatcher
            .inspect("approved")
            ?.runs.find(({ key }) => key === pending.key),
        ).toMatchObject({ state: "rejected", detail: "event_source_revoked" });
        expect(submitted).toBe(1);
        return;
      }

      check.mockImplementationOnce(async (id) => {
        const charged = await fetch(`${sentinel.url}/v1/token-usage`, {
          method: "POST",
          headers: {
            authorization: `Bearer ${sentinel.meter}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({
            schema_version: 1,
            decision_id: staged[0],
            receipt_id: "spend-before-work-handoff",
            input_tokens: 60,
            output_tokens: 0,
          }),
        });
        expect(charged.status).toBe(200);
        return recheck(id);
      });
      interrupt = false;
      await host.scheduler.tick(1);
      expect(occurrence()).toMatchObject({
        state: "skipped",
        detail: "automation_budget_handoff_cleanup",
        receipt: { reason: "automation_project_budget_reached" },
      });
      expect(host.scheduler.inspect(schedule.id)?.schedule).toMatchObject({
        enabled: false,
        lastSuspension: { budget: { used: "60", limit: "100" } },
      });
      await host.scheduler.tick(1);
      expect(seals).toBe(1);
      expect(occurrence()?.detail).toBe("automation_budget_handoff_cleanup");
      host.close();
      host = open();
      now += 1_000;
      await host.scheduler.tick(1);
      expect(seals).toBe(2);
      expect(occurrence()).toMatchObject({
        state: "admitted",
        receipt: { state: "admitted" },
      });
      expect(await policy.inspectRun(staged[1])).toMatchObject({
        status: "failed",
      });
      expect(
        host.dispatcher
          .inspect("approved")
          ?.runs.find(({ key }) => key === pending.key),
      ).toMatchObject({
        state: "rejected",
        detail: "automation_project_budget_reached",
      });
      expect(submitted).toBe(1);
    } finally {
      for (const dispose of close) await dispose();
      await rm(directory, { recursive: true, force: true });
    }
  },
  process.platform === "win32" ? 210_000 : 95_000,
);

it.skipIf(!python || !sentinelPython || !runnerBinary || !irCli)(
  "enforces timed Work dispatch and keeps revoked webhook work outside selection",
  async () => {
    if (!python || !runnerBinary || !irCli)
      throw new Error("Configure Work Manager, Runner, and the IR CLI.");
    const directory = await mkdtemp(join(tmpdir(), "work-wake-"));
    let now = Date.now();
    const initial = now;
    const clockMarker = join(directory, "advance");
    const sentinel = await startSentinel(directory, undefined, {
      jobQueue: { limit: 1, timeout: 60 },
      clock: {
        before: new Date(initial).toISOString(),
        after: new Date(initial + 2_000).toISOString(),
        marker: clockMarker,
      },
    });
    const close: (() => void | Promise<void>)[] = [sentinel.close];
    try {
      const database = join(directory, "manager.sqlite3");
      const seed = JSON.parse(
        execFileSync(python, ["-B", fixture, database, "seed"], {
          encoding: "utf8",
        }),
      );
      const policy = new SentinelPolicy({
        url: sentinel.url,
        token: sentinel.client,
        actor: "fixture-actor",
        project: "fixture-project",
      });
      const owner = localWorkManager({
        python,
        database,
        workspaceId: seed.workspace,
        actorId: seed.actor,
      });
      const pausePriority = () => ({
        entered: Promise.withResolvers<void>(),
        release: Promise.withResolvers<void>(),
      });
      let pause: ReturnType<typeof pausePriority> | undefined;
      let workChange = false;
      const manager = {
        ...owner,
        async prioritized(ids: string[]) {
          const rows = await owner.prioritized(ids);
          if (pause) {
            const pending = pause;
            pause = undefined;
            pending.entered.resolve();
            await pending.release.promise;
          }
          return rows;
        },
        dispatchEvents: async (checkpoint: string | null) => ({
          checkpoint: workChange ? "change-1" : "no-changes",
          reset: null,
          eventIds: workChange && checkpoint !== "change-1" ? ["change-1"] : [],
        }),
      };
      const scope = "work:webhook-qualification";
      const runnerRoute = "runner:work-webhook";
      const runnerHome = join(directory, "runner");
      const child = spawn(runnerBinary, ["--home", runnerHome, "serve"], {
        stdio: ["ignore", "ignore", "inherit"],
      });
      const exited = once(child, "exit");
      close.unshift(async () => {
        if (child.exitCode === null && child.signalCode === null) child.kill();
        await exited;
      });
      const socket = join(runnerHome, "runner.sock");
      const runner = localRunnerTransport(socket, 2_000);
      await vi.waitFor(
        async () => {
          expect(await runner({ op: "health" })).toMatchObject({ protocol: 1 });
        },
        { timeout: 6_000 },
      );
      const definitions = openLocalWorkflowDefinitions({
        directory: join(directory, "definitions"),
        scope,
        irCliPath: irCli,
      });
      close.unshift(() => definitions.close());
      const { reference } = await definitions.publish({
        definitionId: "report",
        source: await readFile(
          new URL("../workflow/runner/examples/verify.json", import.meta.url),
          "utf8",
        ),
      });
      const workflows = openLocalWorkflowControl({
        directory,
        scope,
        route: { id: runnerRoute, socket },
        definitions,
        policy,
        jobBudget: { policy, heartbeatSeconds: 30 },
      });
      close.unshift(workflows.close);
      const submitWorkflow = workflows.control.submit.bind(workflows.control);
      const submit = vi.spyOn(workflows.control, "submit");
      close.unshift(() => submit.mockRestore());
      const openWork = () =>
        new WorkService({
          directory,
          scope,
          workManager: manager,
          runnerRoute,
          policy,
          workflows: workflows.control,
        });
      let work = openWork();
      close.unshift(() => work.close());
      const openDispatcher = () =>
        new WorkDispatcher({
          directory,
          scope,
          workManager: manager,
          work,
          policy,
          now: () => now,
        });
      let dispatcher = openDispatcher();
      close.unshift(() => dispatcher.close());
      const routes = [
        {
          workItemId: seed.ready.id,
          target: {
            kind: "workflow" as const,
            reference,
            inputs: {
              title: "Authorized work",
              body: "The work workflow completed.",
            },
          },
        },
      ];
      const held = await policy.reserveJob(
        {
          operationKey: "hold-work-dispatch",
          target: "hold-work-dispatch",
          scope,
          route: runnerRoute,
          intentDigest: "a".repeat(64),
          context: { conductor_operation: "workflow.submit" },
        },
        "hold-work-dispatch",
      );
      await dispatcher.createAuthorized({
        key: "timer-work",
        concurrency: 1,
        timing: { at: initial },
        admissionTimeoutSeconds: 2,
        routes,
      });
      const queue = async () => {
        const response = await fetch(`${sentinel.url}/v1/job-queue`, {
          headers: { authorization: `Bearer ${sentinel.operator}` },
        });
        expect(response.status).toBe(200);
        return response.json();
      };
      await dispatcher.tick("timer-work");
      const [scheduled] = dispatcher.inspect("timer-work")?.runs ?? [];
      expect(scheduled).toMatchObject({
        state: "active",
        detail: "budget_queue_waiting",
      });
      expect(await queue()).toMatchObject({ pending: 1 });
      expect(await work.inspect(scheduled.key)).toMatchObject({
        attempt: { admissionDeadline: initial + 2_000, reference: null },
      });
      dispatcher.close();
      work.close();
      work = openWork();
      dispatcher = openDispatcher();
      now = initial + 2_000;
      await writeFile(clockMarker, "");
      await dispatcher.tick("timer-work");
      expect(dispatcher.inspect("timer-work")?.runs).toMatchObject([
        { key: scheduled.key, state: "rejected", detail: "admission_expired" },
      ]);
      expect(
        await workflows.control.lookup(submit.mock.calls[0][0].key),
      ).toMatchObject({ job: null, cancellationRequested: true });
      expect(await queue()).toMatchObject({ pending: 0 });
      await dispatcher.createAuthorized({
        key: "timed-wake",
        concurrency: 1,
        onAutomation: true,
        admissionTimeoutSeconds: 1,
        routes,
      });
      const waitAutomation = new AutomationService({
        directory,
        scope,
        policy,
        now: () => now,
        pollMs: 1,
        targets: { work: scheduledWork(dispatcher) },
      });
      close.unshift(() => waitAutomation.close());
      const timedWake = await waitAutomation.createAuthorized({
        key: "start-timed-wake",
        timing: { at: now },
        admissionTimeoutSeconds: 8,
        target: { kind: "work", reference: "timed-wake" },
      });
      await waitAutomation.tick();
      expect(waitAutomation.inspect(timedWake.id)?.occurrences).toMatchObject([
        { state: "uncertain", detail: "work_admission_pending" },
      ]);
      expect(await queue()).toMatchObject({ pending: 1 });
      now += 1_000;
      await waitAutomation.tick();
      expect(waitAutomation.inspect(timedWake.id)?.occurrences).toMatchObject([
        {
          state: "skipped",
          detail: "admission_expired",
          receipt: { deadline: now },
        },
      ]);
      expect(dispatcher.inspect("timed-wake")).toMatchObject({
        occurrences: [{ admissionDeadline: now }],
        runs: [{ state: "rejected", detail: "admission_expired" }],
      });
      expect(await queue()).toMatchObject({ pending: 0 });

      const expiredWake = await waitAutomation.createAuthorized({
        key: "expire-before-work-wake",
        timing: { at: now },
        admissionTimeoutSeconds: 1,
        target: { kind: "work", reference: "timed-wake" },
      });
      const authorize = policy.authorize.bind(policy);
      const expiry = vi
        .spyOn(policy, "authorize")
        .mockImplementation(async (...args) => {
          const decision = await authorize(...args);
          if (args[0].operation === "automation.dispatch") now += 1_000;
          return decision;
        });
      try {
        await waitAutomation.tick();
      } finally {
        expiry.mockRestore();
      }
      expect(waitAutomation.inspect(expiredWake.id)?.occurrences).toMatchObject(
        [
          {
            state: "skipped",
            detail: "admission_expired",
            receipt: { deadline: now },
          },
        ],
      );
      expect(dispatcher.inspect("timed-wake")?.occurrences).toHaveLength(1);
      await dispatcher.createAuthorized({
        key: "legacy-wake",
        concurrency: 1,
        onAutomation: true,
        routes,
      });
      const openLegacyWake = (legacy: boolean) => {
        const target = scheduledWork(dispatcher);
        return new AutomationService({
          directory,
          scope,
          policy,
          now: () => now,
          pollMs: 1,
          targets: {
            work: legacy
              ? {
                  ...target,
                  admit: (invocation, authority) =>
                    target.admit(
                      invocation,
                      authority && { admit: authority.admit },
                    ),
                }
              : target,
          },
        });
      };
      const waitingTickets: {
        id: string;
        enqueued_at: string;
        expires_at: string;
      }[] = [];
      let dropQueueReply = false;
      const reserveJob = policy.reserveJob.bind(policy);
      const captureBudget = vi
        .spyOn(policy, "reserveJob")
        .mockImplementation(async (...args) => {
          try {
            return await reserveJob(...args);
          } catch (error) {
            if (
              error instanceof SentinelPolicyError &&
              error.decision?.job_queue
            ) {
              waitingTickets.push(error.decision.job_queue);
              if (dropQueueReply)
                throw new Error("The legacy queue reply was lost.");
            }
            throw error;
          }
        });
      let upgraded = openLegacyWake(true);
      close.unshift(() => upgraded.close());
      try {
        for (const loseQueueReply of [false, true]) {
          dropQueueReply = loseQueueReply;
          const first = now;
          const deadline = first + 3_000;
          const legacy = await upgraded.createAuthorized({
            key: loseQueueReply ? "legacy-lost-budget" : "legacy-queued-budget",
            timing: { at: first },
            admissionTimeoutSeconds: 3,
            target: { kind: "work", reference: "legacy-wake" },
          });
          await upgraded.tick();
          const [selection] = upgraded.inspect(legacy.id)?.occurrences ?? [];
          expect(selection).toMatchObject({
            state: "admitted",
            ownerState: "active",
            admissionDeadline: deadline,
          });
          const previous = waitingTickets.at(-1);
          const captured = dispatcher.inspect("legacy-wake");
          const child = captured?.occurrences.find(
            ({ eventKey }) =>
              eventKey === `conductor:automation:${selection.id}`,
          );
          const attempt = captured?.runs.find(
            ({ occurrenceId }) => occurrenceId === child?.id,
          );
          if (!attempt || !previous)
            throw new Error(
              "The legacy Work attempt did not retain a queue ticket.",
            );
          expect(await work.inspect(attempt.key)).toMatchObject({
            attempt: { admissionDeadline: null, reference: null },
          });
          expect(Date.parse(previous.expires_at)).toBeGreaterThan(deadline);
          expect(await queue()).toMatchObject({ pending: 1 });

          upgraded.close();
          dispatcher.close();
          work.close();
          work = openWork();
          dispatcher = openDispatcher();
          upgraded = openLegacyWake(false);
          const submissions = submit.mock.calls.length;
          now = loseQueueReply ? deadline : first + 1;
          await dispatcher.tick("legacy-wake");
          expect(submit).toHaveBeenCalledTimes(submissions);

          if (!loseQueueReply) {
            await upgraded.tick();
            const retained = waitingTickets.at(-1);
            if (!retained)
              throw new Error("The inherited Work admission has no ticket.");
            expect(retained).toMatchObject({
              id: previous.id,
              enqueued_at: previous.enqueued_at,
            });
            expect(Date.parse(retained.expires_at)).toBe(deadline);
            expect(await work.inspect(attempt.key)).toMatchObject({
              attempt: { admissionDeadline: deadline, reference: null },
            });
            now = deadline;
          }
          await upgraded.tick();
          expect(upgraded.inspect(legacy.id)?.occurrences).toMatchObject([
            {
              id: selection.id,
              state: "admitted",
              ownerState: "settled",
              detail: "admission_expired",
              receipt: selection.receipt,
            },
          ]);
          expect(
            dispatcher
              .inspect("legacy-wake")
              ?.runs.find(({ key }) => key === attempt.key),
          ).toMatchObject({
            key: attempt.key,
            state: "rejected",
            detail: "admission_expired",
          });
          expect(await policy.inspectJobQueue(previous.id)).toMatchObject({
            state: "withdrawn",
          });
          expect(await queue()).toMatchObject({ pending: 0 });
          if (!loseQueueReply) {
            upgraded.close();
            upgraded = openLegacyWake(true);
          }
        }
      } finally {
        captureBudget.mockRestore();
      }
      expect(await policy.abandonRunAdmission(held)).toBe(true);
      submit.mockClear();

      await dispatcher.createAuthorized({
        key: "work-change",
        concurrency: 1,
        onWorkChange: true,
        admissionTimeoutSeconds: 1,
        routes,
      });
      workChange = true;
      const onChange = pausePriority();
      pause = onChange;
      const changeTick = dispatcher.tick("work-change");
      try {
        await Promise.race([
          onChange.entered.promise,
          changeTick.then(() => {
            throw new Error(
              "The work change did not reach priority selection.",
            );
          }),
        ]);
        now += 1_000;
      } finally {
        onChange.release.resolve();
        await changeTick;
      }
      workChange = false;
      expect(dispatcher.inspect("work-change")).toMatchObject({
        occurrences: [
          {
            state: "skipped",
            admissionDeadline: now,
            receipt: { reason: "admission_expired" },
          },
        ],
        runs: [],
      });
      await dispatcher.createAuthorized({
        key: "approved",
        concurrency: 1,
        onAutomation: true,
        onWorkChange: true,
        admissionTimeoutSeconds: 9,
        routes,
      });
      let secret = randomBytes(32);
      const inbox = new WebhookInbox({
        directory,
        scope,
        now: () => now,
        channels: () => ({ work: secret.toString("hex") }),
      });
      close.unshift(() => inbox.close());
      let loseAcceptedReply = true;
      const original = dispatcher.automationWake.bind(dispatcher);
      const wake = vi.spyOn(dispatcher, "automationWake");
      wake.mockImplementation(async (...args) => {
        const receipt = await original(...args);
        if (loseAcceptedReply && args[2] && receipt?.state === "admitted") {
          loseAcceptedReply = false;
          throw new Error("The accepted work selection reply was lost.");
        }
        return receipt;
      });
      close.unshift(() => wake.mockRestore());
      const webhook = inbox.source();
      const automation = new AutomationService({
        directory,
        scope,
        policy,
        now: () => now,
        pollMs: 1,
        sources: {
          webhook: {
            validate: webhook.validate,
            observe: webhook.observe,
            async authorizeDispatch(source, eventId) {
              return webhook.dispatchAllowed?.(source, eventId) === true;
            },
          },
        },
        targets: { work: scheduledWork(dispatcher) },
      });
      close.unshift(() => automation.close());
      const rule = await automation.createAuthorized({
        key: "start-on-webhook",
        target: { kind: "work", reference: "approved" },
        event: { source: { kind: "webhook", reference: "work" } },
        admissionTimeoutSeconds: 2,
      });
      const deliver = (id: string) => {
        const body = Buffer.from(
          JSON.stringify({ version: 1, id, type: "start", payload: null }),
        );
        const timestamp = String(Math.floor(now / 1000));
        const signature = createHmac("sha256", secret)
          .update(`conductor.webhook.v1\nwork\n${timestamp}\n`)
          .update(body)
          .digest("hex");
        inbox.accept("work", timestamp, `v1=${signature}`, body);
      };
      const webhookSelection = pausePriority();
      pause = webhookSelection;
      deliver("revoked-during-selection");
      const tick = automation.tick();
      try {
        await Promise.race([
          webhookSelection.entered.promise,
          tick.then(() => {
            throw new Error(
              "The webhook did not reach Work Manager selection.",
            );
          }),
        ]);
        await dispatcher.tick("approved");
        expect(dispatcher.inspect("approved")?.runs).toEqual([]);
        secret = randomBytes(32);
      } finally {
        webhookSelection.release.resolve();
        await tick;
      }
      expect(submit).not.toHaveBeenCalled();
      expect(await runner({ op: "list" })).toEqual({ jobs: [] });
      expect(dispatcher.inspect("approved")?.occurrences).toMatchObject([
        { state: "skipped", receipt: { reason: "event_source_revoked" } },
      ]);
      expect(automation.inspect(rule.id)?.occurrences).toMatchObject([
        { state: "skipped", detail: "event_source_revoked" },
      ]);
      now++;
      const expectedDeadline = now + 2_000;
      submit.mockImplementationOnce(async (...args) => {
        await submitWorkflow(...args);
        throw new Error("The accepted Runner reply to Work Service was lost.");
      });
      deliver("accepted-before-revocation");
      await automation.tick();
      const accepted = automation.inspect(rule.id)?.occurrences[1];
      expect(accepted?.state).toBe("uncertain");
      const [run] = dispatcher.inspect("approved")?.runs ?? [];
      expect(run?.workItemId).toBe(seed.ready.id);
      expect(submit).toHaveBeenCalledTimes(1);
      const job = await workflows.control.lookup(submit.mock.calls[0][0].key);
      expect(job?.job?.id).toEqual(expect.any(String));
      expect(dispatcher.inspect("approved")?.occurrences[1]).toMatchObject({
        admissionDeadline: expectedDeadline,
      });
      secret = randomBytes(32);
      now = expectedDeadline;
      await automation.tick();
      expect(automation.inspect(rule.id)?.occurrences[1]).toMatchObject({
        id: accepted?.id,
        state: "admitted",
        receipt: {
          occurrenceId: run?.occurrenceId,
          operationId: `automation:${accepted?.id}`,
        },
      });
      await vi.waitFor(async () => {
        expect(await runner({ op: "result", id: job?.job?.id })).toMatchObject({
          state: "completed",
          result: { result: { passed: true } },
        });
      });
      expect(submit).toHaveBeenCalledTimes(1);
      expect(await work.inspect(run.key)).toMatchObject({
        attempt: { reference: { jobId: job?.job?.id } },
      });
      const origin = {
        scheduleId: rule.id,
        occurrenceId: accepted?.id,
        lineage: [rule.id],
      };
      expect(work.operationOrigin(run.key)).toMatchObject(origin);
      expect(dispatcher.occurrenceOrigin(run.occurrenceId)).toMatchObject(
        origin,
      );
      expect(
        workflows.control.automationOrigin(submit.mock.calls[0][0].key),
      ).toMatchObject(origin);
      const operations = new OperationManagement({
        directory,
        scope,
        sources: [
          ...automationOperations(
            automation,
            undefined,
            dispatcher.operationBinding,
          ),
          workDispatchOperations(dispatcher),
          workOperations(work, undefined, dispatcher),
        ],
      });
      close.unshift(() => operations.close());
      const events = operationEventSource(operations);
      for (const key of [run.key, run.occurrenceId, accepted?.id]) {
        const view = operations
          .list()
          .operations.find((candidate) => candidate.key === key);
        if (!view)
          throw new Error("Expected the exact Work automation operation.");
        const source = events.validate({
          kind: "conductor-operation",
          reference: view.id,
        });
        const page = await events.observe(source, null);
        expect(page.events.length).toBeGreaterThan(0);
        expect(page.events.map(({ lineage }) => lineage)).toEqual(
          page.events.map(() => [rule.id]),
        );
      }
    } finally {
      for (const dispose of close) await dispose();
      await rm(directory, { recursive: true, force: true });
    }
  },
  process.platform === "win32" ? 210_000 : 90_000,
);

it.skipIf(!python || !sentinelPython)(
  "protects Work Manager snapshots and requires review again after an edit",
  async () => {
    if (!python) throw new Error("Set the Work Manager fixture interpreter.");
    const directory = await mkdtemp(join(tmpdir(), "work-read-policy-"));
    const sentinel = await startSentinel(directory);
    try {
      const database = join(directory, "manager.sqlite3");
      const seed = JSON.parse(
        execFileSync(python, ["-B", fixture, database, "seed"], {
          encoding: "utf8",
        }),
      );
      const cli = fileURLToPath(
        new URL("../packages/orchestration/work/dist/cli.js", import.meta.url),
      );
      const env = {
        CONDUCTOR_MCP_GROUPS: "work",
        CONDUCTOR_STATE_DIR: directory,
        CONDUCTOR_WORK_SCOPE: "work:read",
        CONDUCTOR_WORK_MANAGER_PYTHON: python,
        CONDUCTOR_WORK_MANAGER_DATABASE: database,
        CONDUCTOR_WORK_MANAGER_WORKSPACE: seed.workspace,
        CONDUCTOR_WORK_MANAGER_ACTOR: seed.actor,
        CONDUCTOR_SENTINEL_WORK_ACCESS: "1",
        CONDUCTOR_SENTINEL_URL: sentinel.url,
        CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
        CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
        CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
        CONDUCTOR_SENTINEL_MODE: "enforce",
      };
      const call = (
        action: string,
        input: object,
        approval?: { key: string; id: string },
      ) =>
        spawnSync(process.execPath, [cli, action], {
          input: JSON.stringify(input),
          encoding: "utf8",
          timeout: 15_000,
          env: {
            ...process.env,
            ...env,
            CONDUCTOR_SENTINEL_APPROVAL_OPERATION: approval?.key ?? "",
            CONDUCTOR_SENTINEL_APPROVAL_ID: approval?.id ?? "",
          },
        });
      const assignment = call("inspect-assignment", {
        assignmentId: seed.assignment.id,
      });
      expect(assignment.status).toBe(1);
      expect(assignment.stdout).toBe("");
      expect(JSON.parse(assignment.stderr)).toMatchObject({
        code: "policy_denied",
      });
      const input = { workItemId: seed.ready.id };
      const pending = call("inspect-item", input);
      expect(pending.status).toBe(1);
      expect(pending.stdout).toBe("");
      const review = JSON.parse(pending.stderr);
      expect(review).toMatchObject({
        code: "policy_approval_required",
        approvalId: expect.any(String),
      });
      const url = `${sentinel.url}/v1/approvals/${review.approvalId}`;
      const headers = { authorization: `Bearer ${sentinel.operator}` };
      const approval = await (await fetch(url, { headers })).json();
      expect(approval.request.parameters.query).toMatchObject({
        workspace_id: seed.workspace,
        page_digest: expect.any(String),
      });
      expect(JSON.stringify(approval)).not.toContain("Review a report");
      expect(
        (
          await fetch(`${url}/review`, {
            method: "POST",
            headers: { ...headers, "content-type": "application/json" },
            body: JSON.stringify({ resolution: "approved" }),
          })
        ).status,
      ).toBe(200);
      const permit = {
        id: review.approvalId,
        key: approval.request.parameters.operation_key,
      };
      const exact = call("inspect-item", input, permit);
      expect(exact.status).toBe(0);
      expect(JSON.parse(exact.stdout)).toMatchObject({
        workItemId: seed.ready.id,
        version: seed.ready.version,
      });
      execFileSync(python, [
        "-B",
        fixture,
        database,
        "edit",
        seed.workspace,
        seed.ready.id,
      ]);
      const edited = call("inspect-item", input, permit);
      expect(edited.status).toBe(1);
      expect(edited.stdout).toBe("");
      expect(JSON.parse(edited.stderr)).toMatchObject({
        code: "policy_denied",
      });
      const client = new Client({
        name: "work-read-fixture",
        version: "1.0.0",
      });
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
            name: "inspect_work_attempt",
            arguments: { key: "outside-review" },
          }),
        ).toMatchObject({
          isError: true,
          structuredContent: { code: "policy_denied" },
        });
      } finally {
        await client.close();
      }
    } finally {
      await sentinel.close();
      await rm(directory, { recursive: true, force: true });
    }
  },
  process.platform === "win32" ? 180_000 : 60_000,
);

it.skipIf(!python || !sentinelPython)(
  "governs Work dispatch schedule creation and binds CLI cancellation to the approved schedule",
  async () => {
    if (!python) throw new Error("Set the Work Manager fixture interpreter.");
    const directory = await mkdtemp(join(tmpdir(), "work-dispatch-policy-"));
    const sentinel = await startSentinel(directory);
    try {
      const database = join(directory, "manager.sqlite3");
      const seed = JSON.parse(
        execFileSync(python, ["-B", fixture, database, "seed"], {
          encoding: "utf8",
        }),
      );
      const scope = "work:dispatch-approval";
      const cli = fileURLToPath(
        new URL("../packages/orchestration/work/dist/cli.js", import.meta.url),
      );
      const call = (command: string, input: object, approvalId?: string) => {
        const result = spawnSync(process.execPath, [cli, command], {
          input: JSON.stringify(input),
          encoding: "utf8",
          timeout: 15_000,
          env: {
            ...process.env,
            CONDUCTOR_STATE_DIR: directory,
            CONDUCTOR_WORK_SCOPE: scope,
            CONDUCTOR_WORK_MANAGER_PYTHON: python,
            CONDUCTOR_WORK_MANAGER_DATABASE: database,
            CONDUCTOR_WORK_MANAGER_WORKSPACE: seed.workspace,
            CONDUCTOR_WORK_MANAGER_ACTOR: seed.actor,
            WORKFLOW_RUNNER_HOME: directory,
            CONDUCTOR_SENTINEL_URL: sentinel.url,
            CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
            CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
            CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
            CONDUCTOR_SENTINEL_MODE: "enforce",
            CONDUCTOR_SENTINEL_APPROVAL_OPERATION: approvalId
              ? "stop-reviewed"
              : "",
            CONDUCTOR_SENTINEL_APPROVAL_ID: approvalId ?? "",
          },
        });
        if (result.error) throw result.error;
        return {
          status: result.status,
          data: JSON.parse(result.status === 0 ? result.stdout : result.stderr),
        };
      };
      const schedule = {
        key: "reviewed",
        timing: { intervalSeconds: 30, missed: { mode: "replay", limit: 2 } },
        onAutomation: true,
        concurrency: 2,
        routes: [
          {
            workItemId: seed.ready.id,
            target: {
              kind: "workflow",
              reference: {
                schema: "aixand.workflow-definition-ref/v1",
                scope,
                definitionId: "report",
                digest: "a".repeat(64),
              },
            },
          },
        ],
      };
      expect(
        call("schedule-dispatch", { ...schedule, concurrency: 3 }),
      ).toMatchObject({ status: 1, data: { code: "policy_denied" } });
      expect(call("inspect-dispatch", { key: schedule.key })).toEqual({
        status: 0,
        data: null,
      });
      const created = call("schedule-dispatch", schedule);
      expect(created).toMatchObject({
        status: 0,
        data: {
          schedule: { enabled: true, missed: schedule.timing.missed },
          policyDecisions: [
            { action: "create", decisionId: expect.any(String) },
          ],
        },
      });
      expect(call("schedule-dispatch", schedule)).toEqual(created);
      const another = "another";
      expect(
        call("schedule-dispatch", { ...schedule, key: another }).status,
      ).toBe(0);
      const cancellation = { key: schedule.key, operationKey: "stop-reviewed" };
      const pending = call("cancel-dispatch", cancellation);
      expect(pending).toMatchObject({
        status: 1,
        data: {
          code: "policy_approval_required",
          approvalId: expect.any(String),
        },
      });
      const approvalId = pending.data.approvalId;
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
      expect(
        call("cancel-dispatch", { ...cancellation, key: another }, approvalId),
      ).toMatchObject({ status: 1, data: { code: "policy_denied" } });
      const cancelled = call("cancel-dispatch", cancellation, approvalId);
      expect(cancelled).toMatchObject({
        status: 0,
        data: {
          schedule: { enabled: false, cancelled: true },
          policyDecisions: expect.arrayContaining([
            { action: "cancel", decisionId: expect.any(String) },
          ]),
        },
      });
      expect(call("cancel-dispatch", cancellation, approvalId)).toEqual(
        cancelled,
      );
      expect(call("inspect-dispatch", { key: another })).toMatchObject({
        status: 0,
        data: { schedule: { enabled: true } },
      });
    } finally {
      await sentinel.close();
      await rm(directory, { recursive: true, force: true });
    }
  },
  process.platform === "win32" ? 90_000 : 30_000,
);

it.skipIf(!python)(
  "schedules prioritized eligible work with bounded parallelism and exact recovery across ticks",
  async () => {
    if (!python) throw new Error("Set the Work Manager fixture interpreter.");
    const directory = await mkdtemp(join(tmpdir(), "work-dispatch-"));
    const database = join(directory, "manager.sqlite3");
    const scope = "work:dispatch-fixture";
    const handles: (() => void)[] = [];
    try {
      const fixtureCall = (...command: string[]) =>
        execFileSync(python, ["-B", fixture, database, ...command], {
          encoding: "utf8",
        });
      const seed = JSON.parse(fixtureCall("seed"));
      const change = (command: string, item: string, ...args: string[]) =>
        fixtureCall(command, seed.workspace, item, ...args);
      change("priority", seed.ready.id, "high");
      change("priority", seed.agent.id, "normal");
      change("priority", seed.race.id, "low");
      const owner = localWorkManager({
        python,
        database,
        workspaceId: seed.workspace,
        actorId: seed.actor,
      });
      let injected = false;
      const manager = {
        ...owner,
        async prioritized(ids: string[]) {
          const rows = await owner.prioritized(ids);
          if (!injected) {
            injected = true;
            expect(rows.map((row) => row.workItemId)).toEqual([
              seed.ready.id,
              seed.agent.id,
              seed.race.id,
            ]);
            change("block", seed.agent.id);
          }
          return rows;
        },
      };
      let clock = 10_000;
      const jobs = new Map<
        string,
        {
          state: "running" | "completed" | "failed";
          item: string;
          reference: {
            schema: "aixand.workflow-job-ref/v1";
            key: string;
            route: string;
            jobId: string;
            operationId: string;
          };
        }
      >();
      const controls = new Map<
        string,
        { key: string; jobId: string; action: string; error: null }
      >();
      const runnerRoute = "runner:dispatch-fixture";
      const workflows = {
        async lookup(key: string) {
          const job = jobs.get(key);
          return job ? { job, reference: job.reference } : null;
        },
        async submit(command: {
          key: string;
          metadata: { "conductor.work": { workItemId: string } };
        }) {
          const old = jobs.get(command.key);
          if (old) return { reference: old.reference };
          const reference = {
            schema: "aixand.workflow-job-ref/v1" as const,
            key: command.key,
            route: runnerRoute,
            jobId: `job-${jobs.size + 1}`,
            operationId: command.key,
          };
          jobs.set(command.key, {
            reference,
            state: "running",
            item: command.metadata["conductor.work"].workItemId,
          });
          if (jobs.size === 1)
            throw Object.assign(new Error("Lost the Runner reply"), {
              code: "runner_connection",
            });
          return { reference };
        },
        async result(key: string) {
          const job = jobs.get(key);
          if (!job) throw new Error("No fixture result.");
          return {
            id: job.reference.jobId,
            state: job.state,
            result: {},
            error: null,
          };
        },
        async intervene(
          key: string,
          input: { operationId: string; jobId: string; action: string },
        ) {
          expect(jobs.get(key)?.reference.jobId).toBe(input.jobId);
          const previous = controls.get(input.operationId);
          if (previous) return previous;
          const receipt = {
            key,
            jobId: input.jobId,
            action: input.action,
            error: null,
          };
          controls.set(input.operationId, receipt);
          if (input.action === "cancel")
            throw Object.assign(new Error("Lost the cancellation reply"), {
              code: "runner_connection",
            });
          return receipt;
        },
      };
      const openWork = (lifecyclePolicy?: {
        pause?: boolean;
        cancel?: boolean;
      }) => {
        const work = new WorkService({
          directory,
          scope,
          workManager: manager,
          runnerRoute,
          workflows,
          lifecyclePolicy,
        } as ConstructorParameters<typeof WorkService>[0]);
        handles.push(() => work.close());
        return work;
      };
      const open = () => {
        const work = openWork();
        const dispatch = new WorkDispatcher({
          directory,
          scope,
          workManager: manager,
          work,
          now: () => clock,
        });
        handles.push(() => dispatch.close());
        return dispatch;
      };
      const name = "approved";
      const first = open();
      const target = {
        kind: "workflow" as const,
        reference: {
          schema: "aixand.workflow-definition-ref/v1" as const,
          scope,
          definitionId: "planned",
          digest: "a".repeat(64),
        },
      };
      first.create({
        key: name,
        timing: { at: clock, intervalSeconds: 30 },
        concurrency: 2,
        routes: [
          seed.race.id,
          seed.blocked.id,
          seed.ready.id,
          seed.agent.id,
        ].map((workItemId) => ({ workItemId, target })),
      });
      const initial = await first.tick(name);
      expect(initial?.runs).toEqual([
        expect.objectContaining({
          workItemId: seed.ready.id,
          state: "active",
          detail: "runner_connection",
        }),
        expect.objectContaining({
          workItemId: seed.agent.id,
          state: "rejected",
          detail: "not_actionable",
        }),
      ]);
      expect([...jobs.values()].map(({ item }) => item)).toEqual([
        seed.ready.id,
      ]);
      handles.pop()?.();
      handles.pop()?.();

      const resumed = open();
      const peer = open();
      clock += 30_000;
      await Promise.all([resumed.tick(name), peer.tick(name)]);
      expect([...jobs.values()].map(({ item }) => item)).toEqual([
        seed.ready.id,
        seed.race.id,
      ]);
      expect(resumed.inspect(name)?.active).toHaveLength(2);
      change("complete", seed.prerequisite);
      clock += 30_000;
      await resumed.tick(name);
      expect(resumed.inspect(name)?.occurrences.at(-1)?.receipt).toMatchObject({
        reason: "concurrency_limit",
      });
      expect(jobs.size).toBe(2);

      const original = [...jobs.values()].find(
        ({ item }) => item === seed.ready.id,
      );
      if (!original) throw new Error("The original work is missing.");
      original.state = "completed";
      change("priority", seed.ready.id, "critical");
      clock += 30_000;
      await Promise.all([resumed.tick(name), peer.tick(name)]);
      expect([...jobs.values()].map(({ item }) => item)).toEqual([
        seed.ready.id,
        seed.race.id,
        seed.blocked.id,
      ]);
      expect(resumed.inspect(name)?.active).toHaveLength(2);
      expect(resumed.cancel(name)?.schedule?.enabled).toBe(false);
      clock += 30_000;
      await resumed.tick(name);
      expect(jobs.size).toBe(3);
      const toCancel = resumed
        .inspect(name)
        ?.active.find(({ workItemId }) => workItemId === seed.race.id);
      if (!toCancel) throw new Error("The running work is missing.");
      const observer = openWork();
      const controller = openWork({ pause: true, cancel: true });
      change("start", seed.race.id);
      change("pause", seed.race.id);
      expect(await observer.syncLifecycle(toCancel.key)).toMatchObject({
        lifecycle: { state: "paused" },
        action: "pause",
        control: null,
      });
      expect(controls.size).toBe(0);
      expect(await controller.syncLifecycle(toCancel.key)).toMatchObject({
        control: { state: "recorded", receipt: { action: "hold" } },
      });
      change("cancel", seed.race.id);
      expect(await controller.syncLifecycle(toCancel.key)).toMatchObject({
        lifecycle: { state: "cancelled" },
        control: { state: "pending" },
      });
      const reopened = openWork({ cancel: true });
      expect(await reopened.syncLifecycle(toCancel.key)).toMatchObject({
        lifecycle: { state: "cancelled" },
        control: { state: "recorded", receipt: { action: "cancel" } },
      });
      expect(controls.size).toBe(2);
      const failure = [...jobs.values()].find(
        ({ item }) => item === seed.blocked.id,
      );
      const failedRun = resumed
        .inspect(name)
        ?.active.find(({ workItemId }) => workItemId === seed.blocked.id);
      if (!failure || !failedRun)
        throw new Error("The independent failing run is missing.");
      failure.state = "failed";
      expect(await observer.sync({ key: failedRun.key })).toMatchObject({
        state: "failed",
        writeback: { state: "review_required" },
      });
      expect(JSON.parse(change("results", seed.blocked.id))).toMatchObject({
        completed: false,
        results: [],
      });

      const policyKey = "external-work-wake";
      resumed.create({
        key: policyKey,
        onAutomation: true,
        concurrency: 1,
        routes: [{ workItemId: seed.supervisor.id, target }],
      });
      const scheduler = (dispatcher: WorkDispatcher) => {
        const service = new AutomationService({
          directory,
          scope,
          now: () => clock,
          pollMs: 1,
          targets: { work: scheduledWork(dispatcher) },
        });
        handles.push(() => service.close());
        return service;
      };
      const automation = scheduler(resumed);
      const scheduling = { key: "wake-work", timing: { at: clock } };
      expect(() =>
        automation.create({
          ...scheduling,
          target: { kind: "work", reference: name },
        }),
      ).toThrow(/permits automation wakes/i);
      const scheduled = automation.create({
        ...scheduling,
        target: { kind: "work", reference: policyKey },
      });
      await automation.tick();
      const emitted = automation.inspect(scheduled.id)?.occurrences[0];
      const [run] = resumed.inspect(policyKey)?.runs ?? [];
      expect(emitted).toMatchObject({
        state: "admitted",
        ownerState: "active",
        receipt: {
          operationId: `automation:${emitted?.id}`,
          occurrenceId: run?.occurrenceId,
          receipt: {
            selected: [{ workItemId: seed.supervisor.id, key: run?.key }],
          },
        },
      });
      const accepted = run && (await observer.inspect(run.key));
      const ownerKey = accepted?.attempt.reference?.key;
      const job = ownerKey ? jobs.get(ownerKey) : undefined;
      if (!job)
        throw new Error(
          "Expected work to reach its configured execution owner.",
        );
      expect(job.item).toBe(seed.supervisor.id);
      job.state = "completed";
      clock++;
      const restored = scheduler(peer);
      await restored.tick();
      expect(restored.inspect(scheduled.id)?.occurrences).toMatchObject([
        { id: emitted?.id, state: "admitted", ownerState: "settled" },
      ]);
      const operations = new OperationManagement({
        directory,
        scope,
        sources: [
          ...automationOperations(restored, undefined, peer.operationBinding),
          workDispatchOperations(peer),
          workOperations(observer, undefined, peer),
        ],
      });
      handles.push(() => operations.close());
      const activity = operations.list({ kind: "occurrence" }).operations;
      const general = activity.find(
        (entry) => entry.externalId === emitted?.id,
      );
      const dispatch = activity.find(
        (entry) => entry.externalId === run?.occurrenceId,
      );
      if (!general || !dispatch)
        throw new Error("Expected both recorded occurrences.");
      expect(general.links).toContainEqual({
        relation: "occurrence",
        target: dispatch.owner,
      });
      expect(
        (await operations.result({ id: dispatch.id })).result,
      ).toMatchObject({
        selected: [{ workItemId: seed.supervisor.id, key: run?.key }],
      });
      const attempts = operations.list({
        kind: "work",
        related: dispatch.owner,
      }).operations;
      expect(attempts).toMatchObject([{ key: run?.key }]);
      expect(attempts[0]?.links).toContainEqual({
        relation: "child",
        target: {
          kind: "runner_job",
          route: runnerRoute,
          id: job.reference.jobId,
        },
      });
      expect(jobs.size).toBe(4);
    } finally {
      for (const close of handles.reverse()) close();
      await rm(directory, { recursive: true, force: true });
    }
  },
  process.platform === "win32" ? 420_000 : 90_000,
);
