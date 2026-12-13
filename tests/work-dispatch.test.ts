import { execFileSync } from "node:child_process";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { expect, it } from "vitest";
import { localWorkManager } from "../packages/integrations/manager-suite/dist/work-manager.js";
import { AutomationService } from "../packages/orchestration/automation/dist/index.js";
import { scheduledWork } from "../packages/orchestration/automation-host/dist/targets.js";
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

const python = process.env.CONDUCTOR_WORK_MANAGER_TEST_PYTHON;
const fixture = fileURLToPath(
  new URL("./fixtures/work-manager.py", import.meta.url),
);

it.skipIf(!python || process.platform === "win32")(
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
  90_000,
);
