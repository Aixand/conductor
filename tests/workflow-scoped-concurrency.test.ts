import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, readFile, realpath, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import { expect, test, vi } from "vitest";
import { SentinelPolicy } from "../packages/core/operations/dist/sentinel.js";
import { localRunnerTransport } from "../packages/integrations/runner/dist/index.js";
import { AutomationService } from "../packages/orchestration/automation/dist/index.js";
import { scheduledWorkflow } from "../packages/orchestration/automation-host/dist/targets.js";
import { openLocalWorkflowControl } from "../packages/orchestration/workflows/dist/local.js";
import { openLocalWorkflowDefinitions } from "../packages/workflow/definitions/dist/local.js";
import { sentinelPython, startSentinel } from "./fixtures/sentinel.js";
import {
  workflowEffectOwner,
  workflowStopReceipt,
} from "./fixtures/workflow-effect-owner.js";

const execute = promisify(execFile);
const project = "fixture-project";
const scope = "workspace:scoped-concurrency";
const windows = process.platform === "win32";
const wait = windows ? 25_000 : 10_000;
const chat = {
  format: "aixand.chat-workflow",
  version: 1,
  name: "Scoped concurrency fixture",
  profile: "work",
  project_id: "00000000-0000-4000-8000-000000000020",
  origin_chat_id: "00000000-0000-4000-8000-000000000010",
  steps: [{ id: "hold", title: "Hold", instruction: "Wait for the fixture." }],
  delivery_step: "hold",
};

test.for(["conductor", "runner"] as const)(
  "%s-owned workflows occupy the same actor and route budgets as the other owner",
  { timeout: windows ? 150_000 : 75_000 },
  async (holderOwner, context) => {
    const binary = process.env.CONDUCTOR_RUNNER_BINARY;
    const irCli = process.env.CONDUCTOR_IR_CLI;
    const python = sentinelPython;
    if (!binary || !irCli || !python) return context.skip();
    const root = await mkdtemp(join(await realpath(tmpdir()), "wc-"));
    const close: (() => void | Promise<void>)[] = [];
    try {
      const sentinel = await startSentinel(root, undefined, { jobLimit: 3 });
      close.unshift(sentinel.close);
      const admin = (...args: string[]) =>
        execute(python, [
          "-m",
          "sentinel.cli",
          "--db",
          join(root, "sentinel.sqlite3"),
          ...args,
        ]);
      const setLimit = (
        dimension: "actor" | "route",
        max: number,
        target?: string,
      ) =>
        admin(
          "budget",
          "scoped-concurrency",
          "set",
          project,
          dimension,
          "--max-concurrent",
          String(max),
          "--reason",
          "Native concurrency fixture.",
          ...(target ? ["--target", target] : []),
        );
      await setLimit("actor", 1);
      await setLimit("route", 1);
      const alpha = { actor: "fixture-actor", token: sentinel.client };
      const betaActor = "scoped-beta";
      const { stdout } = await admin(
        "credential",
        "issue",
        "--project",
        project,
        "--actor",
        betaActor,
        "--role",
        "client",
      );
      const beta = {
        actor: betaActor,
        token: (JSON.parse(stdout) as { token: string }).token,
      };
      const effectSocket = join(root, "effects.sock");
      const started = new Set<string>();
      const finished = new Set<string>();
      await workflowEffectOwner(
        effectSocket,
        ({ op, args }) => {
          const id = args.job_id;
          if (op === "start") started.add(id);
          if (op === "start" || op === "inspect")
            return {
              ok: true,
              data: finished.has(id)
                ? {
                    state: "completed",
                    result: { report: "Fixture released." },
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
        },
        (cleanup) => close.unshift(cleanup),
      );
      const definitions = openLocalWorkflowDefinitions({
        directory: join(root, "definitions"),
        scope,
        irCliPath: irCli,
      });
      close.unshift(() => definitions.close());
      const contenderOwner =
        holderOwner === "conductor" ? "runner" : "conductor";
      const open = async (
        name: string,
        client: typeof alpha,
        route: string,
        owner: typeof holderOwner,
      ) => {
        const home = join(root, name);
        const child = spawn(
          binary,
          ["--home", home, "serve", "--suite-socket", effectSocket],
          {
            stdio: ["ignore", "ignore", "pipe"],
            env: {
              ...process.env,
              RUNNER_SENTINEL_URL: sentinel.url,
              RUNNER_SENTINEL_TOKEN: client.token,
              RUNNER_SENTINEL_PROJECT: project,
              RUNNER_SENTINEL_ACTOR: client.actor,
              RUNNER_SENTINEL_SCOPE: scope,
              RUNNER_SENTINEL_ROUTE: route,
              RUNNER_SENTINEL_ROOT_BUDGETS:
                owner === "runner" ? "1" : undefined,
            },
          },
        );
        let error = "";
        child.stderr.on("data", (chunk) => {
          error += chunk;
        });
        child.on("error", (cause) => {
          error += cause.message;
        });
        close.unshift(async () => {
          if (
            child.exitCode !== null ||
            child.signalCode !== null ||
            !child.pid
          )
            return;
          const exited = once(child, "exit");
          child.kill("SIGTERM");
          await exited;
        });
        const socket = join(home, "runner.sock");
        const request = localRunnerTransport(socket, 5_000);
        await vi.waitFor(
          async () => {
            if (!child.pid || child.exitCode !== null)
              throw new Error(error || "Runner exited during startup.");
            expect(await request({ op: "health" })).toMatchObject({
              protocol: 1,
            });
          },
          { timeout: wait },
        );
        const policy = new SentinelPolicy({
          url: sentinel.url,
          project,
          actor: client.actor,
          token: client.token,
        });
        const directory = join(root, `${name}-operations`);
        const host = openLocalWorkflowControl({
          directory,
          scope,
          route: { id: route, socket },
          definitions,
          jobBudget: { policy, heartbeatSeconds: 3 },
          reconcileInBackground: false,
        });
        close.unshift(() => host.close());
        return { request, control: host.control, directory, policy, route };
      };
      const routeA = "scoped-route-a";
      const routeB = "scoped-route-b";
      const holder = await open("holder", alpha, routeA, holderOwner);
      const sameActor = await open("same-actor", alpha, routeB, contenderOwner);
      const sameRoute = await open("same-route", beta, routeA, contenderOwner);
      const independent = await open(
        "independent",
        beta,
        routeB,
        contenderOwner,
      );
      const submit = (host: typeof holder, key: string) =>
        host.control.submit({ key, workflow: chat });
      const awaitStarted = (host: typeof holder, id: string) =>
        vi.waitFor(
          async () => {
            expect(await host.request({ op: "inspect", id })).toMatchObject({
              state: "running",
            });
            expect(started.has(id)).toBe(true);
          },
          { timeout: wait },
        );
      const settle = async (host: typeof holder, key: string, id: string) => {
        finished.add(id);
        await vi.waitFor(
          async () => {
            await host.control.reconcileJobBudgets();
            const observed = await host.control.lookup(key);
            expect(observed?.job).toMatchObject({ id, state: "completed" });
            const decision = observed?.reference.runDecisionId;
            if (!decision) throw new Error("The workflow has no run decision.");
            expect(await host.policy.inspectRun(decision)).toMatchObject({
              status: "succeeded",
            });
          },
          { timeout: wait },
        );
      };
      const held = await submit(holder, "held");
      await awaitStarted(holder, held.job.id);
      for (const [target, dimension] of [
        [sameActor, "actor"],
        [sameRoute, "route"],
      ] as const) {
        const key = `denied-${dimension}`;
        if (contenderOwner === "conductor") {
          await expect(submit(target, key)).rejects.toMatchObject({
            decision: {
              reason: "budget_concurrency_exhausted",
              scoped_concurrency_budgets: expect.arrayContaining([
                expect.objectContaining({
                  scope: dimension,
                  available: 0,
                  max_concurrent: 1,
                }),
                expect.objectContaining({
                  scope: dimension === "actor" ? "route" : "actor",
                  available: 1,
                }),
              ]),
            },
          });
          expect((await target.control.lookup(key))?.job).toBeNull();
        } else {
          const blocked = await submit(target, key);
          await vi.waitFor(
            async () => {
              expect(
                await target.request({ op: "inspect", id: blocked.job.id }),
              ).toMatchObject({
                state: "blocked",
                attempt_id: null,
                error: { reason: "budget_concurrency_exhausted" },
              });
            },
            { timeout: wait },
          );
        }
      }
      expect([...started]).toEqual([held.job.id]);

      const other = await submit(independent, "independent");
      await awaitStarted(independent, other.job.id);
      expect(
        await holder.request({ op: "inspect", id: held.job.id }),
      ).toMatchObject({ state: "running" });
      await settle(independent, "independent", other.job.id);

      if (contenderOwner === "runner") {
        await setLimit("route", 2, routeA);
        const override = await submit(sameRoute, "route-override");
        await awaitStarted(sameRoute, override.job.id);
        expect(
          await holder.request({ op: "inspect", id: held.job.id }),
        ).toMatchObject({ state: "running" });
        await settle(sameRoute, "route-override", override.job.id);
        await settle(holder, "held", held.job.id);
        return;
      }

      const example = (file: string) =>
        readFile(
          new URL(`../workflow/runner/examples/${file}.json`, import.meta.url),
          "utf8",
        );
      const { reference: definition } = await definitions.publish({
        definitionId: "approved",
        source: await example("verify"),
      });
      const scheduler = new AutomationService({
        directory: sameActor.directory,
        scope,
        policy: sameActor.policy,
        pollMs: 20,
        targets: {
          workflow: scheduledWorkflow({
            control: sameActor.control,
            scope,
            route: sameActor.route,
          }),
        },
      });
      close.unshift(() => scheduler.close());
      const schedule = await scheduler.createAuthorized({
        key: "scoped-retry",
        timing: { at: 0 },
        target: {
          kind: "workflow",
          reference: definition.definitionId,
          input: { definition, inputs: JSON.parse(await example("inputs")) },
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
      const occurrenceKey = `automation:${occurrence.id}`;
      expect((await sameActor.control.lookup(occurrenceKey))?.job).toBeNull();
      await settle(holder, "held", held.job.id);
      const accepted = await vi.waitFor(
        async () => {
          await sameActor.control.reconcileJobBudgets();
          await scheduler.tick();
          expect(scheduler.inspect(schedule.id)?.occurrences).toMatchObject([
            { id: occurrence.id, state: "admitted", ownerState: "settled" },
          ]);
          const result = await sameActor.control.lookup(occurrenceKey);
          expect(result?.job).toMatchObject({
            id: expect.any(String),
            state: "completed",
          });
          return result?.job?.id;
        },
        { timeout: wait },
      );
      await scheduler.tick();
      expect((await sameActor.control.lookup(occurrenceKey))?.job?.id).toBe(
        accepted,
      );
      expect(scheduler.inspect(schedule.id)?.occurrences).toHaveLength(1);
    } finally {
      try {
        for (const cleanup of close) await cleanup();
      } finally {
        await rm(root, { recursive: true, force: true });
      }
    }
  },
);
