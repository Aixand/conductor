import { execFileSync } from "node:child_process";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { expect, it } from "vitest";
import { openPrivateDatabase } from "../packages/core/operations/dist/index.js";
import { localWorkManager } from "../packages/integrations/manager-suite/dist/work-manager.js";
import {
  WorkDispatcher,
  WorkService,
} from "../packages/orchestration/work/dist/index.js";

const python = process.env.CONDUCTOR_WORK_MANAGER_TEST_PYTHON;
const fixture = fileURLToPath(
  new URL("./fixtures/work-manager.py", import.meta.url),
);

it.skipIf(!python)(
  "replays durable Work Manager wakes, drains after a slot opens and repairs an expired checkpoint",
  async () => {
    if (!python) throw new Error("Set the Work Manager fixture interpreter.");
    const directory = await mkdtemp(join(tmpdir(), "work-dispatch-events-"));
    const database = join(directory, "manager.sqlite3");
    const scope = "work:dispatch-events";
    const key = "dependency-changes";
    const cleanup: { close(): void }[] = [];
    try {
      const execute = (...args: string[]) =>
        execFileSync(python, ["-B", fixture, database, ...args], {
          encoding: "utf8",
        });
      const seed = JSON.parse(execute("seed"));
      const change = (command: string, item: string, ...args: string[]) =>
        execute(command, seed.workspace, item, ...args);
      const blocker = JSON.parse(change("block", seed.race.id));
      const otherBlocker = JSON.parse(change("block", seed.agent.id));
      const manager = localWorkManager({
        python,
        database,
        workspaceId: seed.workspace,
        actorId: seed.actor,
      });
      let failSelection = false;
      const owner = {
        ...manager,
        async prioritized(ids: string[]) {
          if (failSelection) {
            failSelection = false;
            throw Error("Interrupted selection after reading owner events");
          }
          return manager.prioritized(ids);
        },
      };
      const route = "runner:dispatch-events";
      const jobs = new Map<
        string,
        { item: string; finished: boolean; jobId: string }
      >();
      const reference = (request: string, jobId: string) => ({
        schema: "aixand.workflow-job-ref/v1" as const,
        key: request,
        operationId: request,
        route,
        jobId,
      });
      const workflows = {
        async lookup(request: string) {
          const job = jobs.get(request);
          return job
            ? {
                job: { state: job.finished ? "completed" : "running" },
                reference: reference(request, job.jobId),
              }
            : null;
        },
        async submit(command: {
          key: string;
          metadata: { "conductor.work": { workItemId: string } };
        }) {
          const previous = jobs.get(command.key);
          if (previous)
            return { reference: reference(command.key, previous.jobId) };
          const jobId = `job-${jobs.size + 1}`;
          jobs.set(command.key, {
            jobId,
            item: command.metadata["conductor.work"].workItemId,
            finished: false,
          });
          return { reference: reference(command.key, jobId) };
        },
        async result(request: string) {
          return {
            id: jobs.get(request)?.jobId,
            state: "completed",
            result: {},
            error: null,
          };
        },
      };
      const open = () => {
        const work = new WorkService({
          directory,
          scope,
          workManager: owner,
          runnerRoute: route,
          workflows,
        } as ConstructorParameters<typeof WorkService>[0]);
        const dispatcher = new WorkDispatcher({
          directory,
          scope,
          workManager: owner,
          work,
          now: () => 10_000,
        });
        cleanup.push(work, dispatcher);
        return dispatcher;
      };
      const dispatcher = open();
      dispatcher.create({
        key,
        onWorkChange: true,
        concurrency: 1,
        routes: [seed.blocked.id, seed.race.id, seed.agent.id].map(
          (workItemId) => ({
            workItemId,
            target: {
              kind: "workflow",
              reference: {
                schema: "aixand.workflow-definition-ref/v1",
                scope,
                definitionId: "report",
                digest: "a".repeat(64),
              },
            },
          }),
        ),
      });
      await dispatcher.tick(key);
      expect(jobs.size).toBe(0);
      expect(dispatcher.inspect(key)?.occurrences).toMatchObject([
        {
          eventKey: "work-manager-rescan:initial:initial",
          state: "skipped",
          receipt: { reason: "no_actionable_work" },
        },
      ]);
      const storage = openPrivateDatabase(directory, "work-dispatch.sqlite3");
      cleanup.push(storage);
      const position = () =>
        storage
          .prepare(
            "SELECT checkpoint FROM work_dispatch_event_positions WHERE scope = ? AND policy_key = ?",
          )
          .pluck()
          .get(scope, key) as string;
      const cursor = position();
      change("complete", seed.prerequisite);
      change("resolve-block", seed.race.id, blocker.id);
      const page = await manager.dispatchEvents(cursor);
      expect(page.eventIds).toHaveLength(2);
      failSelection = true;
      await expect(dispatcher.tick(key)).rejects.toThrow(
        "Interrupted selection",
      );
      expect(jobs.size).toBe(0);
      expect(position()).not.toBe(cursor);
      expect(
        dispatcher
          .inspect(key)
          ?.occurrences.filter((entry) => entry.state === "pending")
          .map((entry) => entry.eventKey),
      ).toEqual(page.eventIds.map((id) => `work-manager:${id}`));
      dispatcher.close();
      cleanup.splice(cleanup.indexOf(dispatcher), 1);
      const resumed = open();
      const peer = open();
      await Promise.all([resumed.tick(key), peer.tick(key)]);
      expect(jobs.size).toBe(1);
      await resumed.tick(key);
      expect(jobs.size).toBe(1);
      const first = [...jobs.values()][0];
      if (!first) throw Error("Expected the first eligible item to launch");
      first.finished = true;
      await resumed.tick(key);
      expect(new Set([...jobs.values()].map(({ item }) => item))).toEqual(
        new Set([seed.blocked.id, seed.race.id]),
      );
      expect(jobs.size).toBe(2);

      storage
        .prepare(
          "UPDATE work_dispatch_event_positions SET checkpoint = ? WHERE scope = ? AND policy_key = ?",
        )
        .run(cursor, scope, key);
      await resumed.tick(key);
      for (const id of page.eventIds)
        expect(
          resumed
            .inspect(key)
            ?.occurrences.filter(
              ({ eventKey }) => eventKey === `work-manager:${id}`,
            ),
        ).toHaveLength(1);

      for (const job of jobs.values()) job.finished = true;
      await resumed.tick(key);
      expect(jobs.size).toBe(2);
      change("resolve-block", seed.agent.id, otherBlocker.id);
      change("prune-events", seed.agent.id);
      await resumed.tick(key);
      expect(resumed.inspect(key)?.occurrences).toContainEqual(
        expect.objectContaining({
          eventKey: expect.stringMatching(
            /^work-manager-rescan:EVENT_CURSOR_EXPIRED:/,
          ),
          state: "admitted",
          receipt: {
            selected: [expect.objectContaining({ workItemId: seed.agent.id })],
            reason: null,
          },
        }),
      );
      expect(jobs.size).toBe(3);
      expect(
        [...jobs.values()].filter(({ item }) => item === seed.agent.id),
      ).toHaveLength(1);
      const stopped = resumed.cancel(key);
      expect(stopped?.schedule?.enabled).toBe(false);
      await resumed.tick(key);
      expect(resumed.inspect(key)?.occurrences).toEqual(stopped?.occurrences);
    } finally {
      for (const resource of cleanup.reverse()) resource.close();
      await rm(directory, { recursive: true, force: true });
    }
  },
  process.platform === "win32" ? 360_000 : 120_000,
);
