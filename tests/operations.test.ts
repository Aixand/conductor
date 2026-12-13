import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import fc from "fast-check";
import { expect, it, vi } from "vitest";
import {
  OperationJournal,
  type OperationSnapshot,
  OperationViewError,
  openPrivateDatabase,
  operationView,
  operationViewJsonSchema,
} from "../packages/core/operations/dist/index.js";
import {
  AutomationService,
  type AutomationTarget,
} from "../packages/orchestration/automation/dist/index.js";
import { operationEventSource } from "../packages/orchestration/operation-management/dist/automation-source.js";
import {
  OperationManagement,
  type OperationSource,
} from "../packages/orchestration/operation-management/dist/index.js";

async function disposable(use: (directory: string) => Promise<void>) {
  const directory = await mkdtemp(join(tmpdir(), "unified-operations-"));
  try {
    await use(directory);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
}

function owner(binding = "fixture:runner") {
  const snapshot: OperationSnapshot = {
    key: "submit",
    owner: { kind: "runner_submission", route: binding, id: "owner-key" },
    externalId: "same-id",
    phase: "running",
    ownerState: "running",
    admitted: true,
    settled: false,
    result: "pending",
    links: [
      {
        relation: "target",
        target: { kind: "runner_job", route: binding, id: "same-id" },
      },
    ],
  };
  const feed = [{ cursor: 1, snapshot: { ...snapshot } }];
  const state = {
    unavailable: false,
    lost: false,
    result: { exact: "same-id" },
  };
  const controls = new Set<string>();
  const source: OperationSource = {
    kind: "workflow",
    binding,
    changes: (after, limit) =>
      feed.filter(({ cursor }) => cursor > after).slice(0, limit),
    observe: vi.fn(async () => {
      if (state.unavailable)
        throw new OperationViewError(
          "runner_connection",
          "The fixture is offline.",
        );
      return { ...snapshot };
    }),
    result: () => {
      if (state.unavailable)
        throw new OperationViewError(
          "runner_connection",
          "The fixture is offline.",
        );
      return state.result;
    },
    cancel: vi.fn(async (_view, key) => {
      const already = controls.has(key);
      controls.add(key);
      if (!already && state.lost)
        throw new OperationViewError(
          "runner_connection",
          "Lost cancellation reply.",
        );
    }),
  };
  return { source, snapshot, state, feed, controls };
}

it("retains exact owner identities, replays cancellation after restart and preserves results on outage", async () => {
  await disposable(async (directory) => {
    const left = owner();
    const right = owner("fixture:another-runner");
    const options = {
      directory,
      scope: "project:alpha",
      sources: [left.source, right.source],
    };
    let service = new OperationManagement(options);
    const outsider = new OperationManagement({
      ...options,
      scope: "project:outside",
      sources: [],
    });
    try {
      const first = service.list({ limit: 1 });
      const [operation] = first.operations;
      if (!operation || first.nextAfter === null)
        throw new Error("Expected a first operation and continuation.");
      expect(
        service.list({ after: first.nextAfter }).operations[0],
      ).toMatchObject({
        externalId: operation.externalId,
        id: expect.not.stringMatching(operation.id),
      });
      expect(
        service.list({ related: operation.links[0]?.target }).operations,
      ).toHaveLength(1);
      expect(() => outsider.recorded(operation.id)).toThrow(
        expect.objectContaining({ code: "not_found" }),
      );

      const initial = await service.inspect(operation.id);
      left.state.lost = true;
      const request = {
        id: initial.id,
        key: "cancel-once",
        expectedRevision: initial.revision,
      };
      expect(await service.cancel(request)).toMatchObject({
        receipt: { state: "uncertain", code: "runner_connection" },
        operation: { phase: "running", settled: false },
      });
      service.close();
      service = new OperationManagement(options);
      expect(await service.cancel(request)).toMatchObject({
        receipt: { state: "acknowledged" },
        operation: { phase: "running", settled: false },
      });
      expect(left.controls.size).toBe(1);
      expect(service.controlHistory({ id: initial.id })).toMatchObject({
        controls: [
          {
            key: request.key,
            revision: request.expectedRevision,
            receipt: { state: "acknowledged" },
          },
        ],
        nextAfter: null,
      });
      expect(left.source.cancel).toHaveBeenCalledTimes(2);
      expect(right.source.cancel).not.toHaveBeenCalled();
      expect(
        await service.wait({
          id: initial.id,
          condition: "settled",
          timeoutMs: 10,
        }),
      ).toMatchObject({
        timedOut: true,
        operation: { phase: "running", settled: false },
      });
      Object.assign(left.snapshot, {
        phase: "cancelled",
        ownerState: "cancelled",
        settled: true,
        result: "available",
      });
      expect(
        await service.wait({
          id: initial.id,
          condition: "settled",
          timeoutMs: 500,
        }),
      ).toMatchObject({
        timedOut: false,
        operation: {
          phase: "cancelled",
          cancellation: { state: "acknowledged" },
        },
      });
      expect(await service.result({ id: initial.id })).toMatchObject({
        result: { exact: "same-id" },
      });
      // A delayed running observation cannot replace an accepted terminal outcome.
      left.snapshot.phase = "running";
      left.snapshot.settled = false;
      expect(await service.inspect(initial.id)).toMatchObject({
        phase: "cancelled",
        settled: true,
      });
      left.state.unavailable = true;
      expect(await service.result({ id: initial.id })).toMatchObject({
        retained: true,
        result: { exact: "same-id" },
        operation: {
          phase: "cancelled",
          availability: { state: "unavailable", code: "runner_connection" },
        },
      });
      const events = service.events({ id: initial.id }).events;
      expect(
        events
          .filter((event) => event.type === "cancellation")
          .map((event) => event.operation.cancellation?.state),
      ).toEqual(["requested", "uncertain", "acknowledged"]);
    } finally {
      service.close();
      outsider.close();
    }
  });
});

it("installs the observer feed over an existing owner journal and retains its exact bindings", async () => {
  await disposable(async (directory) => {
    const identity = {
      scope: "previous",
      kind: "workflow",
      key: "first-submit",
    };
    const route = {
      owner: "runner",
      route: "runner:original",
      ownerKey: "external-key",
    };
    const original = new OperationJournal(directory);
    const pending = original.admit(identity, route, { digest: "same-intent" });
    const bound = original.bind(
      identity,
      route,
      route.ownerKey,
      "previous-job",
    );
    original.close();

    const previous = openPrivateDatabase(directory, "operations.sqlite3");
    previous.exec(`DROP TRIGGER operations_operation_insert;
      DROP TRIGGER operations_operation_update;
      DROP TABLE operation_feed;`);
    previous.close();

    const reopened = new OperationJournal(directory);
    try {
      expect(
        reopened.admit(identity, route, { digest: "same-intent" }),
      ).toEqual(bound);
      expect(() =>
        reopened.admit(identity, route, { digest: "changed-intent" }),
      ).toThrow(expect.objectContaining({ code: "conflict" }));
      const [change] = reopened.changes(
        identity.scope,
        identity.kind,
        route,
        0,
        10,
      );
      expect(change?.key).toBe(identity.key);
      expect(JSON.parse(change?.evidence ?? "{}")).toMatchObject({
        operationId: pending.id,
        ownerKey: route.ownerKey,
        jobId: "previous-job",
      });
      expect(
        reopened.changes("another-scope", identity.kind, route, 0, 10),
      ).toEqual([]);
      expect(
        reopened.changes(
          identity.scope,
          identity.kind,
          route,
          change?.sequence ?? 0,
          10,
        ),
      ).toEqual([]);
    } finally {
      reopened.close();
    }
  });
});

it("keeps a recoverable Runner outcome distinct from a confirmed final result", async () => {
  await disposable(async (directory) => {
    const fixture = owner();
    const service = new OperationManagement({
      directory,
      scope: "reconciliation",
      sources: [fixture.source],
    });
    try {
      const selected = service.list().operations[0];
      if (!selected) throw new Error("Expected a Runner submission.");
      expect(operationView.parse(selected)).toEqual(selected);
      expect(operationViewJsonSchema()).toMatchObject({
        properties: { schema: { const: "conductor.operation/v1" } },
      });
      Object.assign(fixture.snapshot, {
        phase: "uncertain",
        ownerState: "uncertain",
        ownerRevision: 1,
        settled: true,
        reconcilable: true,
        result: "available",
      });
      fixture.state.result = { exact: "unresolved" };
      expect(await service.result({ id: selected.id })).toMatchObject({
        operation: { settled: true, reconcilable: true, phase: "uncertain" },
        result: { exact: "unresolved" },
      });
      fixture.state.unavailable = true;
      expect(await service.result({ id: selected.id })).toMatchObject({
        retained: true,
        result: { exact: "unresolved" },
      });
      fixture.state.unavailable = false;
      const source = operationEventSource(service);
      const subscription = source.validate({
        kind: "conductor-operation",
        reference: selected.id,
      });
      const delivered = await source.observe(subscription, null);
      Object.assign(fixture.snapshot, {
        phase: "completed",
        ownerState: "completed",
        ownerRevision: 2,
        reconcilable: undefined,
      });
      fixture.state.result = { exact: "confirmed" };
      expect(
        await source.observe(subscription, delivered.checkpoint),
      ).toMatchObject({
        events: [{ data: { phase: "completed" } }],
      });
      expect(await service.result({ id: selected.id })).toMatchObject({
        operation: { settled: true, phase: "completed" },
        result: { exact: "confirmed" },
      });
      fixture.state.unavailable = true;
      expect(await service.result({ id: selected.id })).toMatchObject({
        retained: true,
        result: { exact: "confirmed" },
      });
    } finally {
      service.close();
    }
  });
});

it("preserves replay order and bounded retention across repeated imports and reopen", async () => {
  await fc.assert(
    fc.asyncProperty(
      fc.array(fc.boolean(), { minLength: 2, maxLength: 16 }),
      async (reopen) => {
        await disposable(async (directory) => {
          const fixture = owner();
          const options = {
            directory,
            scope: "project:replay",
            sources: [fixture.source],
            retention: 3,
          };
          let service = new OperationManagement(options);
          try {
            for (const [index, reset] of reopen.entries()) {
              if (reset) {
                service.close();
                service = new OperationManagement(options);
              }
              fixture.feed.push({
                cursor: index + 2,
                snapshot: {
                  ...fixture.snapshot,
                  ownerState: `progress-${index}`,
                },
              });
              service.list();
              service.synchronize();
            }
            const page = service.events({ after: 0, limit: 2 });
            const tail = service.events({ after: page.nextAfter }).events;
            const sequences = [...page.events, ...tail].map(
              ({ sequence }) => sequence,
            );
            expect(sequences).toEqual(
              [...new Set(sequences)].sort((left, right) => left - right),
            );
            expect(sequences).toHaveLength(3);
            expect(tail.at(-1)?.operation.ownerState).toBe(
              `progress-${reopen.length - 1}`,
            );
            if (reopen.length > 2) expect(page.gap?.reason).toBe("retention");
            expect(service.list().operations).toHaveLength(1);
          } finally {
            service.close();
          }
        });
      },
    ),
    { numRuns: 12 },
  );
});

it("feeds retained operation events into Automation once across scheduler reopen", async () => {
  await disposable(async (directory) => {
    const fixture = owner();
    const operations = new OperationManagement({
      directory,
      scope: "project:lifecycle",
      sources: [fixture.source],
    });
    const [recorded] = operations.list().operations;
    if (!recorded) throw new Error("Expected a recorded operation.");
    let now = 1000;
    const target: AutomationTarget = {
      validate: (spec) => ({ ...spec, route: "target:fixture" }),
      inspect: async () => ({ state: "absent" }),
      admit: vi.fn(async () => ({
        state: "settled",
        receipt: { admitted: true },
      })),
    };
    const options = {
      directory,
      scope: "project:schedule",
      now: () => now,
      pollMs: 1,
      sources: { "conductor-operation": operationEventSource(operations) },
      targets: { fixture: target },
    };
    let automation = new AutomationService(options);
    try {
      const schedule = automation.create({
        key: "on-settlement",
        target: { kind: "fixture", reference: "trigger" },
        event: {
          source: { kind: "conductor-operation", reference: recorded.id },
          where: [{ op: "equals", path: ["phase"], value: "completed" }],
        },
      });
      expect(await automation.tick()).toBe(0);
      Object.assign(fixture.snapshot, {
        phase: "completed",
        ownerState: "completed",
        settled: true,
        result: "available",
      });
      now++;
      expect(await automation.tick()).toBe(1);
      automation.close();
      automation = new AutomationService(options);
      now++;
      expect(await automation.tick()).toBe(0);
      expect(target.admit).toHaveBeenCalledTimes(1);
      expect(
        automation.inspect(schedule.id)?.occurrences.map(({ state }) => state),
      ).toEqual(["skipped", "admitted"]);
    } finally {
      automation.close();
      operations.close();
    }
  });
});
