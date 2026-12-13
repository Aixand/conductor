import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import fc from "fast-check";
import { expect, it, vi } from "vitest";
import { openPrivateDatabase } from "../packages/core/operations/dist/index.js";
import {
  type AutomationInvocation,
  type AutomationObservation,
  AutomationScheduler,
  AutomationService,
  type AutomationSource,
  type AutomationTarget,
} from "../packages/orchestration/automation/dist/index.js";

const scope = "automation:fixture";
const target = { kind: "fixture", reference: "approved" };

async function withDirectory(run: (directory: string) => Promise<void>) {
  const directory = await mkdtemp(join(tmpdir(), "automation-"));
  try {
    await run(directory);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
}

function owner() {
  const records = new Map<string, AutomationObservation>();
  const target: AutomationTarget = {
    validate: (input) => ({ ...input, route: "fixture:v1" }),
    inspect: vi.fn(async ({ key }) => records.get(key) ?? { state: "absent" }),
    admit: vi.fn(async (invocation) => {
      const result = {
        state: "settled",
        receipt: { key: invocation.key },
      } as const;
      records.set(invocation.key, result);
      return result;
    }),
  };
  return { target, records };
}

it("retains pinned revisions and scopes schedule management through restart", async () => {
  await withDirectory(async (directory) => {
    const fixture = owner();
    const options = {
      directory,
      scope,
      targets: { fixture: fixture.target },
      now: () => 20,
    };
    const first = new AutomationService(options);
    const input = {
      key: "create",
      timing: { at: 30 },
      target: { ...target, input: { a: 1, b: true } },
    };
    const receipt = first.create(input);
    expect(
      first.create({
        ...input,
        target: { ...target, input: { b: true, a: 1 } },
      }),
    ).toEqual(receipt);
    expect(() => first.create({ ...input, timing: { at: 31 } })).toThrow();
    expect(await first.tick()).toBe(0);
    first.close();
    const second = new AutomationService(options);
    const outsider = new AutomationService({
      ...options,
      scope: "automation:outside",
    });
    try {
      expect(outsider.inspect(receipt.id)).toBeNull();
      expect(outsider.list()).toEqual([]);
      expect(() => outsider.cancel(receipt.id, 1)).toThrow();
      const revised = second.revise({
        id: receipt.id,
        expectedRevision: 1,
        timing: { at: 35 },
        concurrency: 2,
      });
      expect(revised).toMatchObject({
        revision: 2,
        concurrency: 2,
        nextDue: 35,
      });
      expect(() => second.setEnabled(receipt.id, 1, false)).toThrow(
        /revision/i,
      );
      expect(second.setEnabled(receipt.id, 2, false)).toMatchObject({
        enabled: false,
        revision: 3,
      });
      expect(second.setEnabled(receipt.id, 3, true)).toMatchObject({
        enabled: true,
        revision: 4,
        nextDue: 35,
      });
      expect(second.cancel(receipt.id, 4)).toMatchObject({
        cancelled: true,
        revision: 5,
        nextDue: null,
      });
      expect(() => second.setEnabled(receipt.id, 5, true)).toThrow(
        /cancelled/i,
      );
    } finally {
      outsider.close();
      second.close();
    }
  });
});

it("admits a delayed one-shot only after its retained deadline across restart", async () => {
  await withDirectory(async (directory) => {
    let now = 100;
    const fixture = owner();
    const options = {
      directory,
      scope,
      targets: { fixture: fixture.target },
      now: () => now,
    };
    const first = new AutomationService(options);
    const { id } = first.create({
      key: "delayed",
      timing: { at: 500 },
      target,
    });
    first.close();

    const restored = new AutomationService(options);
    try {
      now = 499;
      expect(await restored.tick()).toBe(0);
      now = 500;
      expect(await restored.tick()).toBe(1);
      now = 1000;
      expect(await restored.tick()).toBe(0);
      expect(restored.inspect(id)).toMatchObject({
        schedule: { nextDue: null },
        occurrences: [{ dueAt: 500, state: "admitted" }],
      });
      expect(fixture.target.admit).toHaveBeenCalledTimes(1);
    } finally {
      restored.close();
    }
  });
});

it("checks disable at the dispatch boundary and recovers a submitted owner operation after a lost reply", async () => {
  await withDirectory(async (directory) => {
    let now = 1_000;
    const fixture = owner();
    let unblock: (() => void) | undefined;
    let entered: (() => void) | undefined;
    const inspecting = new Promise<void>((resolve) => {
      entered = resolve;
    });
    const release = new Promise<void>((resolve) => {
      unblock = resolve;
    });
    let inspectCalls = 0;
    const inspect = fixture.target.inspect;
    fixture.target.inspect = async (invocation) => {
      if (++inspectCalls === 1) {
        entered?.();
        await release;
      }
      return inspect(invocation);
    };
    const admit = vi.fn(
      async ({ key }: AutomationInvocation): Promise<AutomationObservation> => {
        fixture.records.set(key, { state: "active", receipt: { key } });
        throw Object.assign(new Error("Lost owner reply"), {
          code: "reply_lost",
        });
      },
    );
    fixture.target.admit = admit;
    const options = {
      directory,
      scope,
      targets: { fixture: fixture.target },
      now: () => now,
      pollMs: 1,
    };
    let service = new AutomationService(options);
    const peer = new AutomationService(options);
    try {
      const { id } = service.create({
        key: "interval",
        timing: { at: now, intervalSeconds: 30 },
        target,
      });
      const tick = service.tick();
      await inspecting;
      expect(await peer.tick()).toBe(0);
      peer.setEnabled(id, 1, false);
      unblock?.();
      await tick;
      expect(admit).not.toHaveBeenCalled();
      expect(peer.inspect(id)?.occurrences).toMatchObject([
        {
          state: "skipped",
          receipt: { reason: "schedule_disabled" },
        },
      ]);
      peer.setEnabled(id, 2, true);
      now = 31_000;
      expect(await service.tick()).toBe(1);
      expect(admit).toHaveBeenCalledTimes(1);
      const invocation = admit.mock.calls[0]?.[0];
      if (!invocation) throw new Error("Expected a stable invocation key.");
      expect(service.inspect(id)?.occurrences.at(-1)).toMatchObject({
        state: "uncertain",
        detail: "reply_lost",
        revision: 3,
      });
      service.close();
      service = new AutomationService(options);
      now = 100_000;
      await Promise.all([service.tick(), peer.tick()]);
      expect(admit).toHaveBeenCalledTimes(1);
      expect(peer.inspect(id)?.occurrences).toContainEqual(
        expect.objectContaining({
          id: invocation.occurrenceId,
          state: "admitted",
          ownerState: "active",
          receipt: { key: invocation.key },
        }),
      );
      expect(peer.inspect(id)?.occurrences.at(-1)).toMatchObject({
        state: "pending",
        coalesced: 1,
      });
      fixture.records.set(invocation.key, {
        state: "settled",
        receipt: { key: invocation.key },
      });
      now += 1;
      await peer.tick();
      await peer.tick();
      expect(admit).toHaveBeenCalledTimes(2);
      expect(admit.mock.calls[1]?.[0].key).not.toBe(invocation.key);
      expect(peer.inspect(id)?.schedule.nextDue).toBe(121_000);
    } finally {
      peer.close();
      service.close();
    }
  });
});

it("keeps the original occurrence when rescheduled for an already materialized instant", async () => {
  await withDirectory(async (directory) => {
    const fixture = owner();
    const scheduler = new AutomationService({
      directory,
      scope,
      targets: { fixture: fixture.target },
      now: () => 30_000,
    });
    try {
      const timing = { at: 30_000 };
      const { id } = scheduler.create({ key: "same-instant", target, timing });
      expect(await scheduler.tick()).toBe(1);
      const original = scheduler.inspect(id)?.occurrences;
      scheduler.revise({
        id,
        expectedRevision: 1,
        timing: { ...timing, intervalSeconds: 30 },
      });
      expect(await scheduler.tick()).toBe(0);
      expect(scheduler.inspect(id)).toMatchObject({
        schedule: { revision: 2, nextDue: 60_000 },
        occurrences: original,
      });
      expect(fixture.target.admit).toHaveBeenCalledTimes(1);
    } finally {
      scheduler.close();
    }
  });
});

it("reconciles a late owner acceptance across cancellation and lease expiry", async () => {
  await withDirectory(async (directory) => {
    let now = 10;
    const fixture = owner();
    const admitted = fixture.target.admit;
    const entered = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    fixture.target.admit = vi.fn(async (invocation) => {
      entered.resolve();
      await release.promise;
      return admitted(invocation);
    });
    const options = {
      directory,
      scope,
      targets: { fixture: fixture.target },
      now: () => now,
      leaseMs: 5,
      pollMs: 1,
    };
    const worker = new AutomationService(options);
    const replacement = new AutomationService(options);
    const { id } = worker.create({
      key: "pending-reply",
      target,
      timing: { at: now },
    });
    const firstTick = worker.tick();
    try {
      await entered.promise;
      replacement.cancel(id, 1);
      now += 6;
      expect(await replacement.tick()).toBe(1);
      expect(replacement.inspect(id)?.occurrences).toMatchObject([
        { state: "uncertain", detail: "schedule_changed_during_dispatch" },
      ]);
      release.resolve();
      await firstTick;
      now++;
      expect(await replacement.tick()).toBe(1);
      expect(replacement.inspect(id)?.occurrences).toMatchObject([
        { state: "admitted", ownerState: "settled" },
      ]);
      expect(fixture.target.admit).toHaveBeenCalledTimes(1);
    } finally {
      release.resolve();
      await firstTick;
      replacement.close();
      worker.close();
    }
  });
});

it("shares an owner concurrency limit across schedules and scheduler processes", async () => {
  await withDirectory(async (directory) => {
    let now = 10;
    const fixture = owner();
    fixture.target.admit = vi.fn(async ({ key }) => {
      const observed = { state: "active", receipt: { key } } as const;
      fixture.records.set(key, observed);
      return observed;
    });
    const options = {
      directory,
      scope,
      targets: { fixture: fixture.target },
      targetLimits: { fixture: 1 },
      now: () => now,
      pollMs: 1,
    };
    const first = new AutomationService(options);
    const second = new AutomationService(options);
    try {
      const timing = { at: now };
      const a = first.create({ key: "slot-a", target, timing });
      const b = first.create({
        key: "slot-b",
        target: { ...target, reference: "other-input" },
        timing,
      });
      await Promise.all([first.tick(), second.tick()]);
      expect(fixture.target.admit).toHaveBeenCalledTimes(1);
      const [active, pending] = [first.inspect(a.id), second.inspect(b.id)]
        .flatMap((view) => view?.occurrences ?? [])
        .sort((left, right) => left.state.localeCompare(right.state));
      expect(active?.state).toBe("admitted");
      expect(pending?.state).toBe("pending");
      const key = `automation:${active?.id}`;
      fixture.records.set(key, { state: "settled", receipt: { key } });
      now++;
      await second.tick();
      await first.tick();
      expect(fixture.target.admit).toHaveBeenCalledTimes(2);
    } finally {
      first.close();
      second.close();
    }
  });
});

it("repairs an expired dispatch claim using the original owner key", async () => {
  await withDirectory(async (directory) => {
    let now = 500;
    const fixture = owner();
    const options = {
      directory,
      scope,
      targets: { fixture: fixture.target },
      now: () => now,
    };
    const service = new AutomationService(options);
    const { id } = service.create({ key: "once", timing: { at: now }, target });
    const db = openPrivateDatabase(directory, "automation.sqlite3");
    try {
      const scheduler = new AutomationScheduler(db, scope, () => now);
      scheduler.take(id);
      const claim = scheduler.claim(10);
      if (!claim?.lease) throw Error("Expected an occurrence claim.");
      expect(scheduler.begin(claim.id, claim.lease)).toBe(true);
      fixture.records.set(`automation:${claim.id}`, {
        state: "settled",
        receipt: { accepted: true },
      });
      now += 11;
      expect(await service.tick()).toBe(1);
      expect(fixture.target.admit).not.toHaveBeenCalled();
      expect(service.inspect(id)?.occurrences).toMatchObject([
        { id: claim.id, state: "admitted", receipt: { accepted: true } },
      ]);
    } finally {
      service.close();
      db.close();
    }
  });
});

it("records condition skips and source gaps and deduplicates replay and feedback across restart", async () => {
  await withDirectory(async (directory) => {
    let now = 100;
    const targetOwner = owner();
    let eventSchedule = "";
    const observe = vi.fn(async (_source, checkpoint) => ({
      checkpoint: "position-2",
      ...(checkpoint && { gap: "owner_retention_advanced" }),
      events: [
        { id: "false", data: { state: "ignored" }, lineage: [] },
        {
          id: "active",
          data: { state: "approved", flags: [true] },
          lineage: [],
        },
        {
          id: "feedback",
          data: { state: "approved", flags: [true] },
          lineage: [eventSchedule],
        },
      ],
    })) as AutomationSource["observe"];
    const source: AutomationSource = {
      validate: (value) => ({ ...value, route: "fixture:events" }),
      observe,
    };
    const options = {
      directory,
      scope,
      targets: { fixture: targetOwner.target },
      sources: { fixture: source },
      now: () => now,
      pollMs: 1,
    };
    let service = new AutomationService(options);
    try {
      const receipt = service.create({
        key: "approved-event",
        target,
        event: {
          source: { kind: "fixture", reference: "approved-events" },
          where: [
            { op: "equals", path: ["state"], value: "approved" },
            { op: "exists", path: ["flags", "0"] },
          ],
        },
      });
      eventSchedule = receipt.id;
      expect(receipt.nextDue).toBeNull();
      expect(await service.tick()).toBe(1);
      expect(service.inspect(eventSchedule)?.occurrences).toMatchObject([
        {
          state: "skipped",
          event: { id: "false" },
          eventDecision: { state: "skipped", reason: "condition_false" },
          receipt: { reason: "condition_false", clause: 0 },
        },
        {
          state: "admitted",
          event: { id: "active" },
          eventDecision: { state: "matched" },
        },
        {
          state: "skipped",
          event: { id: "feedback" },
          receipt: { reason: "event_feedback_loop" },
        },
      ]);
      expect(targetOwner.target.admit).toHaveBeenCalledTimes(1);
      service.close();
      service = new AutomationService(options);
      now++;
      expect(await service.tick()).toBe(0);
      expect(observe).toHaveBeenLastCalledWith(expect.anything(), "position-2");
      const replayed = service.inspect(eventSchedule);
      expect(replayed?.occurrences).toHaveLength(4);
      expect(replayed?.occurrences.at(-1)).toMatchObject({
        state: "skipped",
        receipt: { reason: "event_gap", detail: "owner_retention_advanced" },
      });
      service.revise({
        id: eventSchedule,
        expectedRevision: 1,
        event: {
          source: { kind: "fixture", reference: "approved-events" },
          where: [{ op: "equals", path: ["state"], value: "ignored" }],
        },
      });
      now++;
      expect(await service.tick()).toBe(0);
      const history = service.inspect(eventSchedule)?.occurrences;
      expect(history).toHaveLength(4);
      expect(history?.[1]).toMatchObject({
        revision: 1,
        eventDecision: { state: "matched" },
        eventRule: {
          where: [{ op: "equals", value: "approved" }, { op: "exists" }],
        },
      });
      expect(targetOwner.target.admit).toHaveBeenCalledTimes(1);
    } finally {
      service.close();
    }
  });
});

it("keeps one accepted key per due occurrence across arbitrary wall-clock adjustments", async () => {
  await fc.assert(
    fc.asyncProperty(
      fc.array(fc.integer({ min: -50_000, max: 140_000 }), {
        minLength: 1,
        maxLength: 16,
      }),
      async (moves) =>
        withDirectory(async (directory) => {
          let now = 0;
          const fixture = owner();
          const service = new AutomationService({
            directory,
            scope,
            now: () => now,
            targets: { fixture: fixture.target },
          });
          try {
            const { id } = service.create({
              key: "clock",
              timing: { at: 30_000, intervalSeconds: 30 },
              target,
            });
            for (const move of moves) {
              now = Math.max(0, now + move);
              await service.tick();
            }
            const snapshot = service.inspect(id);
            const due = snapshot?.occurrences.map(({ dueAt }) => dueAt) ?? [];
            expect(due).toEqual([...new Set(due)].sort((a, b) => a - b));
            expect(due.every((at) => at > 0 && at % 30_000 === 0)).toBe(true);
            expect(fixture.target.admit).toHaveBeenCalledTimes(due.length);
            expect(fixture.records.size).toBe(due.length);
            expect(snapshot?.schedule.nextDue).toBeGreaterThan(due.at(-1) ?? 0);
          } finally {
            service.close();
          }
        }),
    ),
    { numRuns: 25 },
  );
});
