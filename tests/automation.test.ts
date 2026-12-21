import { execFileSync } from "node:child_process";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import fc from "fast-check";
import { expect, it, vi } from "vitest";
import {
  canonicalDigest,
  openPrivateDatabase,
} from "../packages/core/operations/dist/index.js";
import {
  SentinelPolicy,
  SentinelPolicyError,
} from "../packages/core/operations/dist/sentinel.js";
import {
  type AutomationInvocation,
  type AutomationObservation,
  AutomationScheduler,
  AutomationService,
  type AutomationSource,
  type AutomationTarget,
  inActiveWindow,
  scheduleActiveWindow,
} from "../packages/orchestration/automation/dist/index.js";
import {
  installScheduleReview,
  sentinelPython,
  startSentinel,
} from "./fixtures/sentinel.js";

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
    inspect: vi.fn<AutomationTarget["inspect"]>(
      async ({ key }) => records.get(key) ?? { state: "absent" },
    ),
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

it("checks overnight and daylight-saving windows against local clock time", () => {
  const window = scheduleActiveWindow.parse({
    timeZone: "America/New_York",
    start: "01:15",
    end: "02:00",
  });
  const allows = (instant: string) =>
    inActiveWindow(window, Date.parse(instant));
  expect(allows("2026-11-01T05:14:59Z")).toBe(false);
  expect(allows("2026-11-01T05:15:00Z")).toBe(true);
  expect(allows("2026-11-01T06:15:00Z")).toBe(true);
  expect(allows("2026-11-01T07:00:00Z")).toBe(false);
  const gap = { ...window, start: "02:00", end: "03:00" };
  expect(inActiveWindow(gap, Date.parse("2026-03-08T06:59:59Z"))).toBe(false);
  expect(inActiveWindow(gap, Date.parse("2026-03-08T07:00:00Z"))).toBe(false);
  const overnight = { ...window, start: "22:00", end: "04:00" };
  expect(inActiveWindow(overnight, Date.parse("2026-11-01T02:00:00Z"))).toBe(
    true,
  );
  expect(inActiveWindow(overnight, Date.parse("2026-11-01T07:30:00Z"))).toBe(
    true,
  );
  expect(inActiveWindow(overnight, Date.parse("2026-11-01T09:00:00Z"))).toBe(
    false,
  );
  expect(
    scheduleActiveWindow.safeParse({ ...window, timeZone: "bad/zone" }).success,
  ).toBe(false);
  expect(
    scheduleActiveWindow.safeParse({ ...window, end: window.start }).success,
  ).toBe(false);
});

it("bounds overdue timer rows across scheduler connections and honours skip grace", async () => {
  await withDirectory(async (directory) => {
    const one = openPrivateDatabase(directory, "timer-policy.sqlite3");
    const two = openPrivateDatabase(directory, "timer-policy.sqlite3");
    let now = 300_000;
    const first = new AutomationScheduler(one, scope, () => now);
    const peer = new AutomationScheduler(two, scope, () => now);
    try {
      const replay = first.create({
        timing: {
          at: 0,
          intervalSeconds: 30,
          missed: { mode: "replay", limit: 2 },
        },
        target,
      });
      first.take(replay.id);
      peer.take(replay.id);
      const initial = peer.history(replay.id);
      expect(initial).toMatchObject([
        {
          state: "skipped",
          receipt: { count: 9, fromDueAt: 0, throughDueAt: 240_000 },
        },
        { state: "pending", dueAt: 270_000 },
        { state: "pending", dueAt: 300_000 },
      ]);

      now = 390_000;
      peer.take(replay.id);
      first.take(replay.id);
      const after = first.history(replay.id);
      expect(after.slice(0, 3)).toEqual(initial);
      expect(after.slice(3)).toMatchObject([
        {
          state: "skipped",
          receipt: { count: 3, fromDueAt: 330_000, throughDueAt: 390_000 },
        },
      ]);
      expect(first.inspect(replay.id)?.nextDue).toBe(420_000);

      const onTime = first.create({
        timing: { at: now - 1_000, missed: { mode: "skip", graceSeconds: 1 } },
        target,
      });
      const late = first.create({
        timing: { at: now - 1_001, missed: { mode: "skip", graceSeconds: 1 } },
        target,
      });
      expect(peer.take(onTime.id)).toMatchObject({ state: "pending" });
      expect(peer.take(late.id)).toBeNull();
      expect(first.history(late.id)).toMatchObject([
        {
          state: "skipped",
          detail: "missed_occurrences",
          receipt: { count: 1 },
        },
      ]);
    } finally {
      two.close();
      one.close();
    }
  });
});

it("expires a pending occurrence even while the target has no dispatch capacity", async () => {
  await withDirectory(async (directory) => {
    const fixture = owner();
    let now = 1_000;
    const admit = vi.fn(async (invocation: AutomationInvocation) => {
      const observed = {
        state: "active",
        receipt: { key: invocation.key },
      } as const;
      fixture.records.set(invocation.key, observed);
      return observed;
    });
    const service = new AutomationService({
      directory,
      scope,
      now: () => now,
      pollMs: 100,
      targets: { fixture: { ...fixture.target, admit } },
      targetLimits: { fixture: 1 },
    });
    try {
      const occupied = service.create({
        key: "occupied",
        timing: { at: now },
        target,
      });
      await service.tick();
      const queued = service.create({
        key: "expire-capacity-wait",
        timing: { at: now },
        admissionTimeoutSeconds: 1,
        target,
      });
      await service.tick();
      expect(service.inspect(queued.id)?.occurrences).toMatchObject([
        { state: "pending", admissionDeadline: 2_000 },
      ]);
      now = 2_000;
      await service.tick();
      expect(service.inspect(queued.id)?.occurrences).toMatchObject([
        {
          state: "skipped",
          detail: "admission_expired",
          admissionExpiredAt: now,
        },
      ]);
      expect(service.inspect(occupied.id)?.occurrences).toMatchObject([
        { state: "admitted", ownerState: "active" },
      ]);
      expect(admit).toHaveBeenCalledTimes(1);
    } finally {
      service.close();
    }
  });
});

it.skipIf(!sentinelPython)(
  "governs schedule administration and dispatch through Sentinel",
  async () => {
    await withDirectory(async (directory) => {
      const fixture = owner();
      const sentinel = await startSentinel(directory);
      const options = {
        directory,
        scope,
        now: () => 10,
        targets: { fixture: fixture.target },
      };
      const policy = {
        url: sentinel.url,
        token: sentinel.client,
        project: "fixture-project",
        actor: "fixture-actor",
      };
      const scheduler = new AutomationService({
        ...options,
        policy: new SentinelPolicy(policy),
      });
      try {
        await expect(
          scheduler.createAuthorized({
            key: "wide",
            timing: { at: 1 },
            target,
            concurrency: 3,
          }),
        ).rejects.toMatchObject({ code: "policy_denied" });
        expect(scheduler.list()).toEqual([]);
        const definition = {
          key: "allowed",
          timing: { at: 1 },
          target,
        };
        expect(() => scheduler.create(definition)).toThrow(/authorized/i);
        const approved = await scheduler.createAuthorized(definition);
        expect(await scheduler.createAuthorized(definition)).toEqual(approved);
        const refused = await scheduler.createAuthorized({
          key: "refused",
          timing: { at: 1 },
          target: { ...target, reference: "protected" },
        });
        expect(await scheduler.tick()).toBe(2);
        expect(fixture.target.admit).toHaveBeenCalledTimes(1);
        const first = scheduler.inspect(approved.id)?.occurrences[0];
        const second = scheduler.inspect(refused.id)?.occurrences[0];
        if (!first || !second)
          throw new Error("Expected the automation occurrence receipts.");
        expect(scheduler.inspectOccurrence(first.id)).toMatchObject({
          state: "admitted",
          policyDecisionId: expect.any(String),
        });
        expect(scheduler.inspectOccurrence(second.id)).toMatchObject({
          state: "failed",
          detail: "no_matching_allow",
          policyDecisionId: expect.any(String),
        });
        expect(
          await scheduler.setEnabledAuthorized(refused.id, 1, false),
        ).toMatchObject({ revision: 2, enabled: false });
        await expect(
          scheduler.setEnabledAuthorized(refused.id, 2, true),
        ).rejects.toMatchObject({ code: "policy_denied" });

        const revision = {
          id: approved.id,
          expectedRevision: 1,
          timing: { at: 50, missed: { mode: "skip" as const } },
          activeWindow: { timeZone: "UTC", start: "00:00", end: "01:00" },
          admissionTimeoutSeconds: 120,
        };
        const pending = await scheduler
          .reviseAuthorized(revision)
          .catch((error) => error);
        expect(pending).toMatchObject({
          code: "policy_approval_required",
          decision: { approval_id: expect.any(String) },
        });
        expect(scheduler.inspect(approved.id)?.schedule.revision).toBe(1);
        const headers = { authorization: `Bearer ${sentinel.operator}` };
        const url = `${sentinel.url}/v1/approvals/${pending.decision.approval_id}`;
        const approval = await (await fetch(url, { headers })).json();
        expect(approval.request.parameters.active_window).toEqual(
          revision.activeWindow,
        );
        expect(approval.request.parameters.missed_occurrences).toEqual({
          mode: "skip",
          graceSeconds: 30,
        });
        expect(approval.request.parameters.admission_timeout_seconds).toBe(120);
        expect(
          (
            await fetch(`${url}/review`, {
              method: "POST",
              headers: { ...headers, "content-type": "application/json" },
              body: JSON.stringify({ resolution: "approved" }),
            })
          ).status,
        ).toBe(200);
        const operator = new AutomationService({
          ...options,
          policy: new SentinelPolicy({
            ...policy,
            approval: {
              operationKey: approval.request.parameters.operation_key,
              approvalId: approval.approval_id,
            },
          }),
        });
        try {
          await expect(
            operator.reviseAuthorized({
              ...revision,
              timing: { ...revision.timing, at: 51 },
            }),
          ).rejects.toMatchObject({ code: "policy_denied" });
          await expect(
            operator.reviseAuthorized({ ...revision, activeWindow: null }),
          ).rejects.toMatchObject({ code: "policy_denied" });
          await expect(
            operator.reviseAuthorized({
              ...revision,
              admissionTimeoutSeconds: null,
            }),
          ).rejects.toMatchObject({ code: "policy_denied" });
          await expect(
            operator.reviseAuthorized({
              ...revision,
              timing: {
                ...revision.timing,
                missed: { mode: "replay", limit: 2 },
              },
            }),
          ).rejects.toMatchObject({ code: "policy_denied" });
          expect(await operator.reviseAuthorized(revision)).toMatchObject({
            revision: 2,
            nextDue: 50,
            activeWindow: revision.activeWindow,
            admissionTimeoutSeconds: 120,
          });
          expect(scheduler.inspect(approved.id)?.schedule.activeWindow).toEqual(
            revision.activeWindow,
          );
          await expect(
            operator.cancelAuthorized(approved.id, 1),
          ).rejects.toMatchObject({ code: "revision_conflict" });
          expect(await operator.cancelAuthorized(approved.id, 2)).toMatchObject(
            { revision: 3, cancelled: true },
          );
          expect(operator.inspect(approved.id)?.policyDecisions).toMatchObject([
            {
              revision: 3,
              operation: "automation.cancel",
              decisionId: expect.any(String),
            },
            {
              revision: 2,
              operation: "automation.revise",
              decisionId: expect.any(String),
            },
            {
              revision: 1,
              operation: "automation.create",
              decisionId: expect.any(String),
            },
          ]);
        } finally {
          operator.close();
        }
      } finally {
        scheduler.close();
        await sentinel.close();
      }
    });
  },
);

it.skipIf(!sentinelPython)(
  "reviews wider triggers and bound target changes while allowing added restrictions",
  async () => {
    await withDirectory(async (directory) => {
      const sentinel = await startSentinel(directory);
      const fixture = owner();
      const source: AutomationSource = {
        validate: (value) => ({ ...value, route: "fixture:events" }),
        observe: async () => ({
          checkpoint: "1",
          events: [
            {
              id: "delivery",
              lineage: [],
              data: { state: "done", ready: true },
            },
          ],
        }),
      };
      const options = {
        directory,
        scope,
        now: () => 10,
        targets: { fixture: fixture.target },
        sources: { fixture: source },
      };
      const policy = {
        url: sentinel.url,
        token: sentinel.client,
        project: "fixture-project",
        actor: "fixture-actor",
      };
      let scheduler = new AutomationService({
        ...options,
        policy: new SentinelPolicy(policy),
      });
      try {
        await installScheduleReview(directory);
        const binding = {
          kind: "fixture",
          reference: "events",
          input: { stream: "private-stream" },
        };
        const original = {
          op: "equals" as const,
          path: ["state"],
          value: "private-value",
        };
        const required = { op: "exists" as const, path: ["ready"] };
        const { id } = await scheduler.createAuthorized({
          key: "reviewed-events",
          activeWindow: { timeZone: "UTC", start: "00:00", end: "01:00" },
          target: { ...target, input: { revision: "private-revision" } },
          event: { source: binding, where: [original] },
        });
        const restricted = { source: binding, where: [required, original] };
        expect(
          await scheduler.reviseAuthorized({
            id,
            expectedRevision: 1,
            event: restricted,
          }),
        ).toMatchObject({ revision: 2 });
        const base = { id, expectedRevision: 2 };
        const wider = {
          ...base,
          event: { source: binding, where: [required] },
        };
        const headers = { authorization: `Bearer ${sentinel.operator}` };
        async function review(
          change: Parameters<AutomationService["reviseAuthorized"]>[0],
        ) {
          const pending = await scheduler
            .reviseAuthorized(change)
            .catch((error) => error);
          expect(pending).toMatchObject({ code: "policy_approval_required" });
          const url = `${sentinel.url}/v1/approvals/${pending.decision.approval_id}`;
          const approval = await (await fetch(url, { headers })).json();
          expect(JSON.stringify(approval.request)).not.toContain("private-");
          expect(scheduler.inspect(id)?.schedule.revision).toBe(2);
          return { url, approval, facts: approval.request.parameters };
        }
        const changed = {
          ...base,
          target: { ...target, input: { revision: "v2" } },
        };
        const targetReview = await review(changed);
        expect(targetReview.facts).toMatchObject({
          target_changed: true,
          trigger_may_expand: false,
          target_reference: target.reference,
          previous_target_reference: target.reference,
          previous_target_route: "fixture:v1",
        });
        expect(targetReview.facts.target_digest).not.toEqual(
          targetReview.facts.previous_target_digest,
        );
        const moved = await review({
          ...base,
          event: {
            ...restricted,
            source: { ...binding, input: { stream: "other" } },
          },
        });
        expect(moved.facts).toMatchObject({
          event_may_expand: true,
          trigger_may_expand: true,
        });
        expect(
          (await review({ ...base, timing: { at: 10 } })).facts,
        ).toMatchObject({
          timer_rearmed: true,
          trigger_may_expand: true,
        });
        expect(
          (await review({ ...base, concurrency: 2 })).facts
            .concurrency_increased,
        ).toBe(true);
        expect(
          (await review({ ...base, failureThreshold: 2 })).facts
            .safeguards_changed,
        ).toBe(true);
        expect(
          (await review({ ...base, activeWindow: null })).facts,
        ).toMatchObject({
          trigger_may_expand: true,
          window_may_expand: true,
        });
        const replaced = await review({
          ...base,
          event: {
            source: binding,
            where: [required, { ...original, value: "other" }],
          },
        });
        expect(replaced.facts).toMatchObject({
          event_filter_count: 2,
          event_may_expand: true,
        });
        const { url, approval, facts } = await review(wider);
        expect(facts).toMatchObject({
          trigger_may_expand: true,
          target_changed: false,
          event_may_expand: true,
          previous_event: { event_filter_count: 2 },
          event_filter_count: 1,
          timed: false,
          due_at: null,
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
        scheduler.close();
        scheduler = new AutomationService({
          ...options,
          policy: new SentinelPolicy({
            ...policy,
            approval: {
              operationKey: approval.request.parameters.operation_key,
              approvalId: approval.approval_id,
            },
          }),
        });
        await expect(scheduler.reviseAuthorized(changed)).rejects.toMatchObject(
          { code: "policy_denied" },
        );
        await expect(
          scheduler.reviseAuthorized({ ...base, event: { source: binding } }),
        ).rejects.toMatchObject({ code: "policy_denied" });
        expect(await scheduler.reviseAuthorized(wider)).toMatchObject({
          revision: 3,
        });
        await scheduler.tick();
        expect(fixture.target.admit).toHaveBeenCalledTimes(1);
        expect(scheduler.inspect(id)?.occurrences[0]).toMatchObject({
          state: "admitted",
          revision: 3,
        });
      } finally {
        scheduler.close();
        await sentinel.close();
      }
    });
  },
  30_000,
);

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

it("suspends an exact schedule after consecutive confirmed failures across restart", async () => {
  await withDirectory(async (directory) => {
    let now = 10;
    const outcomes: AutomationObservation[] = [
      { state: "rejected", detail: "confirmed_owner_rejection" },
      { state: "settled", receipt: { job: "success" } },
      { state: "settled", outcome: "failed", receipt: { job: "failure" } },
      { state: "uncertain", detail: "lost_reply" },
      { state: "rejected", detail: "confirmed_owner_rejection" },
    ];
    const fixture = owner();
    const admit = vi.fn(async (invocation: AutomationInvocation) => {
      const observation = outcomes.shift();
      if (!observation) throw new Error("Unexpected dispatch.");
      fixture.records.set(invocation.key, observation);
      return observation;
    });
    const options = {
      directory,
      scope,
      now: () => now,
      targets: { fixture: { ...fixture.target, admit } },
    };
    const first = new AutomationService(options);
    const definition = {
      key: "circuit-breaker",
      target,
      timing: { at: 10, intervalSeconds: 30 },
      failureThreshold: 2,
    };
    const schedule = first.create(definition);
    try {
      expect(() =>
        first.create({ ...definition, failureThreshold: 1 }),
      ).toThrow(/different definition/i);
      await first.tick();
      expect(first.inspect(schedule.id)?.schedule.consecutiveFailures).toBe(1);
      now += 30_000;
      await first.tick();
      expect(first.inspect(schedule.id)?.schedule.consecutiveFailures).toBe(0);
      now += 30_000;
      await first.tick();
      expect(first.inspect(schedule.id)?.schedule.consecutiveFailures).toBe(1);
      now += 30_000;
      await first.tick();
      expect(first.inspect(schedule.id)?.schedule).toMatchObject({
        enabled: true,
        consecutiveFailures: 1,
        lastSuspension: null,
      });
    } finally {
      first.close();
    }
    const restored = new AutomationService(options);
    const outsider = new AutomationService({
      ...options,
      scope: "automation:another",
    });
    try {
      expect(outsider.inspect(schedule.id)).toBeNull();
      const uncertain = restored.inspect(schedule.id)?.occurrences.at(-1);
      expect(uncertain).toMatchObject({
        state: "uncertain",
        detail: "lost_reply",
      });
      const confirmedFailure = outcomes.shift();
      if (!uncertain || !confirmedFailure)
        throw new Error(
          "Expected a retained occurrence and confirmed outcome.",
        );
      fixture.records.set(`automation:${uncertain.id}`, confirmedFailure);
      now += 1_000;
      await restored.tick();
      expect(restored.inspect(schedule.id)).toMatchObject({
        schedule: {
          revision: 2,
          enabled: false,
          lastSuspension: {
            reason: "consecutive_confirmed_failures",
            occurredAt: now,
            occurrenceId: uncertain?.id,
            consecutiveFailures: 2,
            resumedAt: null,
          },
        },
        occurrences: [
          { state: "failed" },
          { state: "admitted", ownerState: "settled" },
          {
            state: "admitted",
            ownerState: "settled",
            receipt: { job: "failure" },
          },
          { state: "failed" },
        ],
      });
      now += 30_000;
      expect(await restored.tick()).toBe(0);
      expect(admit).toHaveBeenCalledTimes(4);
    } finally {
      outsider.close();
      restored.close();
    }
  });
});

it.skipIf(!sentinelPython)(
  "requires exact Sentinel approval to re-enable a suspended schedule",
  async () => {
    await withDirectory(async (directory) => {
      const sentinel = await startSentinel(directory);
      const fixture = owner();
      const policy = {
        url: sentinel.url,
        token: sentinel.client,
        project: "fixture-project",
        actor: "fixture-actor",
      };
      const options = {
        directory,
        scope,
        now: () => 10,
        targets: {
          fixture: {
            ...fixture.target,
            admit: vi.fn(
              async () =>
                ({ state: "rejected", detail: "confirmed_failure" }) as const,
            ),
          },
        },
      };
      const service = new AutomationService({
        ...options,
        policy: new SentinelPolicy(policy),
      });
      try {
        const schedule = await service.createAuthorized({
          key: "approved-resume",
          target,
          timing: { at: 1 },
          failureThreshold: 1,
        });
        expect(await service.tick()).toBe(1);
        expect(() => service.setEnabled(schedule.id, 2, true)).toThrow(
          /authorized/i,
        );
        await expect(
          service.setEnabledAuthorized(schedule.id, 1, true),
        ).rejects.toMatchObject({ code: "revision_conflict" });
        const pending = await service
          .setEnabledAuthorized(schedule.id, 2, true)
          .catch((error) => error);
        expect(pending).toMatchObject({
          code: "policy_approval_required",
          decision: { approval_id: expect.any(String) },
        });
        const headers = { authorization: `Bearer ${sentinel.operator}` };
        const url = `${sentinel.url}/v1/approvals/${pending.decision.approval_id}`;
        const approval = await (await fetch(url, { headers })).json();
        expect(approval.request.parameters).toMatchObject({
          schedule_id: schedule.id,
          expected_revision: 2,
          suspension_reason: "consecutive_confirmed_failures",
          suspension_occurrence_id: expect.any(String),
          timed: true,
          due_at: 1,
          failure_threshold: 1,
          target_route: "fixture:v1",
          target_digest: expect.any(String),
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
        const authorized = new AutomationService({
          ...options,
          policy: new SentinelPolicy({
            ...policy,
            approval: {
              operationKey: approval.request.parameters.operation_key,
              approvalId: approval.approval_id,
            },
          }),
        });
        try {
          expect(
            await authorized.setEnabledAuthorized(schedule.id, 2, true),
          ).toMatchObject({
            revision: 3,
            enabled: true,
            consecutiveFailures: 0,
            lastSuspension: { resumedAt: 10 },
          });
        } finally {
          authorized.close();
        }
      } finally {
        service.close();
        await sentinel.close();
      }
    });
  },
);

function requireHeartbeatIncidentReview(python: string, directory: string) {
  execFileSync(python, [
    "-c",
    `
import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
policy = {"schema_version": 1, "id": "retire-automation-incident-review", "operation": "automation.suspend",
          "scope": {"type": "project", "id": "fixture-project"},
          "rules": [{"id": "review-incident", "effect": "REQUIRE_APPROVAL", "independent_reviewer": True,
                     "guard": {"field": "context.incident_kind", "op": "eq", "value": "heartbeat_missing"},
                     "reason": "Review the verified heartbeat incident.",
                     "when": {"field": "context.incident_id", "op": "exists"}}]}
draft = s.save_draft(policy)
s.publish(policy["id"], expected_generation=draft["draft_generation"])
`,
    join(directory, "sentinel.sqlite3"),
  ]);
}

it.skipIf(!sentinelPython)(
  "retires incident reviews after confirmed evidence loss or schedule changes across interrupted replies",
  async () => {
    await withDirectory(async (directory) => {
      if (!sentinelPython) throw new Error("Configure Sentinel.");
      const sentinel = await startSentinel(directory);
      const fixture = owner();
      let now = 10;
      let evidence: "active" | "unavailable" | "cleared" = "active";
      let observedCost = "125";
      const policy = new SentinelPolicy({
        url: sentinel.url,
        token: sentinel.client,
        project: "fixture-project",
        actor: "fixture-actor",
      });
      const open = () =>
        new AutomationService({
          directory,
          scope,
          policy,
          now: () => now,
          pollMs: 1,
          targets: {
            fixture: {
              ...fixture.target,
              async admit(invocation) {
                const active = {
                  state: "active",
                  receipt: { key: invocation.key },
                } as const;
                fixture.records.set(invocation.key, active);
                return active;
              },
              async inspectRunIncident() {
                if (evidence === "unavailable")
                  throw new Error("Owner lookup unavailable.");
                return evidence === "cleared"
                  ? null
                  : {
                      id: "same-incident",
                      runDecisionId: "active-run",
                      costOverrun: {
                        authorized: "100",
                        observed: observedCost,
                        currency: "USD",
                      },
                    };
              },
            },
          },
        });
      let service = open();
      try {
        requireHeartbeatIncidentReview(sentinelPython, directory);
        const operator = { authorization: `Bearer ${sentinel.operator}` };
        const approvalUrl = (id: string) =>
          `${sentinel.url}/v1/approvals/${id}`;
        const approvals = async () =>
          (
            await fetch(`${sentinel.url}/v1/approvals`, { headers: operator })
          ).json();
        const approvalStatus = async (id: string) =>
          (await (await fetch(approvalUrl(id), { headers: operator })).json())
            .status;
        const approve = (id: string) =>
          fetch(`${approvalUrl(id)}/review`, {
            method: "POST",
            headers: { ...operator, "content-type": "application/json" },
            body: JSON.stringify({ resolution: "approved" }),
          });
        const authorize = policy.authorize.bind(policy);
        let loseReview = true;
        vi.spyOn(policy, "authorize").mockImplementation(async (...args) => {
          try {
            return await authorize(...args);
          } catch (error) {
            if (
              loseReview &&
              args[0].operation === "automation.suspend" &&
              error instanceof SentinelPolicyError &&
              error.code === "policy_approval_required"
            ) {
              loseReview = false;
              throw new SentinelPolicyError(
                "policy_unavailable",
                "The approval reply was lost.",
              );
            }
            throw error;
          }
        });
        const close = policy.closeAdmissionReviews.bind(policy);
        const closures = vi
          .spyOn(policy, "closeAdmissionReviews")
          .mockRejectedValueOnce(
            new SentinelPolicyError(
              "policy_unavailable",
              "The first closure request was lost.",
            ),
          )
          .mockImplementationOnce(async (request) => {
            await close(request);
            throw new SentinelPolicyError(
              "policy_unavailable",
              "The first closure reply was lost.",
            );
          });
        const schedule = await service.createAuthorized({
          key: "retire-incident",
          target,
          timing: { at: now },
          suspendOnIncident: "heartbeat_missing",
        });
        await service.tick();
        const [first] = await approvals();
        expect(first).toMatchObject({
          status: "pending",
          request: { operation: "automation.suspend" },
        });
        expect(loseReview).toBe(false);

        evidence = "unavailable";
        now++;
        await service.tick();
        expect(await approvalStatus(first.approval_id)).toBe("pending");
        expect(closures).not.toHaveBeenCalled();
        evidence = "cleared";
        now++;
        await service.tick();
        expect(await approvalStatus(first.approval_id)).toBe("pending");
        expect(closures).toHaveBeenCalledTimes(1);

        service.close();
        service = open();
        now++;
        await service.tick();
        expect(await approvalStatus(first.approval_id)).toBe("closed");
        expect((await approve(first.approval_id)).status).toBe(409);
        expect(closures).toHaveBeenCalledTimes(2);

        evidence = "active";
        now++;
        await service.tick();
        expect(closures.mock.calls.slice(0, 3)).toEqual(
          Array(3).fill(closures.mock.calls[0]),
        );
        const [fresh] = await approvals();
        expect(fresh).toMatchObject({
          status: "pending",
          request: {
            parameters: {
              incident_id: "same-incident",
              intent_digest: first.request.parameters.intent_digest,
            },
          },
        });
        expect(fresh.approval_id).not.toBe(first.approval_id);
        expect(fresh.request.parameters.operation_key).not.toBe(
          first.request.parameters.operation_key,
        );
        observedCost = "150";
        now++;
        await service.tick();
        expect(await approvalStatus(fresh.approval_id)).toBe("closed");
        const [changed] = await approvals();
        expect(changed).toMatchObject({
          status: "pending",
          request: {
            parameters: { incident_id: "same-incident", observed_cost: "150" },
          },
        });
        expect(changed.request.parameters.intent_digest).not.toBe(
          fresh.request.parameters.intent_digest,
        );
        await service.cancelAuthorized(schedule.id, 1);
        expect(await approvalStatus(changed.approval_id)).toBe("closed");
        expect(service.inspect(schedule.id)?.occurrences[0]).toMatchObject({
          state: "admitted",
          ownerState: "active",
        });
      } finally {
        service.close();
        await sentinel.close();
      }
    });
  },
  process.platform === "win32" ? 40_000 : 15_000,
);

it.skipIf(!sentinelPython)(
  "recovers an approved incident review from the earlier scheduler journal",
  async () => {
    await withDirectory(async (directory) => {
      if (!sentinelPython) throw new Error("Configure Sentinel.");
      const sentinel = await startSentinel(directory);
      const fixture = owner();
      const policy = new SentinelPolicy({
        url: sentinel.url,
        token: sentinel.client,
        project: "fixture-project",
        actor: "fixture-actor",
      });
      let now = 100;
      let openIncident = false;
      const incident = { id: "legacy-incident", runDecisionId: "legacy-run" };
      const kind = "heartbeat_missing";
      const open = () =>
        new AutomationService({
          directory,
          scope,
          policy,
          now: () => now,
          pollMs: 1,
          targets: {
            fixture: {
              ...fixture.target,
              async admit(invocation) {
                const active = {
                  state: "active",
                  receipt: { key: invocation.key },
                } as const;
                fixture.records.set(invocation.key, active);
                return active;
              },
              async inspectRunIncident() {
                return openIncident ? incident : null;
              },
            },
          },
        });
      let service = open();
      try {
        requireHeartbeatIncidentReview(sentinelPython, directory);
        const schedule = await service.createAuthorized({
          key: "legacy-suspension",
          timing: { at: now },
          target,
          suspendOnIncident: kind,
        });
        await service.tick();
        const row = service.inspect(schedule.id)?.occurrences[0];
        if (!row) throw new Error("Expected the accepted occurrence.");
        const invocation = {
          key: `automation:${row.id}`,
          scope,
          scheduleId: schedule.id,
          occurrenceId: row.id,
          revision: row.revision,
          dueAt: row.dueAt,
          target: row.target,
        };
        const facts = {
          schedule_id: schedule.id,
          expected_revision: row.revision,
          occurrence_id: row.id,
          target_kind: row.target.kind,
          incident_id: incident.id,
          incident_kind: kind,
          run_decision_id: incident.runDecisionId,
        };
        const operation = {
          operation: "automation.suspend",
          operationKey: `automation-incident:${canonicalDigest([invocation.key, incident.id])}`,
          scope,
          target: row.target.reference,
          route: row.target.route ?? "automation",
          intentDigest: canonicalDigest([invocation, kind, incident]),
          context: facts,
          parameters: facts,
        };
        const pending = await policy
          .authorize(operation)
          .catch((error) => error);
        expect(pending).toMatchObject({ code: "policy_approval_required" });
        const approvalId = pending.decision.approval_id;
        const db = openPrivateDatabase(directory, "automation.sqlite3");
        try {
          db.prepare(
            "INSERT INTO automation_incident_reviews VALUES (?, ?, ?)",
          ).run(row.id, operation.intentDigest, approvalId);
        } finally {
          db.close();
        }
        const url = `${sentinel.url}/v1/approvals/${approvalId}`;
        const headers = { authorization: `Bearer ${sentinel.operator}` };
        expect(
          (
            await fetch(`${url}/review`, {
              method: "POST",
              headers: { ...headers, "content-type": "application/json" },
              body: JSON.stringify({ resolution: "approved" }),
            })
          ).status,
        ).toBe(200);
        service.close();
        service = open();
        openIncident = true;
        now++;
        await service.tick();
        expect(service.inspect(schedule.id)?.schedule).toMatchObject({
          enabled: false,
          lastSuspension: { incidentId: incident.id },
        });
        const approval = await (await fetch(url, { headers })).json();
        expect(approval).toMatchObject({ status: "redeemed" });
        await expect(policy.authorize(operation)).rejects.toMatchObject({
          code: "policy_denied",
          decision: { reason: "admission_review_closed" },
        });
      } finally {
        service.close();
        await sentinel.close();
      }
    });
  },
  process.platform === "win32" ? 40_000 : 15_000,
);

it.skipIf(!sentinelPython)(
  "checks another accepted execution when policy denies the first incident",
  async () => {
    await withDirectory(async (directory) => {
      const sentinel = await startSentinel(directory);
      const records = owner();
      const incidents = [
        {
          id: "euro-incident",
          runDecisionId: "euro-run",
          costOverrun: { authorized: "100", observed: "125", currency: "EUR" },
        },
        {
          id: "dollar-incident",
          runDecisionId: "dollar-run",
          costOverrun: { authorized: "100", observed: "150", currency: "USD" },
        },
      ];
      const policy = new SentinelPolicy({
        url: sentinel.url,
        token: sentinel.client,
        project: "fixture-project",
        actor: "fixture-actor",
      });
      const automation = new AutomationService({
        directory,
        scope,
        now: () => 10,
        policy,
        targets: {
          fixture: {
            ...records.target,
            async admit(invocation) {
              const active = {
                state: "active",
                receipt: { key: invocation.key },
              } as const;
              records.records.set(invocation.key, active);
              return active;
            },
            inspectRunIncidents: async () => ({ incidents, complete: true }),
          },
        },
      });
      try {
        const schedule = await automation.createAuthorized({
          key: "incident-candidates",
          timing: { at: 10 },
          target,
          suspendOnIncident: "run_usage_exceeded",
        });
        await automation.tick();
        expect(automation.inspect(schedule.id)?.schedule).toMatchObject({
          enabled: false,
          lastSuspension: { incidentId: "dollar-incident" },
        });
      } finally {
        automation.close();
        await sentinel.close();
      }
    });
  },
  process.platform === "win32" ? 25_000 : 10_000,
);

it.skipIf(!sentinelPython)(
  "suspends only for a still-open authorized run incident and reconciles its owner across restart",
  async () => {
    await withDirectory(async (directory) => {
      const sentinel = await startSentinel(directory);
      let now = 10;
      const incident = {
        id: "open-incident",
        runDecisionId: "trusted-run",
        costOverrun: {
          authorized: "10000",
          observed: "15000",
          currency: "USD",
        },
      };
      const inspectRunIncident = vi
        .fn()
        .mockResolvedValueOnce({ ...incident, id: "closed-during-review" })
        .mockResolvedValueOnce(null)
        .mockResolvedValue(incident);
      const fixture = owner();
      const admit = vi.fn(async (invocation: AutomationInvocation) => {
        const observation = {
          state: "active",
          receipt: { key: invocation.key },
        } as const;
        fixture.records.set(invocation.key, observation);
        return observation;
      });
      const policy = {
        url: sentinel.url,
        token: sentinel.client,
        project: "fixture-project",
        actor: "fixture-actor",
      };
      const options = {
        directory,
        scope,
        now: () => now,
        pollMs: 1,
        targets: { fixture: { ...fixture.target, admit, inspectRunIncident } },
      };
      const first = new AutomationService({
        ...options,
        policy: new SentinelPolicy(policy),
      });
      const schedule = await first.createAuthorized({
        key: "incident-breaker",
        target,
        timing: { at: 1, intervalSeconds: 30 },
        suspendOnIncident: "run_usage_exceeded",
      });
      try {
        expect(await first.tick()).toBe(1);
        expect(first.inspect(schedule.id)?.schedule).toMatchObject({
          enabled: true,
          revision: 1,
          lastSuspension: null,
        });
        now += 1;
        expect(await first.tick()).toBe(1);
        expect(first.inspect(schedule.id)?.schedule).toMatchObject({
          enabled: false,
          revision: 2,
          lastSuspension: {
            reason: "verified_run_incident",
            incidentId: incident.id,
            incidentKind: "run_usage_exceeded",
            decisionId: expect.any(String),
            resumedAt: null,
          },
        });
      } finally {
        first.close();
      }
      const restored = new AutomationService({
        ...options,
        policy: new SentinelPolicy(policy),
      });
      try {
        now += 30_000;
        expect(await restored.tick()).toBe(1);
        expect(inspectRunIncident).toHaveBeenCalledTimes(4);
        const occurrence = restored.inspect(schedule.id)?.occurrences[0];
        if (!occurrence)
          throw new Error("Expected the previously accepted occurrence.");
        const key = `automation:${occurrence.id}`;
        fixture.records.set(key, {
          state: "settled",
          receipt: { key, completed: true },
        });
        now += 1;
        expect(await restored.tick()).toBe(1);
        expect(restored.inspectOccurrence(occurrence.id)).toMatchObject({
          state: "admitted",
          ownerState: "settled",
          receipt: { key, completed: true },
        });
        expect(admit).toHaveBeenCalledTimes(1);
        const pending = await restored
          .setEnabledAuthorized(schedule.id, 2, true)
          .catch((error) => error);
        expect(pending).toMatchObject({ code: "policy_approval_required" });
        const headers = { authorization: `Bearer ${sentinel.operator}` };
        const url = `${sentinel.url}/v1/approvals/${pending.decision.approval_id}`;
        const approval = await (await fetch(url, { headers })).json();
        expect(approval.request.parameters).toMatchObject({
          expected_revision: 2,
          incident_id: incident.id,
          suspension_occurrence_id: occurrence.id,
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
        expect(await restored.cancelAuthorized(schedule.id, 2)).toMatchObject({
          revision: 3,
          cancelled: true,
        });
        const reviewed = new AutomationService({
          ...options,
          policy: new SentinelPolicy({
            ...policy,
            approval: {
              operationKey: approval.request.parameters.operation_key,
              approvalId: approval.approval_id,
            },
          }),
        });
        try {
          await expect(
            reviewed.setEnabledAuthorized(schedule.id, 2, true),
          ).rejects.toMatchObject({ code: "revision_conflict" });
          await expect(
            reviewed.setEnabledAuthorized(schedule.id, 3, true),
          ).rejects.toMatchObject({ code: "cancelled" });
          expect(reviewed.inspect(schedule.id)?.schedule.enabled).toBe(false);
          expect(await (await fetch(url, { headers })).json()).toMatchObject({
            status: "approved",
          });
        } finally {
          reviewed.close();
        }
      } finally {
        restored.close();
        await sentinel.close();
      }
    });
  },
  process.platform === "win32" ? 30_000 : 10_000,
);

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

it.each([false, true])(
  "reconciles a late owner acceptance across cancellation and lease expiry (policy: %s)",
  async (enforced) => {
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
      const policy = {
        authorize: vi.fn(async () => undefined),
        enforcementIdentity: "fixture-policy",
        closeAdmissionReviews: vi.fn(async () => {}),
      };
      const options = {
        directory,
        scope,
        targets: { fixture: fixture.target },
        ...(enforced && { policy }),
        now: () => now,
        leaseMs: 5,
        pollMs: 1,
      };
      const worker = new AutomationService(options);
      const replacement = new AutomationService(options);
      const { id } = await worker.createAuthorized({
        key: "pending-reply",
        target,
        timing: { at: now },
      });
      const firstTick = worker.tick();
      try {
        await entered.promise;
        await replacement.cancelAuthorized(id, 1);
        now += 6;
        expect(await replacement.tick()).toBe(1);
        expect(replacement.inspect(id)?.occurrences).toMatchObject([
          { state: "uncertain", detail: "schedule_changed_during_dispatch" },
        ]);
        const evaluations = policy.authorize.mock.calls.length;
        now++;
        expect(await replacement.tick()).toBe(1);
        expect(replacement.inspect(id)?.occurrences).toMatchObject([
          { state: "uncertain", detail: "schedule_changed_during_dispatch" },
        ]);
        expect(policy.authorize).toHaveBeenCalledTimes(evaluations);
        expect(policy.closeAdmissionReviews).toHaveBeenCalledTimes(
          enforced ? 1 : 0,
        );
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
  },
);

it.each(["target", "schedule"] as const)(
  "closes a window review while %s capacity is full",
  async (limit) => {
    await withDirectory(async (directory) => {
      const initial = Date.parse("2026-11-01T06:59:10Z");
      let now = initial;
      const activeWindow = {
        timeZone: "America/New_York",
        start: "01:00",
        end: "02:00",
      };
      const fixture = owner();
      let reviewedKey: string | undefined;
      let reopenDuringCleanup = false;
      const inspect = fixture.target.inspect;
      fixture.target.inspect = vi.fn(async (invocation) => {
        if (reopenDuringCleanup && invocation.key === reviewedKey) {
          reopenDuringCleanup = false;
          now = initial + 24 * 60 * 60 * 1000;
        }
        return inspect(invocation);
      });
      fixture.target.admit = vi.fn(async ({ key }) => {
        const observation = { state: "active", receipt: { key } } as const;
        fixture.records.set(key, observation);
        return observation;
      });
      const policy = {
        enforcementIdentity: "fixture-policy",
        closeAdmissionReviews: vi.fn(async () => {}),
        async authorize(operation: Parameters<SentinelPolicy["authorize"]>[0]) {
          if (
            operation.operation === "automation.dispatch" &&
            operation.target === "approved" &&
            operation.context?.due_at === initial
          ) {
            reviewedKey = operation.operationKey;
            throw new SentinelPolicyError(
              "policy_approval_required",
              "The occurrence is waiting for review.",
              {
                schema_version: 1,
                effect: "REQUIRE_APPROVAL",
                reason: "approval_pending",
                approval_id: "review",
              },
            );
          }
          return undefined;
        },
      };
      const scheduler = new AutomationService({
        directory,
        scope,
        targets: { fixture: fixture.target },
        ...(limit === "target" && { targetLimits: { fixture: 1 } }),
        policy,
        now: () => now,
        pollMs: 20,
      });
      try {
        const reviewed = await scheduler.createAuthorized({
          key: "window-review",
          target,
          activeWindow,
          timing:
            limit === "schedule"
              ? {
                  at: initial,
                  intervalSeconds: 30,
                  missed: { mode: "replay", limit: 4 },
                }
              : { at: initial },
          concurrency: 1,
        });
        await scheduler.tick();
        expect(reviewedKey).toEqual(expect.any(String));
        expect(scheduler.inspect(reviewed.id)?.occurrences).toMatchObject([
          { state: "pending" },
        ]);
        const busy =
          limit === "schedule"
            ? reviewed
            : await scheduler.createAuthorized({
                key: "unrelated-active-owner",
                target: { ...target, reference: "busy" },
                timing: { at: initial + 30_000 },
              });
        now = initial + 30_000;
        await scheduler.tick();
        await scheduler.tick();
        expect(scheduler.inspect(busy.id)?.occurrences).toEqual(
          expect.arrayContaining([
            expect.objectContaining({ state: "admitted" }),
          ]),
        );
        expect(fixture.target.admit).toHaveBeenCalledOnce();
        now = Date.parse("2026-11-01T07:00:00Z");
        reopenDuringCleanup = true;
        await scheduler.tick();
        expect(reopenDuringCleanup).toBe(false);
        expect(scheduler.inspect(reviewed.id)?.occurrences[0]).toMatchObject({
          state: "skipped",
          detail: "schedule_window_closed",
        });
        expect(policy.closeAdmissionReviews).toHaveBeenCalledExactlyOnceWith(
          expect.objectContaining({ operationKey: reviewedKey }),
        );
        await scheduler.tick();
        expect(fixture.target.admit).toHaveBeenCalledOnce();
        expect(scheduler.inspect(busy.id)?.occurrences).toEqual(
          expect.arrayContaining([
            expect.objectContaining({ state: "admitted" }),
          ]),
        );
      } finally {
        scheduler.close();
      }
    });
  },
);

it.each(["credential", "owner"] as const)(
  "closes a revoked %s review without waiting for target capacity",
  async (mode) => {
    await withDirectory(async (directory) => {
      let now = 1_000;
      let sourceState: "allowed" | "unavailable" | "revoked" = "allowed";
      const fixture = owner();
      fixture.target.admit = vi.fn(async ({ key }) => {
        const observation = { state: "active", receipt: { key } } as const;
        fixture.records.set(key, observation);
        return observation;
      });
      const check = vi.fn(() => {
        if (sourceState === "unavailable") throw new Error("Source offline");
        return sourceState === "allowed";
      });
      const source: AutomationSource = {
        validate: (input) => ({ ...input, route: "fixture:events" }),
        observe: async (_input, checkpoint) => ({
          checkpoint: "observed",
          events: checkpoint
            ? []
            : [{ id: "original-event", data: null, lineage: [] }],
        }),
        ...(mode === "credential"
          ? { dispatchAllowed: check }
          : { authorizeDispatch: async () => check() }),
      };
      const policy = {
        enforcementIdentity: "fixture-policy",
        closeAdmissionReviews: vi.fn(async () => {}),
        authorize: vi.fn(
          async (operation: Parameters<SentinelPolicy["authorize"]>[0]) => {
            if (
              operation.operation === "automation.dispatch" &&
              operation.target === "approved"
            )
              throw new SentinelPolicyError(
                "policy_approval_required",
                "The occurrence is waiting for review.",
                {
                  schema_version: 1,
                  effect: "REQUIRE_APPROVAL",
                  reason: "approval_pending",
                  approval_id: "review",
                },
              );
            return undefined;
          },
        ),
      };
      const scheduler = new AutomationService({
        directory,
        scope,
        targets: { fixture: fixture.target },
        sources: { fixture: source },
        targetLimits: { fixture: 1 },
        policy,
        now: () => now,
        pollMs: 20,
      });
      try {
        const reviewed = await scheduler.createAuthorized({
          key: "reviewed-event",
          target,
          event: { source: { kind: "fixture", reference: "reviewed-events" } },
        });
        await scheduler.tick();
        const [occurrence] = scheduler.inspect(reviewed.id)?.occurrences ?? [];
        expect(occurrence).toMatchObject({ state: "pending" });
        const busy = await scheduler.createAuthorized({
          key: "occupied-target",
          timing: { at: now },
          target: { ...target, reference: "busy" },
        });
        await scheduler.tick();
        expect(scheduler.inspect(busy.id)?.occurrences).toMatchObject([
          { state: "admitted", ownerState: "active" },
        ]);
        const priorChecks = check.mock.calls.length;
        const priorEvaluations = policy.authorize.mock.calls.length;
        sourceState = "unavailable";
        now += 20;
        await scheduler.tick();
        expect(check).toHaveBeenCalledTimes(priorChecks + 1);
        expect(policy.closeAdmissionReviews).not.toHaveBeenCalled();
        expect(scheduler.inspect(reviewed.id)?.occurrences).toMatchObject([
          {
            id: occurrence?.id,
            state: "pending",
            detail: "policy_approval_required",
          },
        ]);

        sourceState = "revoked";
        now += 20;
        await scheduler.tick();
        expect(policy.authorize).toHaveBeenCalledTimes(priorEvaluations);
        expect(policy.closeAdmissionReviews).toHaveBeenCalledExactlyOnceWith(
          expect.objectContaining({
            operationKey: `automation:${occurrence?.id}`,
          }),
        );
        expect(scheduler.inspect(reviewed.id)?.occurrences).toMatchObject([
          {
            id: occurrence?.id,
            state: "skipped",
            detail: "event_source_revoked",
          },
        ]);
        expect(scheduler.inspect(busy.id)?.occurrences).toMatchObject([
          { state: "admitted", ownerState: "active" },
        ]);
        expect(fixture.target.admit).toHaveBeenCalledOnce();
      } finally {
        scheduler.close();
      }
    });
  },
);

it("allows another launch while a source check is in flight", async () => {
  await withDirectory(async (directory) => {
    let now = 1_000;
    let holdCheck = false;
    const entered = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    const fixture = owner();
    fixture.target.admit = vi.fn(async ({ key }) => {
      const observation = { state: "active", receipt: { key } } as const;
      fixture.records.set(key, observation);
      return observation;
    });
    const options = {
      directory,
      scope,
      targets: { fixture: fixture.target },
      sources: {
        fixture: {
          validate: (input: Parameters<AutomationSource["validate"]>[0]) => ({
            ...input,
            route: "fixture:events",
          }),
          observe: async (_: unknown, checkpoint: string | null) => ({
            checkpoint: "observed",
            events: checkpoint
              ? []
              : [{ id: "retained-event", data: null, lineage: [] }],
          }),
          async authorizeDispatch() {
            if (holdCheck) {
              entered.resolve();
              await release.promise;
            }
            return true;
          },
        },
      },
      targetLimits: { fixture: 1 },
      policy: {
        enforcementIdentity: "fixture-policy",
        closeAdmissionReviews: vi.fn(async () => {}),
        async authorize(operation: Parameters<SentinelPolicy["authorize"]>[0]) {
          if (
            operation.operation === "automation.dispatch" &&
            operation.target === "approved"
          )
            throw new SentinelPolicyError(
              "policy_approval_required",
              "The occurrence is waiting for review.",
              {
                schema_version: 1,
                effect: "REQUIRE_APPROVAL",
                reason: "approval_pending",
              },
            );
          return undefined;
        },
      },
      now: () => now,
      pollMs: 20,
    };
    const scheduler = new AutomationService(options);
    const peer = new AutomationService(options);
    let checking: Promise<number> | undefined;
    try {
      const reviewed = await scheduler.createAuthorized({
        key: "pending-source-check",
        target,
        event: { source: { kind: "fixture", reference: "reviewed-events" } },
      });
      await scheduler.tick();
      const busy = await scheduler.createAuthorized({
        key: "old-owner-slot",
        timing: { at: now },
        target: { ...target, reference: "busy" },
      });
      await scheduler.tick();
      const [accepted] = scheduler.inspect(busy.id)?.occurrences ?? [];
      expect(accepted).toMatchObject({
        state: "admitted",
        ownerState: "active",
      });
      holdCheck = true;
      now += 20;
      checking = scheduler.tick(1);
      await Promise.race([
        entered.promise,
        checking.then(() => {
          throw Error("The source check did not start.");
        }),
      ]);

      const oldKey = `automation:${accepted?.id}`;
      fixture.records.set(oldKey, {
        state: "settled",
        receipt: { key: oldKey },
      });
      const next = await peer.createAuthorized({
        key: "new-owner-slot",
        timing: { at: now },
        target: { ...target, reference: "replacement" },
      });
      await peer.tick();
      await peer.tick();
      expect(peer.inspect(next.id)?.occurrences).toMatchObject([
        { state: "admitted", ownerState: "active" },
      ]);
      expect(peer.inspect(reviewed.id)?.occurrences).toMatchObject([
        { state: "pending" },
      ]);
      expect(fixture.target.admit).toHaveBeenCalledTimes(2);
      expect(options.policy.closeAdmissionReviews).not.toHaveBeenCalled();
    } finally {
      release.resolve();
      await checking;
      peer.close();
      scheduler.close();
    }
  });
});

it("retries a source outage at owner handoff without another occurrence", async () => {
  await withDirectory(async (directory) => {
    let now = 1_000;
    let checks = 0;
    const fixture = owner();
    const accept = fixture.target.admit;
    fixture.target.admit = vi.fn<typeof accept>(
      async (invocation, authority) => {
        if (!authority?.checkSourceBeforeHandoff)
          throw new Error(
            "Expected a final check for the asynchronous source.",
          );
        if (!(await authority.checkSourceBeforeHandoff()))
          return { state: "rejected", detail: "event_source_revoked" };
        return accept(invocation);
      },
    );
    const policy = {
      enforcementIdentity: "fixture-policy",
      closeAdmissionReviews: vi.fn(async () => {}),
      authorize: vi.fn(async () => undefined),
    };
    const scheduler = new AutomationService({
      directory,
      scope,
      targets: { fixture: fixture.target },
      sources: {
        event: {
          validate: (source) => ({ ...source, route: "fixture:events" }),
          observe: async (_source, checkpoint) => ({
            checkpoint: "observed",
            events: checkpoint
              ? []
              : [{ id: "original-event", data: null, lineage: [] }],
          }),
          async authorizeDispatch() {
            if (++checks === 3)
              throw new Error("Source offline during preparation");
            return true;
          },
        },
      },
      policy,
      now: () => now,
      pollMs: 20,
    });
    try {
      const { id } = await scheduler.createAuthorized({
        key: "source-outage",
        target,
        event: { source: { kind: "event", reference: "source" } },
      });
      await scheduler.tick();
      const [pending] = scheduler.inspect(id)?.occurrences ?? [];
      expect(pending).toMatchObject({
        state: "uncertain",
        detail: "event_source_unavailable",
      });
      expect(accept).not.toHaveBeenCalled();
      expect(policy.closeAdmissionReviews).not.toHaveBeenCalled();
      now += 20;
      await scheduler.tick();
      expect(accept).toHaveBeenCalledOnce();
      expect(scheduler.inspect(id)?.occurrences).toMatchObject([
        { id: pending?.id, state: "admitted", ownerState: "settled" },
      ]);
    } finally {
      scheduler.close();
    }
  });
});

it("reconciles a late owner receipt after an admission window reopens", async () => {
  await withDirectory(async (directory) => {
    const initial = Date.parse("2026-06-22T09:59:50Z");
    let now = initial;
    const fixture = owner();
    const admitted = fixture.target.admit;
    const entered = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    fixture.target.admit = vi.fn(async (invocation) => {
      entered.resolve();
      await release.promise;
      return admitted(invocation);
    });
    const policy = {
      authorize: vi.fn(async () => undefined),
      enforcementIdentity: "fixture-policy",
      closeAdmissionReviews: vi.fn(async () => {}),
    };
    const options = {
      directory,
      scope,
      targets: { fixture: fixture.target },
      policy,
      now: () => now,
      leaseMs: 5_000,
      pollMs: 20,
    };
    const worker = new AutomationService(options);
    let replacement = new AutomationService(options);
    const { id, revision } = await worker.createAuthorized({
      key: "window-and-late-reply",
      target,
      activeWindow: { timeZone: "UTC", start: "09:55", end: "10:00" },
      timing: { at: now },
    });
    const firstTick = worker.tick();
    try {
      await entered.promise;
      now += 20_000;
      expect(await replacement.tick()).toBe(1);
      expect(replacement.inspect(id)).toMatchObject({
        schedule: { revision },
        occurrences: [{ state: "uncertain", detail: "schedule_window_closed" }],
      });
      replacement.close();
      replacement = new AutomationService(options);
      now = initial + 24 * 60 * 60 * 1000;
      const evaluations = policy.authorize.mock.calls.length;
      expect(await replacement.tick()).toBe(1);
      expect(replacement.inspect(id)?.occurrences).toMatchObject([
        { state: "uncertain", detail: "schedule_window_closed" },
      ]);
      expect(policy.authorize).toHaveBeenCalledTimes(evaluations);
      expect(policy.closeAdmissionReviews).toHaveBeenCalledOnce();
      release.resolve();
      await firstTick;
      now += 20;
      expect(await replacement.tick()).toBe(1);
      expect(replacement.inspect(id)?.occurrences).toMatchObject([
        { state: "admitted", ownerState: "settled" },
      ]);
      expect(fixture.target.admit).toHaveBeenCalledOnce();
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
}, 30_000);

it.skipIf(!sentinelPython)(
  "keeps the enrolled schedule author across a scheduler restart and rechecks revocation at handoff",
  async () => {
    await withDirectory(async (directory) => {
      if (!sentinelPython)
        throw new Error("Configure the Sentinel fixture interpreter.");
      const python = sentinelPython;
      const sentinel = await startSentinel(directory, 100);
      const db = join(directory, "sentinel.sqlite3");
      function administer(script: string, ...args: string[]) {
        return execFileSync(
          python,
          [
            "-c",
            `
from sentinel import Sentinel
import json, sys
s = Sentinel(sys.argv[1])
project = "fixture-project"
${script}
`,
            db,
            ...args,
          ],
          { encoding: "utf8" },
        );
      }
      const fixture = owner();
      let now = 10;
      const options = {
        directory,
        scope,
        now: () => now,
        targets: { fixture: fixture.target },
      };
      let service: AutomationService | undefined;
      try {
        const tokens: Record<"author" | "scheduler", string> = JSON.parse(
          administer(
            `
def register(actor, kind, operations, endpoints, **limits):
    s.register_service(dict(schema_version=1, service_id=actor, project_id=project, actor_id=actor,
        principal=dict(id=actor, kind=kind), role="client", api_operations=["evaluate", *endpoints],
        owners=[dict(scope=sys.argv[2], route="fixture:v1", operations=operations, **limits)]), operator_id="admin")
    return s.issue_credential(project, actor, "client", service_id=actor)["token"]
draft = s.save_draft(dict(schema_version=1, id="dispatch-identity", operation="automation.dispatch",
    scope=dict(type="project",id=project), rules=[dict(id="source", reason="Require the enrolled planner.",
    effect="DENY", when={"not":{"all":[dict(field="initiator.id", op="eq", value="author"),
                                     dict(field="principal.kind", op="eq", value="automation")]}})]))
s.publish("dispatch-identity", expected_generation=draft["draft_generation"])
print(json.dumps(dict(author=register("author","human",["automation.create","automation.disable","automation.enable"],
    ["verifyDecisionPrincipal"]), scheduler=register("scheduler","automation",["automation.dispatch"],
    ["reserveAutomationCapacity","settleAutomationCapacity","recheckAutomationBudgetDispatch",
     "closeAdmissionReviews"], require_schedule_authority=True))))
`,
            scope,
          ),
        );
        const policy = (actor: keyof typeof tokens) =>
          new SentinelPolicy({
            url: sentinel.url,
            project: "fixture-project",
            actor,
            token: tokens[actor],
          });
        const definition = {
          key: "enrolled",
          timing: { at: 1 },
          target,
          suspendOnBudget: {
            metric: "tokens" as const,
            period: "day" as const,
            percent: 60,
          },
        };
        service = new AutomationService({
          ...options,
          policy: policy("author"),
        });
        const first = await service.createAuthorized(definition);
        expect(await service.createAuthorized(definition)).toEqual(first);
        const changed = { ...definition, concurrency: 2 };
        await expect(service.createAuthorized(changed)).rejects.toMatchObject({
          code: "conflict",
        });
        const second = await service.createAuthorized({
          key: "withdrawn",
          timing: { at: 100 },
          target,
        });
        await service.setEnabledAuthorized(second.id, 1, false);
        await service.setEnabledAuthorized(second.id, 2, true);
        const journal = service.inspect(second.id)?.policyDecisions as {
          decisionId: string;
          revision: number;
        }[];
        const grant = journal.find((row) => row.revision === 3)?.decisionId;
        if (!grant) throw new Error("Missing re-enablement grant.");
        service.close();
        const offline = new AutomationService(options);
        service = offline;
        expect(() =>
          offline.revise({
            id: second.id,
            expectedRevision: 3,
            concurrency: 2,
          }),
        ).toThrow(/protected schedule/);
        await expect(
          service.createAuthorized(definition),
        ).rejects.toMatchObject({ code: "policy_required" });
        service.close();
        service = new AutomationService({
          ...options,
          policy: policy("scheduler"),
        });
        await expect(
          service.createAuthorized(definition),
        ).rejects.toBeInstanceOf(SentinelPolicyError);
        await expect(service.createAuthorized(changed)).rejects.toBeInstanceOf(
          SentinelPolicyError,
        );
        await service.tick();
        expect(service.inspect(first.id)?.occurrences).toMatchObject([
          { state: "admitted", ownerState: "settled" },
        ]);
        expect(fixture.records.size).toBe(1);
        now = 100;
        const admit = fixture.target.admit;
        fixture.target.admit = async (invocation, authority) => {
          administer(
            's.restrict_decision_grant(project, sys.argv[2], operator="admin", reason="Stop schedule", revoke=True)',
            grant,
          );
          if (!authority?.checkBudgetBeforeHandoff)
            throw new Error("Missing schedule recheck.");
          await authority.checkBudgetBeforeHandoff();
          return admit(invocation, authority);
        };
        fixture.target.revokeUnsubmitted = async () => ({
          state: "rejected",
          detail: "event_source_revoked",
        });
        await service.tick();
        now += 2_000;
        await service.tick();
        expect(service.inspect(second.id)?.occurrences).toMatchObject([
          {
            state: "skipped",
            detail: "automation_schedule_authority_inactive",
          },
        ]);
        expect(fixture.records.size).toBe(1);
      } finally {
        service?.close();
        await sentinel.close();
      }
    });
  },
  30_000,
);

it("authorizes release of the current schedule on administration replays", async () => {
  await withDirectory(async (directory) => {
    const fixture = owner();
    const authorize = vi.fn(async () => {
      throw new Error("schedule read denied");
    });
    const service = new AutomationService({
      directory,
      scope,
      targets: { fixture: fixture.target },
      accessPolicy: { authorize },
    });
    const definition = { key: "original", timing: { at: 1 }, target };
    try {
      const schedule = await service.createAuthorized(definition);
      const { id } = schedule;
      await service.reviseAuthorized({
        id,
        expectedRevision: 1,
        target: {
          ...target,
          reference: "replacement",
          input: { text: "private-input" },
        },
      });
      await expect(service.createAuthorized(definition)).rejects.toThrow(
        "schedule read denied",
      );
      await expect(service.setEnabledAuthorized(id, 2, true)).rejects.toThrow(
        "schedule read denied",
      );
      await service.setEnabledAuthorized(id, 2, false);
      await expect(service.setEnabledAuthorized(id, 3, false)).rejects.toThrow(
        "schedule read denied",
      );
      await service.cancelAuthorized(id, 3);
      await expect(service.cancelAuthorized(id, 4)).rejects.toThrow(
        "schedule read denied",
      );
      expect(authorize).toHaveBeenCalledTimes(4);
      for (const [index, command] of [
        "create",
        "enable",
        "disable",
        "cancel",
      ].entries())
        expect(authorize).toHaveBeenNthCalledWith(
          index + 1,
          expect.objectContaining({
            operation: "automation.inspect",
            target: id,
            route: "fixture:v1",
            context: expect.objectContaining({
              revision: [2, 2, 3, 4][index],
              replay_command: command,
              page_digest: expect.any(String),
            }),
          }),
        );
      expect(JSON.stringify(authorize.mock.calls)).not.toContain(
        "private-input",
      );
      expect(service.inspect(id)?.schedule).toMatchObject({
        revision: 4,
        cancelled: true,
      });
    } finally {
      service.close();
    }
  });
});
