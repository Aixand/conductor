import { spawnSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, expect, it, vi } from "vitest";
import { openPrivateDatabase } from "../packages/core/operations/dist/index.js";
import {
  localWorkManager,
  workManagerBinding,
} from "../packages/integrations/manager-suite/dist/work-manager.js";
import {
  aggregate,
  WorkCoordinator,
} from "../packages/orchestration/work/dist/coordinator.js";
import { BindingLease } from "../packages/orchestration/work/dist/host-lease.js";
import type {
  CoordinatorOptions,
  PlanItem,
  WorkRun,
  WorkRunPlan,
} from "../packages/orchestration/work/dist/plan-contracts.js";
import {
  ordered,
  planDigest,
  selection,
} from "../packages/orchestration/work/dist/plans.js";
import { RunStore } from "../packages/orchestration/work/dist/run-store.js";

const cleanups: (() => unknown)[] = [];
afterEach(async () => {
  for (const close of cleanups.reverse()) await close();
  cleanups.length = 0;
});
async function fixture(count = 1) {
  const directory = await mkdtemp(join(tmpdir(), "work-plan-"));
  cleanups.push(() => rm(directory, { recursive: true, force: true }));
  const rootWorkItemId = randomUUID(),
    workspaceId = randomUUID(),
    actorId = randomUUID();
  const rows: PlanItem[] = Array.from({ length: count }, (_, i) => ({
    workItemId: randomUUID(),
    parentId: rootWorkItemId,
    version: 1,
    priorityRank: count - i,
    assignments: [],
    origin: "manual",
    statusCategory: "pending",
    maturity: "prepared",
    disposition: "selected",
  }));
  const criterion = randomUUID();
  const query = vi.fn(
    async ({ cursor, limit }: { cursor?: string; limit: number }) => {
      const offset = Number(cursor ?? 0);
      return {
        items: rows.slice(offset, offset + limit),
        nextCursor:
          offset + limit < rows.length ? String(offset + limit) : null,
      };
    },
  );
  const capture = vi.fn(async (workItemId: string) => ({
    schema: "conductor.work-context/v1",
    workspaceId,
    actorId,
    workItemId,
    version: rows.find((r) => r.workItemId === workItemId)?.version ?? 1,
    definitionRevision: 1,
    title: "Delivery",
    description: "Prepare delivery",
    intent: null,
    expectedOutcome: null,
    ancestors: [
      {
        workItemId: rootWorkItemId,
        version: 1,
        definitionRevision: 1,
        typeKey: "project",
        title: "Project",
        expectedOutcome: null,
      },
    ],
    criteria: [
      {
        id: criterion,
        revision: 1,
        title: "Evidence",
        description: "Verified",
        required: true,
      },
    ],
    references: [],
    prerequisites:
      workItemId === rows[0]?.workItemId && count > 100
        ? [
            {
              relationshipId: criterion,
              workItemId: rows[count - 1]?.workItemId,
              reason: null,
            },
          ]
        : [],
    actionable: true,
    readiness: {
      ready: true,
      unsatisfied: 0,
      prerequisites: 0,
      explicitBlockers: 0,
    },
  }));
  const authorize = vi.fn(async () => randomUUID());
  const options: CoordinatorOptions = {
    directory,
    principal: "operator",
    owner: {
      route: "owner",
      workspaceId,
      actorId,
      capture,
      prioritized: async (ids: string[]) =>
        ids.map((workItemId) => ({ workItemId, version: 1 })),
      dispatchEvents: async () => ({
        checkpoint: "fresh",
        reset: null,
        eventIds: [],
      }),
    } as unknown as CoordinatorOptions["owner"],
    authorize,
    query,
    isActive: () => true,
    binding: {
      bindingId: randomUUID(),
      bindingRevision: 1,
      rootWorkItemId,
      workspaceId,
      repositoryId: null,
      conductorScope: "scope",
      sentinelProjectId: "project",
    },
    targets: {
      verify: {
        target: {
          kind: "workflow",
          inputs: {},
          reference: {
            schema: "aixand.workflow-definition-ref/v1",
            scope: "scope",
            definitionId: "verify",
            digest: "0".repeat(64),
          },
        },
      },
    },
  };
  const open = () => {
    const instance = new WorkCoordinator(options);
    cleanups.push(() => instance.close());
    return instance;
  };
  const coordinator = open();
  const input = {
    operationKey: "draft",
    bindingRevision: 1,
    mode: "manual",
    targetId: "verify",
    source: { kind: "project" },
    limits: { concurrency: 2, maxItems: 300 },
  };
  const draft = async () =>
    (await coordinator.execute("plans.preview", input)) as WorkRunPlan;
  const approve = async (plan: WorkRunPlan) => {
    const { runPlanId, planDigest, planRevision } = plan;
    const pin = { bindingRevision: 1, runPlanId, planDigest, planRevision };
    await coordinator.execute("plans.approve", {
      operationKey: "approve",
      ...pin,
    });
    return { operationKey: "start", ...pin };
  };
  return {
    rows,
    query,
    options,
    open,
    coordinator,
    input,
    draft,
    approve,
    authorize,
  };
}

it("expands every page, orders late prerequisites and freezes the approved membership", async () => {
  const { coordinator, rows, query, draft, approve, open } = await fixture(125);
  const plan = await draft();
  expect(plan.members).toHaveLength(125);
  expect(query).toHaveBeenCalledWith({ cursor: "100", limit: 100 });
  expect(plan.members[0]?.workItemId).toBe(rows.at(-1)?.workItemId);
  const start = await approve(plan);
  rows.push({
    ...(rows[0] as PlanItem),
    origin: "discovered",
    workItemId: randomUUID(),
    disposition: "backlog",
  });
  const run = (await coordinator.execute("plans.start", start)) as WorkRun;
  expect(run.members).toHaveLength(125);
  expect(run.members.every((m) => !m.released)).toBe(true);
  const standby = open();
  expect(await standby.execute("plans.start", start)).toEqual(run);
  await expect(
    standby.execute("plans.start", {
      ...start,
      release: [rows[0]?.workItemId],
    }),
  ).rejects.toMatchObject({ code: "conflict" });
  expect(standby.canDetach()).toBe(false);
});
it("rejects version drift, actor revocation and incomplete expansion", async () => {
  const { coordinator, options, rows, draft, approve, query } = await fixture();
  const plan = await draft();
  const start = await approve(plan);
  if (rows[0]) rows[0].version++;
  await expect(coordinator.execute("plans.start", start)).rejects.toMatchObject(
    { code: "conflict" },
  );
  options.isActive = () => false;
  await expect(
    coordinator.execute("plans.get", { runPlanId: plan.runPlanId }),
  ).rejects.toMatchObject({ code: "revoked" });
  options.isActive = () => true;
  query.mockResolvedValue({ items: [], nextCursor: "invalid" });
  await expect(
    coordinator.execute("plans.preview", {
      operationKey: "second",
      bindingRevision: 1,
      mode: "manual",
      source: { kind: "project" },
    }),
  ).rejects.toMatchObject({ code: "invalid" });
});
it("requires a fresh plan revision after material changes and protects receipt disclosure", async () => {
  const { coordinator, rows, draft, input, approve } = await fixture();
  const plan = await draft();
  const { runPlanId, planRevision } = plan;
  const revised = (await coordinator.execute("plans.preview", {
    ...input,
    runPlanId,
    planRevision,
    operationKey: "revise",
    limits: { concurrency: 1 },
  })) as WorkRunPlan;
  expect(revised.planRevision).toBe(2);
  expect(revised.planDigest).not.toBe(plan.planDigest);
  await expect(approve(plan)).rejects.toMatchObject({ code: "conflict" });
  rows.length = 0;
  await expect(
    coordinator.execute("plans.preview", input),
  ).rejects.toMatchObject({ code: "not_found" });
});
it("cancels only after the retained plan is reconciled and never releases manual members on a wake", async () => {
  const { coordinator, open, draft, approve } = await fixture(3);
  const start = await approve(await draft());
  const run = (await coordinator.execute("plans.start", start)) as WorkRun;
  await coordinator.tick();
  const standby = open();
  await standby.tick();
  const waiting = (await standby.execute("runs.get", {
    runId: run.runId,
  })) as WorkRun;
  expect(
    waiting.members.every(
      (m) => !m.attemptId && m.waitReason === "manual_release",
    ),
  ).toBe(true);
  const stopping = (await coordinator.execute("runs.cancel", {
    runId: run.runId,
    expectedVersion: waiting.version,
    operationKey: "cancel",
    bindingRevision: 1,
  })) as WorkRun;
  expect(stopping.state).toBe("stopping");
  await coordinator.tick();
  expect(await standby.execute("runs.get", { runId: run.runId })).toMatchObject(
    { state: "cancelled" },
  );
  expect(coordinator.canDetach()).toBe(true);
});
it("fences concurrent claims, immutable plans and stale command versions", async () => {
  const { options, draft, coordinator, approve } = await fixture();
  const plan = await draft();
  const start = await approve(plan);
  const run = (await coordinator.execute("plans.start", start)) as WorkRun;
  const first = new RunStore(options),
    second = new RunStore(options);
  try {
    expect(first.acquire()).toBe(true);
    expect(second.acquire()).toBe(false);
    const member = run.members[0];
    if (!member) throw new Error("Missing member");
    expect(() => first.claim(run, member, 1)).toThrow();
    member.released = true;
    first.save(run, "manual_release");
    expect(first.claim(run, member, 1)).toBe(true);
    run.state = "waiting";
    member.waitReason = "policy_approval_required";
    first.save(run, "review_required", true);
    expect(first.canDispatch(run, member)).toBe(true);
    expect(second.canDispatch(run, member)).toBe(false);
    const frozen = first.plan(plan.runPlanId);
    expect(planDigest(frozen)).toBe(plan.planDigest);
    expect(planDigest({ ...frozen, mode: "automatic" })).not.toBe(
      plan.planDigest,
    );
    const pending = { runId: run.runId, attemptId: randomUUID() };
    expect(first.begin("edit", "attempts.save", pending)).toBeNull();
    const stopped = second.run(run.runId);
    stopped.stopGeneration++;
    stopped.state = "paused";
    second.save(stopped, "pause");
    expect(first.canDispatch(run, member)).toBe(false);
    expect(() => first.begin("edit", "attempts.save", pending)).toThrow(
      /stopped/,
    );
    expect(() => first.save(run, "stale", true)).toThrow();
  } finally {
    first.close();
    second.close();
  }
});
it("preserves hierarchy, deduplicates rows, blocks hidden prerequisites and rejects cycles", async () => {
  const { rows, options } = await fixture(3);
  const [parent, child, hidden] = rows as [PlanItem, PlanItem, PlanItem];
  child.parentId = parent.workItemId;
  hidden.restrictedPrerequisites = true;
  const items = new Map(rows.map((item) => [item.workItemId, item]));
  expect(
    selection(
      { kind: "project", includeParent: false },
      items,
      options.binding.rootWorkItemId,
    ).rows,
  ).toEqual([child]);
  expect(
    selection(
      {
        kind: "selection",
        includeParent: false,
        workItemIds: [child.workItemId, child.workItemId],
      },
      items,
      options.binding.rootWorkItemId,
    ).rows,
  ).toEqual([child]);
  expect(() =>
    ordered([
      { workItemId: "a", priority: 1, prerequisites: ["b"] },
      { workItemId: "b", priority: 1, prerequisites: ["a"] },
    ]),
  ).toThrow("cycle");
});
it("reports partial delivery independently from explicit cancellation and expiration", () => {
  const run = {
    members: [{ state: "completed" }, { state: "failed" }],
    state: "running",
  } as WorkRun;
  aggregate(run);
  expect(run.state).toBe("partial");
  run.stopReason = "expired";
  aggregate(run);
  expect(run.state).toBe("expired");
  run.stopReason = "cancelled";
  const active = run.members[1];
  if (!active) throw new Error("Missing active member");
  active.state = "executing";
  aggregate(run);
  expect(run.state).toBe("stopping");
});

it("requires scope review for intentionally selected discoveries and never adds them through hierarchy expansion", async () => {
  const { coordinator, rows, input, approve, authorize } = await fixture(2);
  const found = rows[1] as PlanItem;
  found.origin = "discovered";
  const project = (await coordinator.execute(
    "plans.preview",
    input,
  )) as WorkRunPlan;
  expect(project.members.map((m) => m.workItemId)).not.toContain(
    found.workItemId,
  );
  const revised = (await coordinator.execute("plans.preview", {
    ...input,
    runPlanId: project.runPlanId,
    planRevision: project.planRevision,
    operationKey: "select",
    source: { kind: "selection", workItemIds: rows.map((r) => r.workItemId) },
  })) as WorkRunPlan;
  await approve(revised);
  expect(authorize).toHaveBeenCalledWith(
    "work.scope.expand",
    expect.objectContaining({
      old_plan_digest: project.planDigest,
      new_plan_digest: revised.planDigest,
      expansion_count: 1,
    }),
  );
});
it("deduplicates supervision incidents and applies versioned review, pause and resolution controls", async () => {
  const { coordinator, options, approve, draft } = await fixture();
  const started = (await coordinator.execute(
    "plans.start",
    await approve(await draft()),
  )) as WorkRun;
  const store = new RunStore(options);
  try {
    const run = store.run(started.runId);
    const member = run.members[0];
    if (!member) throw Error("Missing member");
    member.waitReason = "version_conflict";
    store.save(run, "conflict");
    store.save(run, "same observation");
    const { items } = (await coordinator.execute("incidents.query", {
      limit: 30,
    })) as { items: { id: string; version: number }[] };
    expect(items).toHaveLength(1);
    const pin = {
      id: items[0]?.id,
      expectedVersion: 1,
      bindingRevision: 1,
      reason: "Check drift",
    };
    const request = {
      ...pin,
      operationKey: "freeze",
      intervention: "request_review",
    };
    const receipt = await coordinator.execute("incidents.intervene", request);
    expect(receipt).toMatchObject({ state: "review_requested", version: 2 });
    expect(await coordinator.receipt(request.operationKey)).toEqual(receipt);
    expect(store.run(run.runId).state).toBe("paused");
    await expect(
      coordinator.execute("incidents.resolve", {
        ...pin,
        operationKey: "stale",
      }),
    ).rejects.toThrow();
    await coordinator.execute("incidents.resolve", {
      ...pin,
      expectedVersion: 2,
      operationKey: "resolve",
    });
    expect(store.run(run.runId).state).toBe("paused");
  } finally {
    store.close();
  }
});
it("revokes the reviewed supervisor without authorizing another dispatch", async () => {
  const { coordinator, options, approve, draft } = await fixture();
  const started = (await coordinator.execute(
    "plans.start",
    await approve(await draft()),
  )) as WorkRun;
  options.targets.guard = {
    target: {
      kind: "supervisor",
      actorId: randomUUID(),
      mandate: {
        supervisor: { conversationId: randomUUID() },
        title: "Verifier",
        instruction: "Observe only the approved set.",
        completionCriteria: "Review",
        watches: [],
        limits: { maxEvaluations: 2, maxActionsPerEvaluation: 1 },
        followUpTargets: [],
      },
    },
  };
  const input = {
    operationKey: "assign-monitor",
    bindingRevision: 1,
    runId: started.runId,
    name: "Observer",
    reason: "Observe this run",
    supervisorId: "guard",
    grants: ["observe"],
    expiresAt: started.expiresAt,
  };
  const mandate = (await coordinator.execute("mandates.create", input)) as {
    id: string;
    version: number;
  };
  await coordinator.execute("mandates.revoke", {
    id: mandate.id,
    expectedVersion: mandate.version,
    bindingRevision: 1,
    operationKey: "revoke",
    reason: "Withdraw mandate",
  });
  const run = (await coordinator.execute("runs.get", {
    runId: started.runId,
  })) as WorkRun;
  expect(run.state).toBe("paused");
  await expect(
    coordinator.execute("runs.resume", {
      runId: run.runId,
      bindingRevision: 1,
      expectedVersion: run.version,
      operationKey: "resume",
    }),
  ).rejects.toThrow(/mandate/);
});

it("recovers a lost admission response without reserving again after cancellation", async () => {
  const { options, coordinator, draft, approve } = await fixture();
  const plan = await draft();
  const memberId = plan.members[0]?.workItemId;
  if (!memberId) throw Error("Missing member");
  const run = (await coordinator.execute("plans.start", {
    ...(await approve(plan)),
    release: [memberId],
  })) as WorkRun;
  const store = new RunStore(options);
  try {
    const member = run.members[0];
    if (!member) throw Error("Missing member");
    member.state = "admitting";
    member.budgetState = "reserving";
    run.stopGeneration++;
    run.stopReason = "cancelled";
    run.state = "stopping";
    store.save(run, "interrupted_reservation");
    const receiptId = randomUUID();
    const recovered = vi.fn(async () => ({
      receiptId,
      state: "held" as const,
    }));
    const budget = vi.fn(async () => ({ receiptId }));
    options.recoverBudget = recovered;
    options.budget = budget;
    await coordinator.tick();
    expect(recovered).toHaveBeenCalledWith(
      expect.objectContaining({ requestKey: member.requestKey }),
    );
    expect(budget).toHaveBeenCalledExactlyOnceWith(
      "release",
      expect.objectContaining({ receiptId }),
    );
    expect(store.run(run.runId)).toMatchObject({ state: "cancelled" });
  } finally {
    store.close();
  }
});

it("pins preview identity and expiry while an exact policy review is outstanding", async () => {
  const { options, draft, open, input } = await fixture();
  const digests: string[] = [];
  options.authorize = async (_operation, facts) => {
    if (typeof facts.plan_digest === "string") {
      digests.push(facts.plan_digest);
      if (digests.length === 1)
        throw Object.assign(new Error("review"), {
          code: "policy_approval_required",
          decision: { approval_id: randomUUID() },
        });
    }
    return randomUUID();
  };
  await expect(draft()).rejects.toMatchObject({
    code: "policy_approval_required",
  });
  const resumed = (await open().execute("plans.preview", input)) as WorkRunPlan;
  expect(digests).toEqual([resumed.planDigest, resumed.planDigest]);
});

it("recovers a crashed host lease while preserving generation fencing", async () => {
  const { options, coordinator } = await fixture();
  await coordinator.tick();
  const store = new RunStore(options);
  const db = openPrivateDatabase(options.directory, "work-runs.sqlite3");
  try {
    const child = spawnSync(process.execPath, ["-e", "process.exit(0)"]);
    expect(child.status).toBe(0);
    expect(store.acquire()).toBe(true);
    db.prepare("UPDATE leaders SET worker=? WHERE identity=?").run(
      `${child.pid}:${randomUUID()}`,
      store.identity,
    );
    expect(store.fenced()).toBe(false);
    expect(store.acquire()).toBe(true);
    expect(store.fenced()).toBe(true);
    expect(
      db
        .prepare("SELECT generation FROM leaders WHERE identity=?")
        .get(store.identity),
    ).toEqual({ generation: 2 });
  } finally {
    db.close();
    store.close();
  }
});

it("pins independent verification to the managed project route", async () => {
  const directory = await mkdtemp(join(tmpdir(), "work-route-proof-"));
  cleanups.push(() => rm(directory, { recursive: true, force: true }));
  const database = join(directory, "owner.db");
  await writeFile(database, "");
  const config = {
    database,
    workspaceId: randomUUID(),
    actorId: randomUUID(),
    python: process.execPath,
  };
  const base = workManagerBinding(config).route;
  const route = randomUUID();
  const target = {
    workspaceId: config.workspaceId,
    workItemId: randomUUID(),
    reviewerId: randomUUID(),
    definitionRevision: 2,
  };
  const proof = {
    ...target,
    acceptanceId: randomUUID(),
    workResultId: randomUUID(),
    sequence: 1,
  };
  const dispatch = vi.fn(async () => ({ value: proof }));
  const service = localWorkManager({ ...config, managed: { route, dispatch } });
  await expect(
    service.verification?.({ ...target, owner: base }),
  ).rejects.toMatchObject({ code: "owner_changed" });
  expect(dispatch).not.toHaveBeenCalled();
  await expect(
    service.verification?.({ ...target, owner: route }),
  ).resolves.toEqual({ ...proof, owner: route });
  expect(dispatch).toHaveBeenCalledExactlyOnceWith("verify-work-acceptance", {
    ...target,
    owner: route,
  });
});

it("renews only the foreground validation of a long manual release and fails closed on refusal", async () => {
  const { coordinator, options, draft, approve } = await fixture(102);
  const start = await approve(await draft());
  const run = (await coordinator.execute("plans.start", start)) as WorkRun;
  const release = [run.members[0]?.workItemId];
  const request = {
    bindingRevision: 1,
    runId: run.runId,
    expectedVersion: run.version,
    release,
  };
  let now = Date.now();
  const clock = vi.spyOn(Date, "now").mockImplementation(() => now);
  cleanups.push(() => clock.mockRestore());
  const verify = vi.fn(async () => {});
  const lease = new BindingLease(verify);
  options.isActive = () => lease.active();
  const capture = options.owner.capture;
  const started = Promise.withResolvers<void>();
  const proceed = Promise.withResolvers<void>();
  let count = 0;
  options.owner.capture = async (id) => {
    await lease.checkpoint();
    now += 600;
    if (++count === 90) {
      started.resolve();
      await proceed.promise;
    }
    return capture(id);
  };
  const resume = (operationKey: string) =>
    lease.validate(new AbortController().signal, () =>
      coordinator.execute("runs.resume", { ...request, operationKey }),
    );
  lease.renew();
  verify.mockRejectedValueOnce(new Error("Renewal refused"));
  await expect(resume("refused")).rejects.toThrow("Renewal refused");
  const unchanged = (await coordinator.execute("runs.get", {
    runId: run.runId,
  })) as WorkRun;
  expect(unchanged.version).toBe(run.version);
  expect(unchanged.members.some((m) => m.released)).toBe(false);
  count = 0;
  lease.renew();
  const resumed = resume("authorized");
  await started.promise;
  expect(lease.active()).toBe(false);
  proceed.resolve();
  const result = (await resumed) as WorkRun;
  expect(count).toBe(102);
  expect(verify).toHaveBeenCalledTimes(3);
  expect(lease.active()).toBe(false);
  expect(
    result.members.filter((m) => m.released).map((m) => m.workItemId),
  ).toEqual(release);
});

it.each(["revoked", "cancelled", "late", "expired"])(
  "does not revive validation when the lease is %s",
  async (reason) => {
    let now = Date.now();
    const clock = vi.spyOn(Date, "now").mockImplementation(() => now);
    cleanups.push(() => clock.mockRestore());
    const controller = new AbortController();
    const verify = vi.fn(async () => {
      if (reason === "revoked") {
        lease.revoke();
        lease.renew();
      } else if (reason === "cancelled") controller.abort();
      else now += 30_000;
    });
    const lease = new BindingLease(verify);
    lease.renew();
    await lease.validate(controller.signal, async () => {
      now += reason === "expired" ? 45_001 : 25_000;
      await expect(lease.checkpoint()).rejects.toMatchObject({
        code: "access_denied",
      });
      expect(lease.active()).toBe(false);
      expect(verify).toHaveBeenCalledTimes(reason === "expired" ? 0 : 1);
    });
  },
);
