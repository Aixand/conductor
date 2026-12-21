import { expect, test, vi } from "vitest";
import { SentinelPolicy } from "../packages/core/operations/dist/sentinel.js";
import type { ConversationOwner } from "../packages/integrations/manager-suite/dist/index.js";
import {
  parseConversationStartFallbacks,
  selectConversationStartTarget,
} from "../packages/orchestration/conversation/dist/start-fallback.js";

test("a legacy approval receipt cannot confirm a change in cost basis", async () => {
  const policy = new SentinelPolicy({
    url: "http://127.0.0.1",
    token: "fixture",
    project: "fixture-project",
    actor: "fixture-actor",
  });
  const request = {
    operation: "conversation.start",
    operationKey: "start",
    target: "test",
    scope: "scope",
    route: "a".repeat(64),
    intentDigest: "b".repeat(64),
    context: { startup_transition: true },
  };
  const send = vi.spyOn(globalThis, "fetch");
  try {
    for (const evidence of [
      { approval_id: "approval" },
      { startup_transition_reviewed: true },
    ]) {
      send.mockResolvedValueOnce(
        Response.json({
          schema_version: 1,
          decision_id: "decision",
          effect: "ALLOW",
          reason: "allowed",
          ...evidence,
        }),
      );
      await expect(policy.authorize(request)).rejects.toMatchObject({
        code: "policy_unavailable",
      });
    }
  } finally {
    send.mockRestore();
  }
});

const primary = {
  provider: "opencode",
  environmentId: "one",
  model: "openrouter/vendor/primary",
};
const backup = {
  ...primary,
  environmentId: "two",
  model: "openrouter/vendor/backup",
};
const parse = (...rows: object[]) =>
  parseConversationStartFallbacks(JSON.stringify(rows));

test("alternatives require distinct environments and explicit approval settings for cost changes", () => {
  for (const row of [
    primary,
    { ...backup, provider: "codex" },
    { ...backup, model: "openrouter/vendor/default" },
    { ...backup, model: "unknown" },
    { ...backup, model: "openrouter/vendor/backup:free#fast" },
    { ...backup, model: "openrouter/openrouter/free" },
    { ...backup, model: "openrouter/provider#unverified#variant" },
    { ...backup, key: "private" },
    { ...backup, reviewTransition: true },
    { ...backup, provider: undefined, reviewTransition: true },
    { ...backup, provider: "codex", reviewTransition: false },
  ]) {
    expect(() => parse(primary, row)).toThrow();
  }
  expect(() => parse(primary)).toThrow();
  const different = {
    ...backup,
    provider: "codex",
    model: "fixture",
    reviewTransition: true,
  };
  expect(parse(primary, different)).toHaveLength(2);
  expect(() =>
    parse({ ...primary, reviewTransition: true }, different),
  ).toThrow();
  expect(() =>
    parse(
      { environmentId: "one", model: "fixture" },
      { ...backup, reviewTransition: true },
    ),
  ).toThrow();
  expect(() =>
    parse(
      primary,
      ...[1, 2, 3, 4, 5].map((n) => ({ ...backup, environmentId: String(n) })),
    ),
  ).toThrow();
  const alternate = { environmentId: "two", model: "backup" };
  expect(() =>
    parse({ environmentId: "one", model: "default" }, alternate),
  ).toThrow();
  expect(
    parse({ environmentId: "one", model: "primary" }, alternate),
  ).toHaveLength(2);
});

const cap = {
  id: "openrouter:key",
  kind: "spending-cap",
  unit: "usd",
  status: "available",
  remaining: 10,
  remaining_percent: null,
  resets_at: null,
  scope: { surface: "openrouter-key" },
};
const funds = {
  ...cap,
  id: "openrouter:account-balance",
  kind: "allowance",
  scope: { surface: "openrouter-purchased" },
};
const empty = { status: "exhausted", remaining: 0 };
function select(
  changes: object,
  probes: string[],
  beforeBackup?: () => void,
  list = parse(primary, backup),
  alternate: object = {},
  primaryFingerprint = () => "a".repeat(64),
) {
  const owner = {
    inspectConversationLaunchQuota: async ({
      environmentId,
      model,
    }: typeof primary) => {
      probes.push(environmentId);
      if (environmentId === "two") beforeBackup?.();
      return {
        observation: {
          schema: "agent-manager/budget-1",
          provider: "opencode",
          environment_id: environmentId,
          scope: "provider-connection",
          cwd: "/work",
          status: "ok",
          observed_at: Date.now() / 1000,
          selected_model: model,
          selected_route: {
            service_id: "openrouter",
            connection_id: "fixture",
          },
          spending_cap_source: "openrouter_current_key",
          buckets: [cap, funds],
          ...(environmentId === "one" ? changes : alternate),
        },
        evidence: {
          fingerprint:
            environmentId === "one" ? primaryFingerprint() : "b".repeat(64),
          max_age_seconds: 60,
        },
      };
    },
  } as unknown as ConversationOwner;
  return selectConversationStartTarget(owner, list, "/work", 60);
}

test("free and paid fallback use the selected model's own measured window", async () => {
  const free = {
    ...backup,
    model: `${backup.model}:free#fast`,
    reviewTransition: true,
  };
  const requests = {
    ...funds,
    id: "openrouter:free-daily",
    unit: "requests",
    remaining: 3,
    window_seconds: 86400,
    resets_at: (Math.floor(Date.now() / 86400000) + 1) * 86400,
    scope: { surface: "openrouter-free", model: free.model },
  };
  const zero = { buckets: [cap, { ...funds, ...empty }] };
  const list = parse(primary, free);
  await expect(select(zero, [], undefined, list)).rejects.toMatchObject({
    code: "startup_quota_unavailable",
  });
  const chosen = await select(zero, [], undefined, list, {
    buckets: [cap, requests],
  });
  expect(chosen.policyContext).toMatchObject({
    startup_transition: true,
    startup_primary_provider: "opencode",
    startup_primary_cost_basis: "openrouter_purchased_credits",
    startup_cost_basis: "openrouter_free_requests",
    startup_exhausted_targets: [
      { provider: "opencode", cost_basis: "openrouter_purchased_credits" },
    ],
  });
  expect(chosen).not.toHaveProperty("reviewTransition");
  const paid = parse(
    { ...free, reviewTransition: undefined },
    { ...primary, reviewTransition: true },
  );
  expect(
    (
      await select({}, [], undefined, paid, {
        buckets: [cap, { ...requests, ...empty }],
      })
    ).policyContext,
  ).toMatchObject({
    startup_transition: true,
    startup_cost_basis: "openrouter_purchased_credits",
  });
});

test("an earlier reading must still be current after the backup probe", async () => {
  vi.useFakeTimers();
  try {
    for (const age of [2, 60]) {
      const probes: string[] = [];
      const resets_at = age === 2 ? Date.now() / 1000 + age : null;
      await expect(
        select(
          { buckets: [{ ...cap, ...empty, resets_at }, funds] },
          probes,
          () => vi.advanceTimersByTime(age * 1000),
        ),
      ).rejects.toMatchObject({ code: "startup_quota_unavailable" });
      expect(probes).toEqual(["one", "two"]);
    }
  } finally {
    vi.useRealTimers();
  }
});

test("handoff checks only skipped targets and binds the reviewed fingerprint", async () => {
  const probes: string[] = [];
  let fingerprint = "a".repeat(64);
  const changes = { buckets: [cap, { ...funds, ...empty }] };
  const chosen = await select(
    changes,
    probes,
    undefined,
    undefined,
    {},
    () => fingerprint,
  );
  expect(chosen.checkExhaustion).toBeTypeOf("function");
  await chosen.checkExhaustion?.();
  expect(probes).toEqual(["one", "two", "one"]);
  fingerprint = "c".repeat(64);
  await expect(chosen.checkExhaustion?.()).rejects.toMatchObject({
    code: "startup_target_changed",
  });
  changes.buckets = [];
  await expect(chosen.checkExhaustion?.()).rejects.toMatchObject({
    code: "startup_quota_unavailable",
  });
  expect((await select({}, [])).checkExhaustion).toBeUndefined();
});

test("backup handoff respects both original deadlines through the final destination check", async () => {
  vi.useFakeTimers();
  try {
    for (const expires of ["primary", "backup"]) {
      const now = Date.now() / 1000;
      const selected = await select(
        {
          buckets: [
            {
              ...cap,
              ...empty,
              resets_at: expires === "primary" ? now + 2 : null,
            },
            funds,
          ],
        },
        [],
        undefined,
        undefined,
        { observed_at: expires === "backup" ? now - 58 : now },
      );
      if (!selected.checkExhaustion) throw new Error("Missing fallback check");
      const requireFresh = await selected.checkExhaustion();
      requireFresh();
      vi.advanceTimersByTime(2000);
      expect(requireFresh).toThrow(
        expect.objectContaining({ code: "startup_quota_unavailable" }),
      );
    }
  } finally {
    vi.useRealTimers();
  }
});

test("a fresh probe cannot renew an expired reason to skip the primary", async () => {
  vi.useFakeTimers();
  try {
    for (const age of [2, 60]) {
      const resets_at = age === 2 ? Date.now() / 1000 + age : null;
      const selected = await select(
        { buckets: [{ ...cap, ...empty, resets_at }, funds] },
        [],
      );
      vi.advanceTimersByTime(age * 1000);
      await expect(selected.checkExhaustion?.()).rejects.toMatchObject({
        code: "startup_quota_unavailable",
      });
    }
  } finally {
    vi.useRealTimers();
  }
});

test("only fresh verified exhaustion advances a paid OpenRouter launch", async () => {
  for (const buckets of [
    [{ ...cap, ...empty }, funds],
    [cap, { ...funds, ...empty }],
  ]) {
    const probes: string[] = [];
    const selected = await select({ buckets }, probes);
    expect(probes).toEqual(["one", "two"]);
    expect(selected).toMatchObject({
      environmentId: "two",
      model: backup.model,
      quota: { evidence: { fingerprint: "b".repeat(64) } },
      policyContext: {
        startup_cost_basis: "openrouter_purchased_credits",
        startup_fallback: true,
        startup_exhausted_targets: [
          {
            environment_id: "one",
            model: primary.model,
            quota_fingerprint: "a".repeat(64),
          },
        ],
      },
    });
  }
  const probes: string[] = [];
  expect(await select({}, probes)).toMatchObject({
    environmentId: "one",
    policyContext: { startup_fallback: false },
  });
  expect(probes).toEqual(["one"]);
});

test("unverified, stale, disabled or partially measured targets stop before the backup", async () => {
  for (const changes of [
    { observed_at: Date.now() / 1000 - 90 },
    { status: "unavailable" },
    { selected_model: backup.model },
    { environment_id: "somewhere-else" },
    { cwd: "/elsewhere" },
    { error: { code: "authentication" } },
    { selected_route: { service_id: "other", connection_id: "wrong" } },
    { buckets: [{ ...cap, ...empty }] },
    { buckets: [{ ...cap, status: "disabled", remaining: 0 }, funds] },
    { buckets: [{ ...cap, status: "unlimited", remaining: null }, funds] },
    { buckets: [cap, { ...funds, scope: {} }] },
    { buckets: [cap, { ...funds, remaining: 0 }] },
    { buckets: [cap, cap, funds] },
  ]) {
    const probes: string[] = [];
    await expect(select(changes, probes)).rejects.toMatchObject({
      code: "startup_quota_unavailable",
    });
    expect(probes).toEqual(["one"]);
  }
});
