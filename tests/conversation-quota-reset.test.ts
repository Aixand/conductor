import { expect, test } from "vitest";
import type {
  ConversationOwner,
  JsonValue,
} from "../packages/integrations/manager-suite/dist/index.js";
import {
  conversationLaunchQuotaContext,
  forkQuotaContext,
  nativeQuotaContext,
  quotaContext,
  resumeQuotaContext,
  turnQuotaContext,
} from "../packages/orchestration/conversation/dist/quota.js";

const target = {
  provider: "codex",
  environmentId: "work",
  cwd: "/work",
  model: "ordinary",
} as const;
const evidence = { fingerprint: "a".repeat(64), max_age_seconds: 60 };
test("binds the private OpenRouter quota only to fresh funded turn observations", async () => {
  const quota = { cap_state: "available", remaining_microusd: 2000000 };
  const reading = {
    schema: "orchestration-mcp/funded-openrouter-quota-1",
    environment_id: "worker",
    cwd: "/work",
    model: "openrouter/openai/gpt-4o-mini",
    quota,
    evidence,
  };
  const owner = (changes: object) =>
    ({
      inspectConversationTurnQuota: async () => ({ ...reading, ...changes }),
      inspectConversationForkQuota: async () => ({ ...reading, ...changes }),
    }) as unknown as ConversationOwner;
  expect(await turnQuotaContext(owner({}), "worker", 60)).toMatchObject({
    evidence,
    target: { provider: "opencode", environmentId: "worker", cwd: "/work" },
    context: {
      delegation_capture_quota: quota,
      quota_evidence_fingerprint: evidence.fingerprint,
    },
  });
  const account = {
    cap_state: "unlimited",
    account_remaining_microusd: 1000000,
  };
  expect(
    await turnQuotaContext(owner({ quota: account }), "worker", 60),
  ).toMatchObject({
    context: { delegation_capture_quota: account },
  });
  for (const changes of [
    { quota: { cap_state: "available" } },
    { quota: { ...account, remaining_microusd: 1 } },
    { quota: { ...account, account_remaining_microusd: 0 } },
    { quota: { ...quota, account_remaining_microusd: -1 } },
    { quota: { ...quota, account_remaining_microusd: 0.5 } },
    { quota: { ...quota, remaining_microusd: 0 } },
    { quota: { ...quota, free_daily_remaining: 0 } },
    { model: "unscoped" },
    { evidence: { ...evidence, max_age_seconds: 61 } },
  ]) {
    expect(
      (await turnQuotaContext(owner(changes), "worker", 60)).evidence,
    ).toBeUndefined();
  }
  expect(
    (await forkQuotaContext(owner({}), "worker", 60)).evidence,
  ).toBeUndefined();
});

test("only honors bounded funded provider waits for the requested turn freshness", async () => {
  const waiting = {
    schema: "orchestration-mcp/funded-openrouter-wait-1",
    max_age_seconds: 60,
    retry_after_seconds: 17,
  };
  const owner = (changes: object) =>
    ({
      inspectConversationTurnQuota: async () => ({ ...waiting, ...changes }),
      inspectConversationForkQuota: async () => ({ ...waiting, ...changes }),
    }) as unknown as ConversationOwner;
  await expect(turnQuotaContext(owner({}), "worker", 60)).rejects.toMatchObject(
    {
      code: "delegation_provider_retry_waiting",
      retryAfterSeconds: 17,
    },
  );
  for (const changes of [
    { max_age_seconds: 61 },
    { schema: "unknown" },
    { evidence },
    ...[0, -1, 0.5, 86401, true, "1"].map((retry_after_seconds) => ({
      retry_after_seconds,
    })),
  ]) {
    expect(await turnQuotaContext(owner(changes), "worker", 60)).toEqual({
      context: { quota_state: "unavailable", quota_error: "invalid-response" },
    });
  }
  expect(await forkQuotaContext(owner({}), "worker", 60)).toEqual({
    context: { quota_state: "unavailable", quota_error: "invalid-response" },
  });
});

const now = Math.floor(Date.now() / 1000);
function windowRow(id: string, reset: number | null, status = "exhausted") {
  return {
    id,
    kind: "allowance",
    unit: "percent",
    scope: {},
    status,
    resets_at: reset,
    remaining: 0,
    remaining_percent: 0,
  };
}
function reading(buckets: JsonValue[]) {
  return {
    schema: "agent-manager/budget-1",
    provider: target.provider,
    environment_id: target.environmentId,
    scope: "provider-account",
    status: "ok",
    observed_at: now,
    ordinary_usage_allowed: false,
    selected_model: target.model,
    cwd: target.cwd,
    buckets,
  };
}

test("bound launches, forks, replacements and turns share the latest applicable exhausted reset", async () => {
  const observation = reading([
    windowRow("short", now + 100),
    windowRow("long", now + 300),
    { ...windowRow("other", now + 900), scope: { model: "different" } },
    windowRow("unused", now + 800, "available"),
  ]);
  const owner = {
    inspectConversationLaunchQuota: async () => ({ observation, evidence }),
    inspectNativeLaunchQuota: async () => ({ observation, evidence }),
    inspectConversationForkQuota: async () => ({
      observation,
      evidence,
      last_turn_id: "parent-turn",
    }),
    inspectConversationResumeQuota: async () => ({
      observation,
      evidence,
      mode: "replacement",
    }),
    inspectConversationTurnQuota: async () => ({ observation, evidence }),
  } as unknown as ConversationOwner;
  for (const { context } of await Promise.all([
    conversationLaunchQuotaContext(owner, target, 60),
    nativeQuotaContext(owner, { ...target, profile: "work" }, 60),
    forkQuotaContext(owner, "chat", 60),
    resumeQuotaContext(owner, "chat", 60),
    turnQuotaContext(owner, "chat", 60),
  ])) {
    expect(context).toMatchObject({
      quota_state: "exhausted",
      quota_retry_at: now + 300,
      quota_allowance: { remaining: {} },
    });
    expect(context.quota_spending_cap_retry_at).toBeUndefined();
  }
  const cached = await conversationLaunchQuotaContext(
    { cachedBudgets: async () => ({ budgets: [observation] }) },
    target,
    60,
  );
  expect(cached.context.quota_retry_at).toBeUndefined();
});

test("a reset never substitutes for a fresh verified observation", async () => {
  const row = windowRow("first", now + 100);
  const inspect = async (observation: JsonValue) =>
    (
      await conversationLaunchQuotaContext(
        {
          inspectConversationLaunchQuota: async () => ({
            observation,
            evidence,
          }),
        },
        target,
        60,
      )
    ).context;
  for (const observation of [
    reading([windowRow("available", now + 100, "available")]),
    reading([row, windowRow("missing", null)]),
    reading([row, windowRow("disabled", now + 120, "disabled")]),
    reading([row, windowRow("unknown", now + 120, "unknown")]),
    reading([row, windowRow("invalid", 1e15)]),
    { ...reading([row]), observed_at: now - 61 },
    { ...reading([row]), environment_id: "another" },
  ]) {
    expect((await inspect(observation)).quota_retry_at).toBeUndefined();
  }
  const elapsed = await inspect(reading([row, windowRow("expired", now - 1)]));
  expect(elapsed.quota_state).toBe("stale");
  expect(elapsed.quota_retry_at).toBeUndefined();
});

test("reviewed OpenRouter key windows do not predict account credit availability", async () => {
  const opencode = {
    ...target,
    provider: "opencode",
    model: "openrouter/fixture",
  } as const;
  const cap = (id: string, reset: number | null) => ({
    ...windowRow(id, reset),
    kind: "spending-cap",
    unit: "usd",
  });
  const inspect = async (second: number | null) =>
    (
      await conversationLaunchQuotaContext(
        {
          inspectConversationLaunchQuota: async () => ({
            observation: {
              ...reading([
                cap("key", now + 300),
                cap("workspace", second),
                windowRow("balance", null, "unknown"),
              ]),
              provider: "opencode",
              scope: "provider-connection",
              selected_model: opencode.model,
              ordinary_usage_allowed: true,
              spending_cap_source: "openrouter_current_key",
              selected_route: {
                service_id: "openrouter",
                connection_id: "key",
              },
            },
            evidence,
          }),
        },
        opencode,
        60,
      )
    ).context;
  const context = await inspect(now + 900);
  expect(context.quota_state).toBe("unknown");
  expect(context.quota_spending_cap_retry_at).toBe(now + 900);
  expect(context.quota_retry_at).toBeUndefined();
  expect((await inspect(null)).quota_spending_cap_retry_at).toBeUndefined();
});

test("qualified Codex credit balances never mask included allowance or authorize overflow", async () => {
  const credit = {
    ...windowRow("paid", null, "available"),
    unit: "credits",
    remaining: 12,
    remaining_percent: null,
  };
  const inspect = async (observation: JsonValue) =>
    (
      await nativeQuotaContext(
        { inspectNativeLaunchQuota: async () => ({ observation, evidence }) },
        { ...target, profile: "work" },
        60,
      )
    ).context;
  const blocked = reading([windowRow("included", now + 300), credit]);
  expect(await inspect(blocked)).toMatchObject({
    quota_state: "exhausted",
    quota_retry_at: now + 300,
    quota_allowance: { remaining: {} },
    quota_overflow_credits: { state: "available", remaining: { credits: 12 } },
  });
  const { ordinary_usage_allowed: _, ...unqualified } = blocked;
  expect((await inspect(unqualified)).quota_overflow_credits).toBeUndefined();
  expect(await inspect({ ...blocked, observed_at: now - 80 })).toMatchObject({
    quota_state: "stale",
    quota_overflow_credits: { state: "stale", remaining: {} },
  });
  const onlyCredits = await inspect({
    ...reading([credit]),
    ordinary_usage_allowed: true,
  });
  expect(onlyCredits.quota_state).toBe("unknown");
  expect(onlyCredits.quota_retry_at).toBeUndefined();
});

test("only bound current OpenRouter launches, replacements and turns report the provider wait", async () => {
  const inspect = async (
    changes: object,
    proof: typeof evidence | null = evidence,
  ) => {
    const observation = {
      ...reading([]),
      provider: "opencode",
      scope: "provider-connection",
      selected_model: "openrouter/vendor/model",
      ordinary_usage_allowed: undefined,
      spending_cap_source: "openrouter_current_key",
      selected_route: { service_id: "openrouter", connection_id: "fixture" },
      ...changes,
    };
    const read = async () => ({ observation, evidence: proof });
    const owner = {
      inspectConversationTurnQuota: read,
      inspectConversationLaunchQuota: read,
      inspectConversationResumeQuota: async () => ({
        ...(await read()),
        mode: "replacement",
      }),
    } as unknown as ConversationOwner;
    const turn = await turnQuotaContext(owner, "chat", 60);
    const launch = await conversationLaunchQuotaContext(
      owner,
      {
        ...target,
        provider: "opencode",
        model: observation.selected_model,
      },
      60,
    );
    const resume = await resumeQuotaContext(owner, "chat", 60);
    for (const { context } of [launch, resume]) {
      expect(context.quota_provider_retry_state).toBe(
        turn.context.quota_provider_retry_state,
      );
      expect(context.quota_provider_retry_at).toBe(
        turn.context.quota_provider_retry_at,
      );
    }
    return turn.context;
  };
  const waiting = { provider_retry_at_ms: now * 1000 + 4999 };
  expect(await inspect(waiting)).toMatchObject({
    quota_provider_retry_state: "waiting",
    quota_provider_retry_at: now + 4.999,
  });
  expect(
    await inspect({ provider_retry_at_ms: 0, status: "partial" }),
  ).toMatchObject({
    quota_provider_retry_state: "ready",
  });
  for (const context of [
    await inspect({}),
    await inspect(waiting, null),
    await inspect({ ...waiting, observed_at: now - 61 }),
    await inspect({ ...waiting, status: "unknown" }),
    await inspect({ provider_retry_at_ms: -1 }),
    await inspect({ provider_retry_at_ms: 1.5 }),
  ]) {
    expect(context).not.toHaveProperty("quota_provider_retry_state");
    expect(context).not.toHaveProperty("quota_provider_retry_at");
  }
});

test("free OpenRouter requests require the selected free model and a current daily window", async () => {
  const midnight = (Math.floor(now / 86400) + 1) * 86400;
  const free = "openrouter/vendor/model:free#fast";
  const inspect = async (
    model: string,
    changes: object = {},
    observed = now,
  ) => {
    const observation = {
      ...reading([
        {
          ...windowRow("openrouter:free-daily", midnight),
          unit: "requests",
          window_seconds: 86400,
          remaining_percent: null,
          scope: { model, surface: "openrouter-free" },
          ...changes,
        },
        {
          ...windowRow("balance", null, "unknown"),
          unit: "usd",
          remaining: null,
        },
      ]),
      provider: "opencode",
      scope: "provider-connection",
      selected_model: model,
      ordinary_usage_allowed: undefined,
      observed_at: observed,
      spending_cap_source: "openrouter_current_key",
      selected_route: { service_id: "openrouter", connection_id: "fixture" },
    };
    const owner = {
      inspectConversationTurnQuota: async () => ({ observation, evidence }),
      inspectConversationLaunchQuota: async () => ({ observation, evidence }),
      inspectConversationResumeQuota: async () => ({
        observation,
        evidence,
        mode: "replacement",
      }),
    } as unknown as ConversationOwner;
    const launch = await conversationLaunchQuotaContext(
      owner,
      { ...target, provider: "opencode", model },
      60,
    );
    const turn = await turnQuotaContext(owner, "chat", 60);
    const resume = await resumeQuotaContext(owner, "chat", 60);
    for (const { context } of [launch, resume]) {
      expect(context.quota_free_model_requests).toEqual(
        turn.context.quota_free_model_requests,
      );
      expect(context.quota_free_model_retry_at).toEqual(
        turn.context.quota_free_model_retry_at,
      );
    }
    return turn.context;
  };
  expect(await inspect(free)).toMatchObject({
    quota_state: "unknown",
    quota_free_model_requests: {
      state: "exhausted",
      remaining: { requests: 0 },
    },
    quota_free_model_retry_at: midnight,
  });
  expect(
    await inspect("openrouter/openrouter/free", {
      status: "available",
      remaining: 5,
    }),
  ).toMatchObject({
    quota_free_model_requests: {
      state: "available",
      remaining: { requests: 5 },
    },
  });
  expect(
    (await inspect("openrouter/vendor/paid")).quota_free_model_requests,
  ).toBeUndefined();
  for (const invalid of [
    { scope: {} },
    { unit: "usd" },
    { resets_at: midnight + 100 },
    { status: "available", remaining: 1.5 },
  ]) {
    const context = await inspect(free, invalid);
    expect(context.quota_free_model_requests).toMatchObject({
      state: "unknown",
    });
    expect(context.quota_free_model_retry_at).toBeUndefined();
  }
  expect(
    (await inspect(free, {}, now - 90)).quota_free_model_requests,
  ).toMatchObject({ state: "stale" });
});

test("purchased funds stay separate on managed OpenRouter starts, replacements and turns", async () => {
  const model = "openrouter/vendor/paid";
  const balance = {
    ...windowRow("openrouter:account-balance", null, "available"),
    unit: "usd",
    remaining: 4.999999,
    remaining_percent: null,
    scope: { surface: "openrouter-purchased" },
  };
  const cached = await quotaContext(
    {
      cachedBudgets: async () => ({
        budgets: [
          {
            ...reading([balance]),
            provider: "opencode",
            scope: "provider-connection",
            selected_route: {
              service_id: "openrouter",
              connection_id: "fixture",
            },
            selected_model: model,
            ordinary_usage_allowed: true,
          },
        ],
      }),
    },
    { ...target, provider: "opencode" },
    model,
    60,
  );
  expect(cached.quota_purchased_credits).toBeUndefined();
  expect(cached.quota_state).toBe("unknown");
  const inspect = async (
    changes: object = {},
    observed = now,
    changed = false,
  ) => {
    const observation = {
      ...reading([{ ...balance, ...changes }]),
      ...(changed && { payer_state: "changed" }),
      provider: "opencode",
      scope: "provider-connection",
      selected_model: model,
      ordinary_usage_allowed: undefined,
      observed_at: observed,
      spending_cap_source: "openrouter_current_key",
      selected_route: { service_id: "openrouter", connection_id: "fixture" },
    };
    const owner = {
      inspectConversationTurnQuota: async () => ({ observation, evidence }),
      inspectConversationLaunchQuota: async () => ({ observation, evidence }),
      inspectConversationResumeQuota: async () => ({
        observation,
        evidence,
        mode: "replacement",
      }),
    } as unknown as ConversationOwner;
    const turn = await turnQuotaContext(owner, "chat", 60);
    if (changed) return turn.context;
    const launch = await conversationLaunchQuotaContext(
      owner,
      { ...target, provider: "opencode", model },
      60,
    );
    const resume = await resumeQuotaContext(owner, "chat", 60);
    for (const { context } of [launch, resume]) {
      expect(context.quota_purchased_credits).toEqual(
        turn.context.quota_purchased_credits,
      );
    }
    return turn.context;
  };
  expect(await inspect()).toMatchObject({
    quota_state: "unknown",
    quota_spending_cap: { state: "unknown" },
    quota_purchased_credits: {
      state: "available",
      remaining: { usd: 4.999999 },
    },
  });
  expect((await inspect({}, now - 90)).quota_purchased_credits).toMatchObject({
    state: "stale",
    remaining: {},
  });
  expect(
    (await inspect({ status: "exhausted", remaining: 0 }))
      .quota_purchased_credits,
  ).toMatchObject({ state: "exhausted", remaining: { usd: 0 } });
  for (const changes of [
    { scope: {} },
    { scope: { ...balance.scope, limit_id: "workspace" } },
    { window_seconds: 60 },
    { remaining: 0.0000001 },
    { remaining: 0 },
    { unit: "credits" },
    { status: "unknown" },
    { resets_at: now + 300 },
  ]) {
    expect((await inspect(changes)).quota_purchased_credits).toBeUndefined();
    expect(
      (await inspect(changes, now, true)).quota_purchased_credits,
    ).toMatchObject({ state: "unknown" });
  }
  // Agent Manager's key-only reader includes an unmeasured placeholder.
  const placeholder = { scope: {}, status: "unknown", remaining: null };
  expect(
    (await inspect(placeholder, now, true)).quota_purchased_credits,
  ).toBeUndefined();
  expect(
    (await inspect({ ...placeholder, scope: balance.scope }, now, true))
      .quota_purchased_credits,
  ).toMatchObject({ state: "unknown" });
  expect((await inspect({}, now, true)).quota_purchased_credits).toMatchObject({
    state: "available",
    remaining: { usd: 4.999999 },
  });
});
