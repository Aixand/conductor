import { canonicalDigest, operationScope } from "@conductor/operations";
import { z } from "zod";
import { WorkError } from "./contracts.js";
import {
  type Binding,
  type Data,
  denied,
  translate,
  unavailable,
} from "./host-owner.js";
import type { Runtime } from "./host-runtime.js";
import type { CoordinatorOptions } from "./plan-contracts.js";
import { resolveWorkUsage } from "./usage.js";

type Command = Record<string, string | number>;
const amount = z.int().nonnegative();
const response = z.strictObject({
  receiptId: z.uuid(),
  state: z.enum(["held", "released", "settled"]),
  costMicros: amount.nullable(),
  tokens: amount.nullable(),
});
const change = z.strictObject({
  operationKey: operationScope,
  bindingRevision: z.int().positive(),
  expectedVersion: amount,
  maxCostMicros: z.int().positive(),
  reason: z.string().trim().min(1).max(1024),
  id: z.uuid().optional(),
});
async function send(
  runtime: Runtime,
  binding: Binding,
  operation: string,
  command: Command,
) {
  const { auth } = runtime;
  const facts = {
    surface: "budget",
    action: command.action ?? "query",
    scope_digest: canonicalDigest(command),
    ...(command.run_id && {
      run_id: command.run_id,
      work_item_id: command.item as string,
      plan_digest: command.plan_digest as string,
      target_kind: command.target_kind as string,
      generation: command.generation as number,
    }),
    ...(command.max_cost && { max_cost_micros: command.max_cost }),
  };
  const decision = await auth.authorize(binding, operation, facts, "budget");
  if (!runtime.active(binding)) denied();
  return z
    .record(z.string(), z.unknown())
    .parse(
      translate(await auth.policy.manageWorkBudget(decision, command), false),
    );
}
export async function budgetCommand(
  runtime: Runtime,
  binding: Binding,
  action: string,
  input: Data,
) {
  if (action === "budget.query") {
    z.strictObject({
      limit: amount.optional(),
      cursor: z.string().optional(),
      query: z.string().optional(),
    }).parse(input);
    const row = await send(runtime, binding, "work.plan.inspect", {
      binding_id: binding.bindingId,
      action: "query",
    });
    return { items: [row], nextCursor: null };
  }
  const value = change.parse(input);
  if (value.id && value.id !== binding.bindingId) denied();
  const access = await runtime.owner.call(binding, "access", {});
  if (
    !z.array(z.string()).parse(access.capabilities).includes("workspace.write")
  )
    denied();
  return send(runtime, binding, "work.workspace.admin", {
    action: "change",
    binding_id: binding.bindingId,
    operation_key: value.operationKey,
    expected_version: value.expectedVersion,
    max_cost: value.maxCostMicros,
    reason_digest: canonicalDigest(value.reason),
  });
}
type Callback = NonNullable<CoordinatorOptions["budget"]>;
export async function recoverBudget(
  runtime: Runtime,
  binding: Binding,
  input: Parameters<Callback>[1],
) {
  const target = runtime.owner.profile.targets[input.targetId];
  if (!target) return unavailable();
  const lookup: Command = {
    action: "recover",
    binding_id: binding.bindingId,
    run_id: input.runId,
    plan_id: input.runPlanId,
    plan_digest: input.planDigest,
    item: input.workItemId,
    generation: input.generation,
    request_key: canonicalDigest(input.requestKey),
    target_id: input.targetId,
    target_kind: input.lane ?? target.target.kind,
  };
  if (input.lane === "test") {
    if (!input.testProfileId) return denied();
    lookup.test_profile_id = input.testProfileId;
  }
  const data = z
    .discriminatedUnion("state", [
      z.strictObject({ state: z.literal("absent") }),
      z.strictObject({
        state: z.enum(["held", "released", "settled"]),
        receiptId: z.uuid(),
      }),
    ])
    .parse(await send(runtime, binding, "work.plan.reconcile", lookup));
  if (data.state === "absent") return { state: data.state, receiptId: "" };
  if (input.receiptId && data.receiptId !== input.receiptId) denied();
  return data;
}

export async function runBudget(
  runtime: Runtime,
  binding: Binding,
  action: Parameters<Callback>[0],
  input: Parameters<Callback>[1],
) {
  const target = runtime.owner.profile.targets[input.targetId];
  if (!target) return unavailable();
  const command: Command = {
    action,
    binding_id: binding.bindingId,
    run_id: input.runId,
    plan_id: input.runPlanId,
    plan_digest: input.planDigest,
    item: input.workItemId,
    generation: input.generation,
    request_key: canonicalDigest(input.requestKey),
    target_id: input.targetId,
    target_kind: input.lane ?? target.target.kind,
    concurrency: input.limits.concurrency,
  };
  for (const [key, value] of Object.entries({
    test_profile_id: input.testProfileId,
    forecast_cost: input.forecastMicros,
    forecast_tokens: input.forecastTokens,
    max_cost: input.limits.maxCostMicros,
    max_tokens: input.limits.maxTokens,
    member_cost: input.limits.maxMemberCostMicros,
    member_tokens: input.limits.maxMemberTokens,
    schedule_cost: input.schedule?.maxCostMicros,
    schedule_tokens: input.schedule?.maxTokens,
    receipt: input.receiptId,
  }))
    if (value !== undefined) command[key] = value;
  if (input.lane === "test") {
    if (
      !input.testProfileId ||
      input.forecastTokens !== undefined ||
      !input.forecastMicros
    )
      denied();
    const enrolled =
      runtime.owner.profile.repositories[binding.suiteProjectId]?.profiles[
        input.testProfileId
      ];
    if (!enrolled || enrolled.costMicros !== input.forecastMicros) denied();
    if (action === "settle") {
      const check = input.test;
      if (
        !check ||
        check.profileId !== input.testProfileId ||
        check.costMicros !== enrolled.costMicros
      )
        return denied();
      command.source = check.decisionId;
      command.test_receipt_id = check.receiptId;
    }
  } else if (action === "settle") {
    if (!input.reference) denied();
    const usage = await resolveWorkUsage(input.reference, runtime.directory);
    if (usage.settled) command.source = usage.sourceId;
    if (
      (input.forecastMicros && usage.costMicros === undefined) ||
      (input.forecastTokens && usage.tokens === undefined)
    )
      throw new WorkError(
        "meter_pending",
        "Waiting for the native cost and token receipts.",
      );
  }
  if (action === "release" && input.reference) denied();
  const result = response.parse(
    await send(
      runtime,
      binding,
      action === "settle" || action === "release"
        ? "work.plan.reconcile"
        : "work.plan.start",
      command,
    ),
  );
  if (input.receiptId && input.receiptId !== result.receiptId) denied();
  if (
    result.state !==
    (action === "settle"
      ? "settled"
      : action === "release"
        ? "released"
        : "held")
  )
    denied();
  return {
    receiptId: result.receiptId,
    costMicros: result.costMicros ?? undefined,
    tokens: result.tokens ?? undefined,
  };
}

type PlanningCharge = {
  sessionId: string;
  proposalId: string;
  digest: string;
  forecastMicros: number;
  forecastTokens: number;
  maxCostMicros: number;
  maxTokens: number;
  receiptId?: string;
  conversationId?: string;
  turnId?: string;
};
export async function planningBudget(
  runtime: Runtime,
  binding: Binding,
  action: Parameters<Callback>[0],
  input: PlanningCharge,
) {
  const { auth, owner } = runtime;
  await runtime.check(binding);
  const command: Command = {
    action,
    binding_id: binding.bindingId,
    run_id: input.sessionId,
    plan_id: input.proposalId,
    plan_digest: input.digest,
    item: binding.rootWorkItemId ?? denied(),
    generation: 1,
    request_key: canonicalDigest(["planner", input.sessionId]),
    target_id: "planner",
    target_kind: "planner",
    concurrency: 1,
    forecast_cost: input.forecastMicros,
    forecast_tokens: input.forecastTokens,
    max_cost: input.maxCostMicros,
    max_tokens: input.maxTokens,
    schedule_cost: input.maxCostMicros,
    schedule_tokens: input.maxTokens,
    ...(input.receiptId && { receipt: input.receiptId }),
  };
  if (action === "settle") {
    if (!input.conversationId || !input.turnId) return unavailable();
    const result = await auth.policy.inspectWorkUsage(auth.scope, owner.route, {
      kind: "supervisor",
      turns: [{ conversation_id: input.conversationId, turn_id: input.turnId }],
    });
    if (
      !result?.settled ||
      result.cost_micros === undefined ||
      result.tokens === undefined
    )
      return unavailable();
    command.source = result.source_id;
  }
  if (action === "release" && input.turnId) denied();
  const result = response.parse(
    await send(runtime, binding, "work.proposal.generate", command),
  );
  if (input.receiptId && input.receiptId !== result.receiptId) denied();
  if (
    result.state !==
    (action === "settle"
      ? "settled"
      : action === "release"
        ? "released"
        : "held")
  )
    denied();
  return {
    receiptId: result.receiptId,
    costMicros: result.costMicros ?? undefined,
    tokens: result.tokens ?? undefined,
  };
}
