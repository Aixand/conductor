import type { ConversationOwner } from "@conductor/manager-suite";
import { z } from "zod";
import { id, provider } from "./contracts.js";
import {
  conversationLaunchQuotaContext,
  exactTurnModel,
  isOpenRouterFreeModel,
} from "./quota.js";
import { ConversationError, hash } from "./scope.js";

const target = z.strictObject({
  provider: provider.optional(),
  reviewTransition: z.literal(true).optional(),
  environmentId: id,
  model: id.refine((value) => exactTurnModel(value) !== undefined),
});

function costBasis(row: z.infer<typeof target>) {
  if (row.provider !== "opencode") return "included_allowance";
  return isOpenRouterFreeModel(row.model)
    ? "openrouter_free_requests"
    : "openrouter_purchased_credits";
}
const targets = z
  .tuple([target])
  .rest(target)
  .refine(
    (list) =>
      list.length >= 2 &&
      list.length <= 5 &&
      list.every(
        (row) =>
          (costBasis(row) === costBasis(list[0])
            ? row.reviewTransition === undefined
            : row.reviewTransition === true &&
              !!row.provider &&
              !!list[0].provider) &&
          (row.provider !== "opencode" ||
            /^[^/\s#]+\/[^\s#]+(?:#[^\s#]+)?$/u.test(row.model)),
      ) &&
      new Set(list.map(({ environmentId }) => environmentId)).size ===
        list.length,
  );

export type ConversationStartFallbacks = z.infer<typeof targets>;

export function parseConversationStartFallbacks(
  raw: string,
): ConversationStartFallbacks {
  try {
    return targets.parse(JSON.parse(raw));
  } catch {
    throw new ConversationError(
      "configuration",
      "Configure two to five distinct environments with explicit models. Name both providers and set reviewTransition on each different cost basis.",
    );
  }
}

const windowState = z.object({
  state: z.enum(["available", "exhausted"]),
  remaining: z.object({
    usd: z.number().nonnegative().optional(),
    requests: z.int().nonnegative().optional(),
  }),
});

function capacity(value: unknown, unit: "usd" | "requests") {
  const parsed = windowState.safeParse(value);
  if (!parsed.success) return;
  const left = parsed.data.remaining[unit];
  if (
    left !== undefined &&
    (left === 0) === (parsed.data.state === "exhausted")
  )
    return parsed.data.state;
}

function startupState(
  context: Awaited<
    ReturnType<typeof conversationLaunchQuotaContext>
  >["context"],
  basis: ReturnType<typeof costBasis>,
) {
  if (basis === "included_allowance") {
    if (context.quota_scope !== "provider-account") return;
    if (context.quota_state === "exhausted") return "exhausted";
    if (
      context.quota_ordinary_usage_allowed === true &&
      (context.quota_state === "available" ||
        context.quota_state === "unlimited")
    )
      return "available";
    return;
  }
  if (
    context.quota_scope !== "provider-connection" ||
    context.quota_spending_cap_source !== "openrouter_current_key" ||
    context.quota_service_id !== "openrouter"
  )
    return;
  // An unusable window is never permission to change the paying connection.
  const cap = capacity(context.quota_spending_cap, "usd");
  const funds =
    basis === "openrouter_free_requests"
      ? capacity(context.quota_free_model_requests, "requests")
      : capacity(context.quota_purchased_credits, "usd");
  if (!cap || !funds) return;
  return cap === "exhausted" || funds === "exhausted"
    ? "exhausted"
    : "available";
}

export async function selectConversationStartTarget(
  owner: ConversationOwner,
  configured: ConversationStartFallbacks,
  cwd: string,
  maxAge: number,
) {
  // Service callers can supply the list directly, without using the CLI parser.
  const [primary, ...alternatives] = targets.parse(configured);
  const plan = [primary, ...alternatives].map((row) => ({
    environment_id: row.environmentId,
    provider: row.provider ?? "codex",
    model: row.model,
    cost_basis: costBasis(row),
  }));
  const primaryBasis = costBasis(primary);
  const mixed = alternatives.some((row) => costBasis(row) !== primaryBasis);
  let freshUntil = Number.POSITIVE_INFINITY;
  const exhausted: { candidate: typeof primary; fingerprint: string }[] = [];
  async function inspect(candidate: typeof primary, deadline: number) {
    const basis = costBasis(candidate);
    const selectedProvider = candidate.provider ?? "codex";
    const quota = await conversationLaunchQuotaContext(
      owner,
      {
        provider: selectedProvider,
        environmentId: candidate.environmentId,
        model: candidate.model,
        cwd,
        ...(candidate.provider !== "opencode" && {
          codexServerMode: "separate" as const,
        }),
      },
      maxAge,
    );
    // Probing later environments can take longer than an earlier observation's
    // remaining lifetime, or cross a reported reset boundary.
    const now = Date.now();
    const observed = quota.context.quota_observed_at;
    if (
      now >= deadline ||
      typeof observed !== "number" ||
      !quota.evidence ||
      quota.model !== candidate.model ||
      quota.context.quota_evidence_source !== "managed_conversation_launch" ||
      quota.context.quota_provider_retry_state === "waiting" ||
      quota.context.quota_error !== null
    ) {
      throw new ConversationError(
        "startup_quota_unavailable",
        "The configured startup target lacks fresh Manager quota evidence.",
      );
    }
    const state = startupState(quota.context, basis);
    if (!state)
      throw new ConversationError(
        "startup_quota_unavailable",
        "The configured startup target lacks a usable allowance or spending limit.",
      );
    let until = Math.floor(observed * 1000) + maxAge * 1000;
    if (state === "exhausted") {
      for (const reset of [
        quota.context.quota_retry_at,
        quota.context.quota_spending_cap_retry_at,
        quota.context.quota_free_model_retry_at,
      ]) {
        if (typeof reset === "number") until = Math.min(until, reset * 1000);
      }
    }
    return {
      quota,
      fingerprint: quota.evidence.fingerprint,
      state,
      basis,
      selectedProvider,
      until,
    };
  }

  // A review or provider reservation can outlast the readings that justified
  // skipping earlier accounts. Never select a new destination during dispatch.
  async function checkExhaustion() {
    let deadline = freshUntil;
    for (const previous of exhausted) {
      const current = await inspect(previous.candidate, deadline);
      if (
        current.state !== "exhausted" ||
        current.fingerprint !== previous.fingerprint
      )
        throw new ConversationError(
          "startup_target_changed",
          "An earlier startup target changed. Request a new selection before starting a backup.",
        );
      deadline = Math.min(deadline, current.until);
    }
    // The final workspace and destination check can yield after the probes.
    // Neither it nor a fresh probe may extend the original selection window.
    const requireFresh = () => {
      if (Date.now() >= deadline)
        throw new ConversationError(
          "startup_quota_unavailable",
          "Startup quota evidence expired before backup dispatch.",
        );
    };
    requireFresh();
    return requireFresh;
  }

  for (const candidate of [primary, ...alternatives]) {
    const { quota, fingerprint, state, basis, selectedProvider, until } =
      await inspect(candidate, freshUntil);
    freshUntil = Math.min(freshUntil, until);
    if (state === "exhausted") {
      exhausted.push({ candidate, fingerprint });
      continue;
    }
    return {
      provider: selectedProvider,
      environmentId: candidate.environmentId,
      model: candidate.model,
      quota,
      checkExhaustion: exhausted.length ? checkExhaustion : undefined,
      policyContext: {
        startup_plan: plan,
        startup_plan_digest: hash(plan),
        startup_fallback: exhausted.length > 0,
        startup_primary_environment_id: primary.environmentId,
        startup_primary_model: primary.model,
        startup_fallback_position: exhausted.length,
        startup_exhausted_targets: exhausted.map(
          ({ candidate: skipped, fingerprint }) => ({
            environment_id: skipped.environmentId,
            model: skipped.model,
            quota_fingerprint: fingerprint,
            ...(mixed && {
              provider: skipped.provider ?? "codex",
              cost_basis: costBasis(skipped),
            }),
          }),
        ),
        startup_cost_basis: basis,
        ...(basis !== primaryBasis && {
          startup_primary_provider: primary.provider,
          startup_primary_cost_basis: primaryBasis,
          startup_transition: true,
        }),
      },
    };
  }
  throw new ConversationError(
    "startup_quota_exhausted",
    "Every configured startup target has an exhausted quota window.",
  );
}
