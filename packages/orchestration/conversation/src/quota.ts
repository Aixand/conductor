import {
  type ConversationLaunchTarget,
  type ConversationOwner,
  type JsonValue,
  ManagerHostError,
  type NativeLaunchTarget,
  type NativeQuotaEvidence,
  type QuotaEvidence,
} from "@conductor/manager-suite";
import type { GovernedOperation } from "@conductor/operations/sentinel";
import { z } from "zod";
import { FundedProviderWait } from "./scope.js";

const units = ["percent", "requests", "credits", "usd"] as const;
const bucket = z.object({
  id: z.string().min(1).max(256),
  kind: z.enum(["allowance", "spending-cap"]),
  unit: z.enum(units),
  status: z.enum([
    "available",
    "exhausted",
    "disabled",
    "unlimited",
    "stale",
    "unknown",
  ]),
  remaining: z.number().nonnegative().nullable(),
  remaining_percent: z.number().min(0).max(100).nullable(),
  resets_at: z.number().nonnegative().max(253402300799).nullable(),
  window_seconds: z.number().nonnegative().nullish(),
  scope: z.object({
    model: z.string().optional(),
    model_group: z.string().optional(),
    surface: z.string().optional(),
    limit_id: z.string().optional(),
  }),
});

const observation = z.object({
  schema: z.literal("agent-manager/budget-1"),
  provider: z.string(),
  environment_id: z.string(),
  scope: z.enum(["provider-account", "provider-connection"]),
  status: z.enum([
    "ok",
    "partial",
    "stale",
    "unknown",
    "unsupported",
    "unavailable",
  ]),
  observed_at: z.number().nonnegative().nullable(),
  ordinary_usage_allowed: z.boolean().optional(),
  spending_cap_source: z.literal("openrouter_current_key").optional(),
  cwd: z.string().nullish(),
  selected_model: z.string().min(1).nullish(),
  selected_route: z
    .object({
      connection_id: z.string().min(1).nullish(),
      service_id: z.string().min(1).nullish(),
    })
    .nullish(),
  error: z
    .object({
      code: z.enum([
        "authentication",
        "timeout",
        "unavailable",
        "unsupported",
        "invalid-response",
        "missing-cli",
      ]),
    })
    .nullish(),
  buckets: z.array(bucket).max(128),
});

type BudgetBucket = z.infer<typeof bucket>;
type QuotaEvidenceState = "unknown" | "unavailable" | "unsupported" | "stale";
type QuotaTarget = { provider: string; environmentId: string; cwd: string };
type QuotaFacts = NonNullable<GovernedOperation["context"]>;
const boundObservation = z.object({
  observation: observation.nullable(),
  evidence: z
    .object({
      fingerprint: z.string().regex(/^[0-9a-f]{64}$/u),
      max_age_seconds: z.int().min(1).max(3600),
    })
    .nullable(),
  reason: z.string().nullish(),
});

const managedCodexBudget = observation.extend({
  provider: z.literal("codex"),
  environment_id: z.string().min(1),
  scope: z.literal("provider-account"),
  cwd: z.string().min(1),
  selected_model: z.string().min(1),
  ordinary_usage_allowed: z.boolean(),
  codex_server_mode: z.literal("shared").optional(),
});

const managedCodexObservation = boundObservation.extend({
  observation: managedCodexBudget
    .extend({
      payer_state: z.enum(["unestablished", "unchanged", "changed"]).optional(),
    })
    .nullable(),
});
const managedOpenCodeBudget = observation.extend({
  provider: z.literal("opencode"),
  environment_id: z.string().min(1),
  scope: z.literal("provider-connection"),
  cwd: z.string().min(1),
  selected_model: z.string().min(1),
  selected_route: z.object({
    service_id: z.literal("openrouter"),
    connection_id: z.string().min(1),
  }),
  spending_cap_source: z.literal("openrouter_current_key"),
  provider_retry_at_ms: z.int().nonnegative().optional(),
  payer_state: z.enum(["unestablished", "unchanged", "changed"]).optional(),
});
const fundedBalances = {
  account_remaining_microusd: z.int().positive().optional(),
  free_daily_remaining: z.int().positive().optional(),
};
export const fundedOpenRouterLimits = z.discriminatedUnion("cap_state", [
  z.strictObject({
    cap_state: z.literal("available"),
    remaining_microusd: z.int().positive(),
    ...fundedBalances,
  }),
  z.strictObject({
    cap_state: z.literal("unlimited"),
    ...fundedBalances,
  }),
]);
const fundedOpenRouterWait = z.strictObject({
  schema: z.literal("orchestration-mcp/funded-openrouter-wait-1"),
  max_age_seconds: z.int().positive(),
  retry_after_seconds: z.int().positive().max(86400),
});
const fundedOpenRouterQuota = z.strictObject({
  schema: z.literal("orchestration-mcp/funded-openrouter-quota-1"),
  environment_id: z.string().min(1),
  cwd: z.string().min(1),
  model: z.string().startsWith("openrouter/"),
  evidence: boundObservation.shape.evidence.unwrap(),
  quota: fundedOpenRouterLimits,
});
const managedTurnObservation = boundObservation.extend({
  observation: z
    .union([
      managedCodexObservation.shape.observation.unwrap(),
      managedOpenCodeBudget,
    ])
    .nullable(),
});
const codexProviderRoute = z
  .string()
  .regex(/^native-codex:[0-9a-f]{64}$/u)
  .optional();
const resumeObservation = managedTurnObservation.extend({
  mode: z.enum(["attach", "replacement", "unknown"]),
  provider_route: z
    .string()
    .regex(/^native-(codex|openrouter):[0-9a-f]{64}$/u)
    .optional(),
});
const forkObservation = managedCodexObservation.extend({
  provider_route: codexProviderRoute,
  last_turn_id: z.string().min(1).max(256).optional(),
  resource_snapshot_ref: z.string().min(1).max(256).nullish(),
  access: z
    .object({
      sandbox: z.string().nullable(),
      permission_profile: z.string().nullable(),
      approval_policy: z.string().nullable(),
    })
    .optional(),
});

const managedCodexLaunchObservation = boundObservation.extend({
  observation: managedCodexBudget
    .extend({
      selected_model: z.string().min(1).nullable(),
      model_source: z.enum(["workspace_config", "provider_default"]).optional(),
    })
    .nullable(),
});

function bucketState(rows: BudgetBucket[], now: number) {
  if (
    rows.some(
      (row) =>
        row.status === "stale" ||
        (row.resets_at !== null && row.resets_at <= now),
    )
  )
    return "stale";
  if (rows.some((row) => row.status === "exhausted")) return "exhausted";
  if (rows.some((row) => row.status === "disabled")) return "disabled";
  if (!rows.length || rows.some((row) => row.status === "unknown"))
    return "unknown";
  if (rows.every((row) => row.status === "unlimited")) return "unlimited";
  return "available";
}

function summarizeBuckets(
  rows: BudgetBucket[],
  state: QuotaEvidenceState | ReturnType<typeof bucketState>,
) {
  const remaining: Partial<Record<(typeof units)[number], number>> = {};
  const measuredBuckets: typeof remaining = {};
  if (state === "available" || state === "exhausted") {
    const finite = rows.filter((row) => row.status !== "unlimited");
    const ratioUnits = new Set(
      finite
        .filter(
          (row) => row.unit === "percent" || row.remaining_percent !== null,
        )
        .map((row) => row.unit),
    );
    for (const unit of units) {
      // An absent measurement on any applicable window makes this floor unknown.
      const measurements =
        unit === "percent"
          ? finite
              .filter((row) => ratioUnits.has(row.unit))
              .map(
                (row) =>
                  row.remaining_percent ??
                  (row.unit === "percent" ? row.remaining : null),
              )
          : finite
              .filter((row) => row.unit === unit)
              .map((row) => row.remaining);
      if (
        measurements.length &&
        measurements.every((value) => value !== null) &&
        (unit !== "percent" || measurements.every((value) => value <= 100))
      ) {
        remaining[unit] = Math.min(...measurements);
        measuredBuckets[unit] = measurements.length;
      }
    }
  }
  return { state, remaining, measured_buckets: measuredBuckets };
}

function bucketRetryTime(rows: BudgetBucket[], now: number) {
  if (rows.some(({ status }) => status === "disabled" || status === "unknown"))
    return undefined;
  const resets = rows
    .filter(({ status }) => status === "exhausted")
    .map(({ resets_at }) => resets_at);
  if (
    resets.length &&
    resets.every((reset): reset is number => reset !== null && reset > now)
  )
    return Math.max(...resets);
}

export function isOpenRouterFreeModel(selected: string) {
  const model = selected.slice(selected.indexOf("/") + 1).split("#", 1)[0];
  return model?.endsWith(":free") || model === "openrouter/free";
}

function observationFacts(
  data: z.infer<typeof observation> & { provider_retry_at_ms?: number },
  target: QuotaTarget,
  model: string | undefined,
  maxAge: number,
  evidence: "bound" | "cached",
): QuotaFacts {
  const nowMs = Date.now();
  const now = nowMs / 1000;
  if (new Set(data.buckets.map(({ id }) => id)).size !== data.buckets.length)
    return { quota_state: "unavailable", quota_error: "invalid-response" };
  const connectionUnverified =
    data.scope === "provider-connection" &&
    (data.cwd !== target.cwd ||
      !data.selected_model ||
      !data.selected_route?.connection_id ||
      (model !== undefined && data.selected_model !== model));
  const rows = data.buckets.filter(
    (row) =>
      !row.scope.model_group &&
      (!row.scope.model || row.scope.model === (model ?? data.selected_model)),
  );
  const ageMs =
    data.observed_at === null
      ? null
      : nowMs - Math.floor(data.observed_at * 1000);
  const stale =
    data.status === "stale" ||
    (ageMs !== null && (ageMs < 0 || ageMs >= maxAge * 1000));
  let evidenceState: QuotaEvidenceState | undefined;
  if (stale) evidenceState = "stale";
  else if (data.status === "unsupported" || data.status === "unavailable")
    evidenceState = data.status;
  else if (
    connectionUnverified ||
    data.observed_at === null ||
    data.status === "unknown"
  )
    evidenceState = "unknown";
  const ordinaryUsageBlocked = data.ordinary_usage_allowed === false;
  // A qualified Codex account reports paid credits alongside its included windows.
  const separateCredits =
    evidence === "bound" &&
    data.provider === "codex" &&
    data.scope === "provider-account" &&
    data.ordinary_usage_allowed !== undefined;
  // Free requests share the selected OpenRouter key. They say nothing about
  // the account's credit balance or the dollar cap on that key.
  const openRouter =
    evidence === "bound" &&
    data.provider === "opencode" &&
    data.scope === "provider-connection" &&
    data.selected_route?.service_id === "openrouter" &&
    data.spending_cap_source === "openrouter_current_key";
  const selected = data.selected_model ?? "";
  const freeModel =
    openRouter && !connectionUnverified && isOpenRouterFreeModel(selected);
  // The key's spending cap, purchased account funds and free requests are
  // independent. Only a bound, account-wide purchase observation proves funds.
  const purchasedRows = rows.filter(
    (row) =>
      row.id === "openrouter:account-balance" &&
      row.kind === "allowance" &&
      row.unit === "usd" &&
      row.scope.surface === "openrouter-purchased" &&
      Object.keys(row.scope).length === 1 &&
      row.window_seconds == null &&
      row.resets_at === null &&
      row.remaining_percent === null &&
      row.remaining !== null &&
      row.remaining < 2 ** 53 / 1_000_000 &&
      Math.round(row.remaining * 1_000_000) / 1_000_000 === row.remaining &&
      ((row.status === "available" && row.remaining > 0) ||
        (row.status === "exhausted" && row.remaining === 0)),
  );
  const freeRows = rows.filter(
    (row) =>
      row.id === "openrouter:free-daily" &&
      row.kind === "allowance" &&
      row.unit === "requests" &&
      row.scope.model === selected &&
      row.scope.surface === "openrouter-free" &&
      row.window_seconds === 86400 &&
      row.resets_at !== null &&
      data.observed_at !== null &&
      row.resets_at === (Math.floor(data.observed_at / 86400) + 1) * 86400 &&
      Number.isSafeInteger(row.remaining) &&
      ((row.status === "available" && (row.remaining ?? 0) > 0) ||
        ((row.status === "exhausted" || row.status === "disabled") &&
          row.remaining === 0)),
  );
  const freeRequests = summarizeBuckets(
    freeRows,
    evidenceState ?? bucketState(freeRows, now),
  );
  const allowanceRows = rows.filter(
    ({ id, kind, unit }) =>
      kind === "allowance" &&
      !(separateCredits && unit === "credits") &&
      !(
        data.provider === "opencode" &&
        (id === "openrouter:free-daily" || id === "openrouter:account-balance")
      ),
  );
  const creditRows = separateCredits
    ? rows.filter(
        ({ kind, unit }) => kind === "allowance" && unit === "credits",
      )
    : [];
  const capRows = rows.filter(({ kind }) => kind === "spending-cap");
  // A blocked account has no usable headroom. Its measured windows can
  // still establish a reset, but a block alone cannot predict one.
  const measured = bucketState(allowanceRows, now);
  const allowance = summarizeBuckets(
    ordinaryUsageBlocked ? [] : allowanceRows,
    evidenceState ??
      (ordinaryUsageBlocked && measured !== "stale" ? "exhausted" : measured),
  );
  const retryTime =
    evidence === "bound" &&
    allowance.state === "exhausted" &&
    measured === "exhausted"
      ? bucketRetryTime(allowanceRows, now)
      : undefined;
  const spendingCap = summarizeBuckets(
    capRows,
    evidenceState ?? bucketState(capRows, now),
  );
  const capRetryTime =
    openRouter && spendingCap.state === "exhausted"
      ? bucketRetryTime(capRows, now)
      : undefined;
  return {
    quota_state: allowance.state,
    quota_scope: data.scope,
    ...(data.ordinary_usage_allowed !== undefined
      ? { quota_ordinary_usage_allowed: data.ordinary_usage_allowed }
      : {}),
    quota_connection_id: connectionUnverified
      ? null
      : (data.selected_route?.connection_id ?? null),
    quota_service_id: connectionUnverified
      ? null
      : (data.selected_route?.service_id ?? null),
    quota_model: connectionUnverified
      ? null
      : (model ?? data.selected_model ?? null),
    ...(retryTime === undefined ? {} : { quota_retry_at: retryTime }),
    ...(capRetryTime === undefined
      ? {}
      : { quota_spending_cap_retry_at: capRetryTime }),
    ...(openRouter &&
      !evidenceState &&
      data.provider_retry_at_ms !== undefined &&
      (data.status === "ok" || data.status === "partial") && {
        quota_provider_retry_state:
          data.provider_retry_at_ms === 0 ? "ready" : "waiting",
        ...(data.provider_retry_at_ms > 0 && {
          quota_provider_retry_at: data.provider_retry_at_ms / 1000,
        }),
      }),
    quota_observed_at: data.observed_at,
    quota_error: data.error?.code ?? null,
    quota_buckets: connectionUnverified ? [] : rows,
    quota_allowance: allowance,
    ...(creditRows.length
      ? {
          quota_overflow_credits: summarizeBuckets(
            creditRows,
            evidenceState ?? bucketState(creditRows, now),
          ),
        }
      : {}),
    ...(openRouter &&
      !connectionUnverified &&
      purchasedRows.length === 1 && {
        quota_purchased_credits: summarizeBuckets(
          purchasedRows,
          evidenceState ?? bucketState(purchasedRows, now),
        ),
      }),
    ...(freeModel && {
      quota_free_model_requests: freeRequests,
      ...(freeRequests.state === "exhausted" &&
        freeRows[0]?.resets_at && {
          quota_free_model_retry_at: freeRows[0].resets_at,
        }),
    }),
    quota_spending_cap: spendingCap,
  };
}

export async function quotaContext(
  owner: Pick<ConversationOwner, "cachedBudgets">,
  target: QuotaTarget,
  model: string | undefined,
  maxAge: number,
): Promise<QuotaFacts> {
  if (!owner.cachedBudgets) return { quota_state: "unsupported" };
  try {
    const value = z.object({ budgets: z.array(z.json()) }).parse(
      await owner.cachedBudgets({
        provider: target.provider,
        cwd: target.cwd,
        model,
      }),
    );
    const selections = value.budgets.filter(
      (row) =>
        row !== null &&
        typeof row === "object" &&
        !Array.isArray(row) &&
        row.environment_id === target.environmentId &&
        row.provider === target.provider,
    );
    if (!selections.length) return { quota_state: "unknown" };
    if (selections.length !== 1) return { quota_state: "unavailable" };
    return observationFacts(
      observation.parse(selections[0]),
      target,
      model,
      maxAge,
      "cached",
    );
  } catch {
    return { quota_state: "unavailable" };
  }
}

export async function resumeQuotaContext(
  owner: ConversationOwner,
  conversationId: string,
  maxAge: number,
  includeProviderRoute = false,
): Promise<{
  context: QuotaFacts;
  providerRoute?: string;
  evidence?: QuotaEvidence;
  model?: string;
  target?: QuotaTarget;
}> {
  if (!owner.inspectConversationResumeQuota)
    return { context: { resume_mode: "unknown", quota_state: "unsupported" } };
  try {
    const {
      mode,
      observation: data,
      evidence,
      reason,
      provider_route: providerRoute,
    } = resumeObservation.parse(
      includeProviderRoute
        ? await owner.inspectConversationResumeQuota(
            conversationId,
            maxAge,
            true,
          )
        : await owner.inspectConversationResumeQuota(conversationId, maxAge),
    );
    if (evidence && evidence.max_age_seconds !== maxAge)
      return {
        context: {
          resume_mode: mode,
          quota_state: "unavailable",
          quota_error: "invalid-response",
        },
      };
    if (mode === "attach" && evidence && !data)
      return {
        evidence,
        context: {
          resume_mode: mode,
          quota_state: "not_required",
          resume_evidence_fingerprint: evidence.fingerprint,
        },
      };
    if (mode !== "replacement" || !data || !evidence)
      return {
        context: {
          resume_mode: mode,
          quota_state:
            data?.status === "stale"
              ? "stale"
              : reason === "unsupported"
                ? "unsupported"
                : "unknown",
          quota_error: reason ?? null,
        },
      };
    const model = data.selected_model;
    const target = {
      provider: data.provider,
      environmentId: data.environment_id,
      cwd: data.cwd,
    };
    return {
      evidence,
      model,
      target,
      ...(providerRoute && { providerRoute }),
      context: {
        ...observationFacts(data, target, model, maxAge, "bound"),
        resume_mode: mode,
        quota_evidence_source: "managed_conversation_resume",
        quota_evidence_fingerprint: evidence.fingerprint,
        ...(data.provider === "opencode"
          ? { quota_spending_cap_source: data.spending_cap_source }
          : {}),
        ...(data.provider === "codex" && data.codex_server_mode
          ? { codex_server_mode: data.codex_server_mode }
          : {}),
      },
    };
  } catch (error) {
    return {
      context: {
        resume_mode: "unknown",
        quota_state:
          error instanceof ManagerHostError && error.code === "unsupported"
            ? "unsupported"
            : "unavailable",
        ...(error instanceof z.ZodError
          ? { quota_error: "invalid-response" }
          : {}),
      },
    };
  }
}

export function terminalPayerVerified(provider: string, facts: QuotaFacts) {
  if (provider === "codex")
    return (
      facts.quota_scope === "provider-account" &&
      facts.quota_ordinary_usage_allowed === true
    );
  return (
    provider === "opencode" &&
    facts.quota_scope === "provider-connection" &&
    facts.quota_service_id === "openrouter" &&
    facts.quota_spending_cap_source === "openrouter_current_key" &&
    typeof facts.quota_model === "string" &&
    !!facts.quota_model.trim() &&
    typeof facts.quota_connection_id === "string" &&
    !!facts.quota_connection_id
  );
}

export async function nativeQuotaContext(
  owner: Pick<ConversationOwner, "inspectNativeLaunchQuota">,
  target: NativeLaunchTarget,
  maxAge: number,
): Promise<{ context: QuotaFacts; evidence?: NativeQuotaEvidence }> {
  if (!owner.inspectNativeLaunchQuota)
    return { context: { quota_state: "unsupported" } };
  try {
    const reading = boundObservation.parse(
      await owner.inspectNativeLaunchQuota({ ...target, maxAge }),
    );
    const data = reading.observation;
    if (
      data &&
      (data.provider !== target.provider ||
        data.environment_id !== target.environmentId)
    )
      return {
        context: {
          quota_state: "unavailable",
          quota_error: "invalid-response",
        },
      };
    const facts = data
      ? observationFacts(data, target, target.model, maxAge, "bound")
      : undefined;
    if (!reading.evidence || !facts) {
      const observed = facts?.quota_state;
      const state =
        observed === "stale" ||
        observed === "unsupported" ||
        observed === "unavailable"
          ? observed
          : "unknown";
      return {
        context: {
          quota_state: state,
          quota_error: facts?.quota_error ?? reading.reason ?? null,
        },
      };
    }
    if (reading.evidence.max_age_seconds !== maxAge)
      return {
        context: {
          quota_state: "unavailable",
          quota_error: "invalid-response",
        },
      };
    return {
      context: {
        ...facts,
        quota_evidence_fingerprint: reading.evidence.fingerprint,
        ...(target.provider === "opencode" &&
        facts.quota_service_id === "openrouter" &&
        typeof facts.quota_connection_id === "string" &&
        data?.spending_cap_source
          ? { quota_spending_cap_source: data.spending_cap_source }
          : {}),
      },
      evidence: reading.evidence,
    };
  } catch (error) {
    if (error instanceof ManagerHostError && error.code === "unsupported")
      return { context: { quota_state: "unsupported" } };
    return { context: { quota_state: "unavailable" } };
  }
}

function unverifiedLaunchQuota(
  data: z.infer<typeof observation> | null,
  reason: string | null | undefined,
): QuotaFacts {
  const error = data?.error?.code ?? reason ?? null;
  let state: QuotaEvidenceState = "unknown";
  if (data?.status === "stale") state = "stale";
  else if (data?.status === "unsupported" || error === "unsupported")
    state = "unsupported";
  else if (
    data?.status === "unavailable" ||
    (error !== null &&
      [
        "authentication",
        "environment-busy",
        "timeout",
        "unavailable",
        "invalid-response",
        "missing-cli",
      ].includes(error))
  )
    state = "unavailable";
  return { quota_state: state, quota_error: error };
}

export async function conversationLaunchQuotaContext(
  owner: Pick<
    ConversationOwner,
    "cachedBudgets" | "inspectConversationLaunchQuota"
  >,
  target: ConversationLaunchTarget,
  maxAge: number,
): Promise<{ context: QuotaFacts; evidence?: QuotaEvidence; model?: string }> {
  const cached = async () => ({
    context: {
      ...(await quotaContext(owner, target, target.model, maxAge)),
      quota_evidence_source: "cached_observation",
    },
  });
  if (!owner.inspectConversationLaunchQuota) return cached();
  try {
    const {
      observation: data,
      evidence,
      reason,
    } = (
      target.provider === "opencode"
        ? boundObservation.extend({
            observation: managedOpenCodeBudget.nullable(),
          })
        : managedCodexLaunchObservation
    ).parse(await owner.inspectConversationLaunchQuota({ ...target, maxAge }));
    if (
      target.provider === "opencode" &&
      !data &&
      !evidence &&
      reason === "unsupported"
    )
      return cached();
    if (!data || !evidence)
      return { context: unverifiedLaunchQuota(data, reason) };
    if (
      data.environment_id !== target.environmentId ||
      data.cwd !== target.cwd ||
      data.selected_model === null ||
      (data.provider === "opencode" && !target.model) ||
      (target.model !== undefined && data.selected_model !== target.model) ||
      (target.codexServerMode !== undefined &&
        (data.provider === "codex"
          ? (data.codex_server_mode ?? "separate")
          : "separate") !== target.codexServerMode) ||
      evidence.max_age_seconds !== maxAge
    )
      return {
        context: {
          quota_state: "unavailable",
          quota_error: "invalid-response",
        },
      };
    return {
      context: {
        ...observationFacts(data, target, data.selected_model, maxAge, "bound"),
        quota_evidence_source: "managed_conversation_launch",
        quota_evidence_fingerprint: evidence.fingerprint,
        ...(data.provider === "opencode"
          ? { quota_spending_cap_source: data.spending_cap_source }
          : {
              ...(data.model_source
                ? { quota_model_source: data.model_source }
                : {}),
              ...(data.codex_server_mode
                ? { codex_server_mode: data.codex_server_mode }
                : {}),
            }),
      },
      evidence,
      model: data.selected_model,
    };
  } catch (error) {
    if (error instanceof ManagerHostError && error.code === "unsupported")
      return cached();
    return { context: { quota_state: "unavailable" } };
  }
}

// The key-only reader includes a placeholder without a measured balance.
// Any other account balance must qualify before switching to a paid route.
function reportsAccountBalance(row: BudgetBucket) {
  if (row.scope.surface === "openrouter-purchased") return true;
  if (row.id !== "openrouter:account-balance") return false;
  return !(
    row.kind === "allowance" &&
    row.unit === "usd" &&
    row.status === "unknown" &&
    row.remaining === null &&
    row.remaining_percent === null &&
    row.resets_at === null &&
    row.window_seconds == null &&
    Object.keys(row.scope).length === 0
  );
}

async function liveQuotaContext(
  read: (() => Promise<JsonValue>) | undefined,
  maxAge: number,
  mode: "turn" | "fork",
): Promise<{
  context: QuotaFacts;
  providerRoute?: string;
  evidence?: QuotaEvidence;
  target?: QuotaTarget;
  model?: string;
}> {
  if (!read) return { context: { quota_state: "unsupported" } };
  try {
    const raw = await read();
    const wait =
      mode === "turn" ? fundedOpenRouterWait.safeParse(raw) : undefined;
    if (wait?.success && wait.data.max_age_seconds === maxAge)
      throw new FundedProviderWait(wait.data.retry_after_seconds);
    const capture =
      mode === "turn" ? fundedOpenRouterQuota.safeParse(raw) : undefined;
    if (capture?.success && capture.data.evidence.max_age_seconds === maxAge) {
      const { evidence, quota, model, environment_id, cwd } = capture.data;
      return {
        model,
        evidence,
        target: { provider: "opencode", environmentId: environment_id, cwd },
        context: {
          delegation_capture_quota: quota,
          quota_evidence_fingerprint: evidence.fingerprint,
          quota_spending_cap_source: "openrouter_current_key",
        },
      };
    }
    const fork = mode === "fork" ? forkObservation.parse(raw) : undefined;
    const reading = fork ?? managedTurnObservation.parse(raw);
    const data = reading.observation;
    if (!data) {
      const reason = reading.reason;
      const state =
        reason === "unsupported"
          ? reason
          : reason === "unavailable" ||
              reason === "authentication" ||
              reason === "timeout" ||
              reason === "invalid-response"
            ? "unavailable"
            : "unknown";
      return { context: { quota_state: state, quota_error: reason ?? null } };
    }
    const lastTurn = fork?.last_turn_id;
    if (
      reading.evidence &&
      (reading.evidence.max_age_seconds !== maxAge ||
        (mode === "fork" && !lastTurn))
    )
      return {
        context: {
          quota_state: "unavailable",
          quota_error: "invalid-response",
        },
      };

    const target = {
      provider: data.provider,
      environmentId: data.environment_id,
      cwd: data.cwd,
    };
    const model = data.selected_model;
    const facts = observationFacts(data, target, model, maxAge, "bound");
    if (
      data.provider === "opencode" &&
      data.payer_state === "changed" &&
      !isOpenRouterFreeModel(model) &&
      !facts.quota_purchased_credits &&
      data.buckets.some(reportsAccountBalance)
    ) {
      facts.quota_purchased_credits = { state: "unknown" };
    }
    if (!reading.evidence)
      return {
        model,
        target,
        context: {
          quota_state: facts.quota_state === "stale" ? "stale" : "unknown",
          quota_error: facts.quota_error ?? reading.reason ?? null,
        },
      };
    return {
      model,
      target,
      evidence: reading.evidence,
      ...(fork?.provider_route && { providerRoute: fork.provider_route }),
      context: {
        ...facts,
        quota_evidence_fingerprint: reading.evidence.fingerprint,
        ...(data.provider === "opencode"
          ? { quota_spending_cap_source: data.spending_cap_source }
          : {}),
        ...(data.payer_state ? { quota_payer_state: data.payer_state } : {}),
        ...(typeof lastTurn === "string"
          ? {
              quota_evidence_source: "managed_conversation_fork",
              fork_through_turn_id: lastTurn,
              fork_resource_snapshot_ref: fork?.resource_snapshot_ref ?? null,
              fork_access: fork?.access ?? null,
            }
          : {}),
        ...(data.provider === "codex" && data.codex_server_mode
          ? { codex_server_mode: data.codex_server_mode }
          : {}),
      },
    };
  } catch (error) {
    if (error instanceof FundedProviderWait) throw error;
    return {
      context: {
        quota_state:
          error instanceof ManagerHostError && error.code === "unsupported"
            ? "unsupported"
            : "unavailable",
        ...(error instanceof z.ZodError
          ? { quota_error: "invalid-response" }
          : {}),
      },
    };
  }
}

export function turnQuotaContext(
  owner: ConversationOwner,
  conversationId: string,
  maxAge: number,
) {
  return liveQuotaContext(
    owner.inspectConversationTurnQuota?.bind(owner, conversationId, maxAge),
    maxAge,
    "turn",
  );
}

export function exactTurnModel(value: string | null | undefined) {
  if (!value || value.length > 256 || /[\s\p{C}]/u.test(value))
    return undefined;
  const name = value.split("#", 1)[0]?.toLowerCase();
  if (
    !name ||
    name === "openrouter/free" ||
    name === "openrouter/openrouter/free" ||
    name
      .split(/[:/]/)
      .some((part) =>
        ["", "auto", "automatic", "default", "latest"].includes(part),
      )
  )
    return undefined;
  return value;
}

export async function observeTurnAdmission(
  owner: ConversationOwner,
  conversationId: string,
  maxAge: number | undefined,
) {
  const quota =
    maxAge === undefined
      ? undefined
      : await turnQuotaContext(owner, conversationId, maxAge);
  // A balance without a dispatch guard is not a live model observation.
  if (quota?.evidence || !owner.inspectConversationTurnModel)
    return {
      quota,
      model: quota?.evidence ? exactTurnModel(quota.model) : undefined,
    };
  try {
    const reading = z
      .object({ model: z.string().min(1).max(256).nullable() })
      .parse(await owner.inspectConversationTurnModel(conversationId));
    return { quota, model: exactTurnModel(reading.model) };
  } catch {
    return { quota, model: undefined };
  }
}

export function forkQuotaContext(
  owner: ConversationOwner,
  conversationId: string,
  maxAge: number,
) {
  return liveQuotaContext(
    owner.inspectConversationForkQuota?.bind(owner, conversationId, maxAge),
    maxAge,
    "fork",
  );
}
