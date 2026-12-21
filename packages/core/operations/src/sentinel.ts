import { createHash, randomUUID } from "node:crypto";
import { z } from "zod";
import { canonicalDigest } from "./views.js";

const identifier = z.string().regex(/^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$/);
const conversationTurnReservation = z.strictObject({
  decision_id: identifier,
  conversation_id: identifier,
  owner_operation_id: identifier,
  native_thread_id: identifier,
  state: z.enum(["reserved", "settled", "unsubmitted"]),
  queue_id: identifier.optional(),
  queue_revision: z.int().positive().optional(),
  command_name: identifier.optional(),
});

type ManagedTurnPayerTarget = {
  payer_owner_id: string;
  scope: string;
  conversation_id: string;
  native_thread_id: string;
};

const managedTurnPayerRevision = z.strictObject({
  payer_revision: z.int().positive(),
});
const managedTurnPayerTransfer = managedTurnPayerRevision.extend({
  transfer_id: identifier,
  approval_id: identifier,
  proposal_digest: z.string().min(1),
  state: z.enum(["pending", "accepted", "applied"]),
});

const budgetMetric = z.enum(["runtime", "tokens", "cost"]);
const budgetLimitAmount = z.string().regex(/^[0-9]{1,19}(\.[0-9]{1,6})?$/u);
const budgetLimitMode = z.enum(["advisory", "enforce", "require_estimate"]);
const budgetCurrency = z.string().regex(/^[A-Z]{3}$/u);
export const budgetChangeTarget = z.discriminatedUnion("kind", [
  z.strictObject({ kind: z.literal("concurrency") }),
  z.strictObject({ kind: z.literal("automation_capacity") }),
  z.strictObject({ kind: z.literal("job_queue") }),
  z.strictObject({ kind: z.literal("conversation_queue") }),
  z.strictObject({ kind: z.literal("delegation_capacity") }),
  z.strictObject({
    kind: z.literal("start_rate"),
    scope: z.enum([
      "project",
      "actor",
      "principal",
      "route",
      "workload",
      "provider",
      "provider_actor",
      "provider_principal",
      "provider_pool",
      "delegation_group",
    ]),
    target: z.string().min(1).max(268).nullable(),
    window_seconds: z.string().regex(/^[1-9][0-9]{0,18}$/u),
  }),
  z.strictObject({
    kind: z.literal("scoped_concurrency"),
    scope: z.enum(["actor", "principal", "route", "workload"]),
    target: z.string().min(1).max(268).nullable(),
  }),
  z.strictObject({ kind: z.literal("pool"), pool_id: identifier }),
  z.strictObject({
    kind: z.literal("delegation_group"),
    group_decision_id: identifier,
    metric: z.enum(["tokens", "cost"]),
  }),
  z.strictObject({ kind: z.literal("daily"), metric: budgetMetric }),
  z.strictObject({
    kind: z.literal("period"),
    metric: budgetMetric,
    period: z.enum(["week", "month", "billing"]),
  }),
]);
export const budgetChangeProposal = z.strictObject({
  change_key: identifier,
  target: budgetChangeTarget,
  expected_revision: z.int().nonnegative(),
  replacement: z.union([
    z.strictObject({ limit: budgetLimitAmount }),
    z.strictObject({
      limit: z.string().regex(/^[0-9]{1,19}$/u),
      routes: z
        .array(
          z
            .string()
            .regex(
              /^(?:native-codex|native-openrouter|capture-openrouter):[a-f0-9]{64}$/u,
            ),
        )
        .min(1)
        .max(64),
      capture: z
        .strictObject({
          share_retries: z.boolean(),
          minimum_account_microusd: z.int().positive().nullable(),
        })
        .optional(),
    }),
    z.strictObject({
      limit: z.string().regex(/^[0-9]{1,19}$/u),
      timeout_seconds: z.int().min(1).max(604800),
    }),
    z.strictObject({
      limit: z.string().regex(/^[0-9]{1,19}$/u),
      timeout_seconds: z.int().min(1).max(604800),
      priority: z.int().min(0).max(3),
      aging_seconds: z.int().min(1).max(604800),
    }),
    z.strictObject({
      limit: z.string().regex(/^[0-9]{1,19}$/u),
      group_active: z.int().min(0).max(10000),
      members: z.int().min(1).max(32),
      attempts: z.int().min(1).max(10000),
    }),
    z.strictObject({
      limit: budgetLimitAmount,
      members: z.record(identifier, budgetLimitAmount),
    }),
    z.strictObject({ limit: budgetLimitAmount, currency: budgetCurrency }),
    z.strictObject({
      limit: budgetLimitAmount,
      mode: budgetLimitMode,
      currency: budgetCurrency.optional(),
    }),
    z.null(),
  ]),
  effective_at: z.iso.datetime({ offset: true }),
  reason: z.string().trim().min(1).max(512),
});
export const budgetChangeCurrentInput = z.strictObject({
  target: budgetChangeTarget,
});
export const budgetChangeSelection = z.strictObject({ id: identifier });
export const budgetChangeScheduleInput = budgetChangeSelection.extend({
  approval_id: identifier,
});
const budgetChangeSnapshot = z.object({
  default_limit: z.string().nullable().optional(),
  revision: z.int().nonnegative(),
  settings: z.json(),
  currency: z.string().nullable(),
});
const budgetAdjustment = z.looseObject({
  id: identifier,
  project_id: identifier,
  actor_id: identifier,
  target: budgetChangeTarget,
  state: z.enum([
    "pending",
    "denied",
    "scheduled",
    "applied",
    "stale",
    "blocked",
  ]),
  prior: budgetChangeSnapshot,
  replacement: z.json(),
  effective_at: z.iso.datetime({ offset: true }),
  approval_id: identifier.optional(),
  approval_status: z.string().optional(),
  applied_at: z.iso.datetime({ offset: true }).nullable(),
  failure: z.string().nullable(),
});
const approvalEscalationNotice = z.strictObject({
  approval_id: identifier,
  recipient: z.string().min(1).max(200),
  content: z.string().min(1),
  expires_at: z.iso.datetime({ offset: true }),
  dispatch_at: z.iso.datetime({ offset: true }).nullable(),
  owner_approval_id: identifier.nullable(),
  receipt_id: z.int().positive().nullable(),
});
const projectNotice = z.object({
  sequence: z.int().positive(),
  id: identifier,
  content: z.string().min(1),
  policy_approval_id: identifier.nullable(),
  owner_approval_id: identifier.nullable(),
  decision_id: identifier.nullable(),
  receipt_id: z.int().positive().nullable(),
});
const conversationQueueGrant = z.strictObject({
  decision_id: identifier,
  max_pending: z.int().min(0).max(100),
  expires_at: z.iso.datetime({ offset: true }),
});
export type ConversationQueueGrant = z.infer<typeof conversationQueueGrant>;
export const emergencyCapacityMetadata = "sentinel.emergency_capacity";
export const emergencyCapacitySchema = z.strictObject({
  pool_id: identifier,
  reason: z
    .string()
    .refine(
      (reason) => reason.trim().length > 0 && [...reason].length <= 512,
      "Use a reason of 1 to 512 characters.",
    ),
});
function resourceId(value: string) {
  return identifier.safeParse(value).success
    ? value
    : `target-${createHash("sha256").update(value).digest("hex")}`;
}

const calendarBudgetThresholdFields = {
  metric: z.enum(["runtime", "tokens", "cost"]),
  period: z.enum(["day", "week", "month", "billing"]),
  percent: z.int().min(1).max(100),
} as const;

const rollingBudgetThresholdFields = {
  metric: z.literal("cost"),
  period: z.literal("rolling"),
  percent: calendarBudgetThresholdFields.percent,
  window_seconds: z.int().min(60).max(86_400),
} as const;

export const automationBudgetThreshold = z.union([
  z
    .strictObject(calendarBudgetThresholdFields)
    .refine(({ metric, period }) => period !== "billing" || metric === "cost"),
  z.strictObject(rollingBudgetThresholdFields),
]);

const budgetObservationFields = {
  project_id: identifier,
  state: z.enum(["clear", "reached"]),
  used: z.string().regex(/^\d+$/u),
  limit: z.string().regex(/^\d+$/u),
} as const;

export const automationBudgetObservation = z.union([
  z.object({
    ...budgetObservationFields,
    ...calendarBudgetThresholdFields,
    window: z.object({
      kind: calendarBudgetThresholdFields.period,
      starts_on: z.iso.date(),
      ends_before: z.iso.date(),
      billing_period_id: identifier.optional(),
    }),
    unit: z.enum(["microseconds", "tokens", "currency_millionths"]),
    currency: z.string().optional(),
  }),
  z.object({
    ...budgetObservationFields,
    ...rollingBudgetThresholdFields,
    window: z.object({
      kind: z.literal("rolling"),
      starts_at: z.iso.datetime({ offset: true }),
      ends_at: z.iso.datetime({ offset: true }),
    }),
    unit: z.literal("currency_millionths"),
    currency: z.string(),
  }),
]);

const result = z.object({
  schema_version: z.literal(1),
  effect: z.enum(["ALLOW", "DENY", "REQUIRE_APPROVAL"]),
  reason: identifier,
  decision_id: identifier.optional(),
  approval_id: identifier.optional(),
  startup_transition_reviewed: z.literal(true).optional(),
  provider_handover_reviewed: z.literal(true).optional(),
  automation_budget_threshold: automationBudgetObservation.optional(),
  automation_capacity: z.literal(true).optional(),
  automation_schedule_id: z.uuid().optional(),
  supervision_monitor_id: z.uuid().optional(),
  mandate_decision_id: identifier.optional(),
  start_authority_id: identifier.optional(),
  authorized_projects: z.array(identifier).min(2).max(1024).optional(),
  turn_launch_decision_id: identifier.optional(),
  fork_decision_id: identifier.optional(),
  fork_launch_decision_id: identifier.optional(),
  codex_worker_restriction: z.literal("read-only").optional(),
  disable_goals: z.literal(true).optional(),
  opencode_worker_tools: z.literal("report-only").optional(),
  suite_task_tool_review: z.literal(true).optional(),
  suite_task_inventory_digest: z
    .string()
    .regex(/^sha256:[0-9a-f]{64}$/u)
    .optional(),
  suite_worker_mcp_digest: z
    .string()
    .regex(/^sha256:[0-9a-f]{64}$/u)
    .optional(),
  suite_worker_mode: z
    .enum(["read-only", "workspace-write", "workspace-auto", "full-access"])
    .optional(),
  codex_permission_mode: z
    .enum(["read-only", "workspace-write", "workspace-auto", "full-access"])
    .optional(),
  delegation_tree_depth: z.int().positive().optional(),
  delegation_capacity_required: z.literal(true).optional(),
  delegation_spending_limit: z
    .strictObject({
      tokens: z.int().positive().optional(),
      cost: z
        .strictObject({ currency: z.string(), amount: z.string() })
        .optional(),
    })
    .optional(),
  estimate_subject: z
    .object({
      source: identifier,
      scope: identifier,
      owner_route: identifier,
      consumer_actor_id: identifier,
      operation: z.enum([
        "job.run",
        "runner.child.run",
        "conversation.send",
        "conversation.steer",
        "conversation.queue_dispatch",
        "delegation.assign",
        "delegation.reassign",
      ]),
      intent_digest: z
        .string()
        .regex(/^(?:sha256:)?[a-f0-9]{64}$/u)
        .optional(),
      estimate: z.lazy(() => usageEstimateAmounts).optional(),
    })
    .optional(),
  estimate_evidence: z
    .object({
      source: identifier,
      source_ref: identifier,
      reporter_id: identifier,
      attestation_id: identifier,
      observed_at: z.iso.datetime({ offset: true }),
      expires_at: z.iso.datetime({ offset: true }),
    })
    .optional(),
  job_queue: z
    .object({
      id: identifier,
      enqueued_at: z.iso.datetime({ offset: true }),
      expires_at: z.iso.datetime({ offset: true }),
      blocked_by: identifier.optional(),
    })
    .optional(),
  emergency_capacity: emergencyCapacitySchema
    .extend({ revision: z.int().positive() })
    .optional(),
  target_intervention_number: z.int().positive().optional(),
  concurrency_pool_budgets: z
    .array(
      z.object({ pool_id: identifier, available: z.number().nonnegative() }),
    )
    .optional(),
  scoped_concurrency_budgets: z
    .array(
      z.object({
        scope: z.enum(["actor", "principal", "route", "workload"]),
        max_concurrent: z.number().nonnegative(),
        running: z.int().nonnegative(),
        reserved: z.int().nonnegative(),
        available: z.number().nonnegative(),
      }),
    )
    .optional(),
  start_rate_budgets: z
    .array(
      z.object({
        scope: z.enum(["project", "actor", "principal", "route", "workload"]),
        window_seconds: z.number(),
        max_starts: z.number(),
        started: z.int().nonnegative(),
        reserved: z.int().nonnegative(),
      }),
    )
    .optional(),
  usage_budgets: z
    .array(
      z.object({
        metric: z.enum(["runtime", "tokens", "cost"]),
        day: z.iso.date(),
        unit: z.enum(["microseconds", "tokens", "currency_millionths"]),
        used: z
          .string()
          .regex(/^[0-9]+$/)
          .nullable(),
        period: z
          .object({
            kind: z.enum(["week", "month", "billing"]),
            starts_on: z.iso.date().optional(),
            ends_before: z.iso.date().optional(),
            billing_period_id: z.string().optional(),
          })
          .optional(),
        limit: z
          .string()
          .regex(/^[0-9]+$/)
          .nullable(),
        reserved: z
          .string()
          .regex(/^[0-9]+$/)
          .optional(),
        estimated: z
          .string()
          .regex(/^[0-9]+$/)
          .optional(),
        currency: z
          .string()
          .regex(/^[A-Z]{3}$/)
          .optional(),
        incomplete_sources: z.int().positive().optional(),
      }),
    )
    .max(12)
    .optional(),
});
const runStatus = z.object({
  heartbeat_time_required: z.literal(true).optional(),
  decision_id: identifier,
  status: z.enum(["running", "succeeded", "failed", "reconciled"]),
  token_meter_required: z.literal(true).optional(),
  budget_recovery_required: z.literal(true).optional(),
  dispatch_budget_grant_supported: z.literal(true).optional(),
  usage_incident_grant_supported: z.literal(true).optional(),
  run_incident_grant_supported: z.literal(true).optional(),
  delegated_recovery_grant_supported: z.literal(true).optional(),
  deadline_at: z.string(),
  wall_deadline_at: z.iso.datetime({ offset: true }).optional(),
  wall_warning_at: z.iso.datetime({ offset: true }).optional(),
  wall_warned_at: z.iso.datetime({ offset: true }).optional(),
  last_sequence: z.int().positive(),
});
const runUsageReservation = z.object({
  run_decision_id: identifier,
  revision: z.int().nonnegative(),
  reservations: z
    .array(
      z.object({
        metric: z.enum(["runtime", "tokens", "cost"]),
        unit: z.enum(["microseconds", "tokens", "currency_millionths"]),
        authorized: z.string().regex(/^[0-9]+$/u),
        remaining: z.string().regex(/^[0-9]+$/u),
        currency: z
          .string()
          .regex(/^[A-Z]{3}$/u)
          .optional(),
      }),
    )
    .max(3),
});
const extensionDecision = result.extend({
  usage_extension: runUsageReservation
    .extend({ extension_id: identifier })
    .optional(),
});
const approvalStatus = z.object({
  approval_id: identifier,
  status: z.enum([
    "pending",
    "approved",
    "rejected",
    "redeemed",
    "expired",
    "superseded",
    "closed",
  ]),
  reviewed_independently: z.boolean().optional(),
});
export const runIncidentKind = z.enum([
  "heartbeat_missing",
  "run_deadline_exceeded",
  "run_usage_exceeded",
]);
export type RunIncidentKind = z.infer<typeof runIncidentKind>;
export const usageOverrunEvidence = z
  .array(
    z.strictObject({
      metric: z.enum(["runtime", "tokens", "cost"]),
      authorized: z.string().regex(/^[0-9]+$/u),
      observed: z.string().regex(/^[0-9]+$/u),
      currency: z
        .string()
        .regex(/^[A-Z]{3}$/u)
        .optional(),
    }),
  )
  .min(1);
const incidentCheck = z.object({
  incident: z
    .object({
      id: identifier,
      decision_id: identifier,
      kind: runIncidentKind,
      deadline_at: z.iso.datetime({ offset: true }),
      review_requested_at: z.iso.datetime({ offset: true }).nullable(),
      acknowledged_at: z.iso.datetime({ offset: true }).nullable().optional(),
      resolved_at: z.iso.datetime({ offset: true }).nullable().optional(),
      last_sequence: z.int().positive(),
      usage: usageOverrunEvidence.optional(),
    })
    .nullable(),
});
type RunEvent = "started" | "heartbeat" | "succeeded" | "failed";

type Decision = z.infer<typeof result>;
export type EstimateSubject = NonNullable<Decision["estimate_subject"]>;
type Facts = Record<string, z.infer<ReturnType<typeof z.json>>>;

const usageEstimateAmounts = z.strictObject({
  runtime_seconds: z.int().positive().max(9_223_372_036_854).optional(),
  tokens: z.int().positive().optional(),
  cost: z
    .strictObject({
      currency: z
        .string()
        .length(3)
        .regex(/^[A-Z]{3}$/u),
      amount: z.string().refine((amount) => {
        if (
          amount.trim() !== amount ||
          !/^[0-9]{1,13}(\.[0-9]{1,6})?$/u.test(amount)
        )
          return false;
        const [whole = "0", fraction = ""] = amount.split(".");
        const micros =
          BigInt(whole) * 1_000_000n + BigInt(fraction.padEnd(6, "0"));
        return micros > 0n && micros <= 9_223_372_036_854_775_807n;
      }, "Use a positive decimal amount supported by Sentinel."),
    })
    .optional(),
});
const hasEstimate = ({
  runtime_seconds,
  tokens,
  cost,
}: z.infer<typeof usageEstimateAmounts>) =>
  Boolean(runtime_seconds || tokens || cost);
export const usageEstimateSchema = usageEstimateAmounts
  .extend({ source: identifier.optional() })
  .refine(hasEstimate, "Provide a usage estimate.");

export type UsageEstimate = z.infer<typeof usageEstimateSchema>;
export const usageExtensionSchema = z.strictObject({
  extensionId: identifier,
  expectedRevision: z.int().nonnegative(),
  increase: usageEstimateAmounts.refine(
    hasEstimate,
    "Provide a usage increase.",
  ),
  reason: z.string().trim().min(1).max(512),
  approvalId: identifier.optional(),
});
export type UsageExtension = z.infer<typeof usageExtensionSchema>;

const delegationId = z.string().min(1).max(256);
export const delegationInterventionLineageSchema = z.strictObject({
  assignmentId: delegationId,
  attemptId: delegationId,
  assignmentIds: z.tuple([delegationId], delegationId),
});
export type DelegationInterventionLineage = z.infer<
  typeof delegationInterventionLineageSchema
>;

export type GovernedOperation = {
  operation: string;
  operationKey: string;
  scope: string;
  route: string;
  target: string;
  intentDigest: string;
  context?: Facts;
  parameters?: Facts;
  usageEstimate?: UsageEstimate;
  emergencyCapacity?: z.infer<typeof emergencyCapacitySchema>;
  delegationLineage?: DelegationInterventionLineage;
};

export type SentinelApproval = { operationKey: string; approvalId: string };

function quotaResetNotice(context: Facts) {
  if (
    typeof context.quota_evidence_fingerprint !== "string" ||
    !/^[0-9a-f]{64}$/u.test(context.quota_evidence_fingerprint)
  )
    return "";
  const notices: string[] = [];
  const retry = context.quota_provider_retry_at;
  if (
    context.quota_provider_retry_state === "waiting" &&
    typeof retry === "number" &&
    retry > Date.now() / 1000 &&
    retry <= 253402300799
  ) {
    notices.push(
      `OpenRouter requested a wait until ${new Date(Math.ceil(retry * 1000)).toISOString()}.`,
    );
  }
  for (const [label, reset] of [
    ["Allowance", context.quota_retry_at],
    ["OpenRouter spending cap", context.quota_spending_cap_retry_at],
    ["OpenRouter free requests", context.quota_free_model_retry_at],
  ] as const) {
    if (
      typeof reset === "number" &&
      reset > Date.now() / 1000 &&
      reset <= 253402300799
    ) {
      notices.push(
        `${label} reset reported for ${new Date(Math.ceil(reset * 1000)).toISOString()}.`,
      );
    }
  }
  return notices.length
    ? ` ${notices.join(" ")} Refresh quota before retrying.`
    : "";
}

export class SentinelPolicyError extends Error {
  constructor(
    readonly code:
      | "policy_denied"
      | "policy_approval_required"
      | "budget_reservation_conflict"
      | "policy_unavailable",
    message: string,
    readonly decision?: Decision,
  ) {
    super(message);
    this.name = "SentinelPolicyError";
  }
}

type ApprovalRecovery = {
  approvalId?: string;
  revalidate?: boolean;
  workflowDisclosure?: boolean;
};
type AuthorizationOptions = {
  recoverApproval?: ApprovalRecovery;
  onApproved?: (approvalId: string) => void;
  onAutomationCapacity?: (decisionId: string) => void;
  onAutomationSchedule?: (scheduleId: string) => void;
  onSupervisionMandate?: (monitorId: string) => void;
};

export async function authorizeReviewedOperation(
  authorize: (
    options: AuthorizationOptions,
  ) => Promise<string | undefined> | undefined,
  approvalId: string | undefined,
  retain: (approvalId: string, approved: boolean) => void,
) {
  try {
    return await authorize({
      recoverApproval: { approvalId, revalidate: true },
      onApproved: (approvedId) => retain(approvedId, true),
    });
  } catch (error) {
    if (
      error instanceof SentinelPolicyError &&
      error.code === "policy_approval_required" &&
      error.decision?.decision_id &&
      error.decision.approval_id
    )
      retain(error.decision.approval_id, false);
    throw error;
  }
}
type ApprovalStatus = z.infer<typeof approvalStatus>["status"];

// The ledger accepts 64-bit estimates and sums them without rounding.
const tokenCount = z.string().regex(/^(?:0|[1-9][0-9]*)$/);
const costAmount = z.string().regex(/^(?:0|[1-9][0-9]*)\.[0-9]{2,6}$/);
const groupUsage = z.strictObject({
  schema_version: z.literal(1),
  project_id: identifier,
  actor_id: identifier,
  scope: identifier,
  route: identifier,
  operation_key: identifier,
  group_decision: identifier,
  observed_at: z.iso.datetime({ offset: true }),
  require_no_background_agents: z.literal(true).optional(),
  require_no_goals: z.literal(true).optional(),
  cost_review: z
    .strictObject({
      currency: z.string().regex(/^[A-Z]{3}$/),
      turn_estimate: costAmount,
      minimum_limit: costAmount,
    })
    .nullable()
    .optional(),
  token_review: z
    .strictObject({
      turn_estimate: tokenCount,
      minimum_limit: tokenCount,
    })
    .nullable()
    .optional(),
  tokens: z.strictObject({
    limit: tokenCount,
    reserved: tokenCount,
    charged: tokenCount,
    remaining: tokenCount,
    overage: tokenCount,
  }),
  cost: z
    .strictObject({
      currency: z.string().regex(/^[A-Z]{3}$/),
      limit: costAmount.nullable(),
      reserved: costAmount,
      charged: costAmount,
      remaining: costAmount.nullable(),
      overage: costAmount.nullable(),
    })
    .nullable(),
});
type GroupUsageInput = {
  scope: string;
  route: string;
  group_decision: string;
  operation_key: string;
};

const providerStartBudgets = z
  .array(
    z.object({
      scope: z
        .enum(["provider_actor", "provider_principal", "provider_pool"])
        .optional(),
      window_seconds: z.number().positive(),
      max_starts: z.number().nonnegative(),
      started: z.int().nonnegative(),
      reserved: z.int().nonnegative(),
    }),
  )
  .optional();
const delegationCapacityStatus = z.object({
  state: z.enum([
    "unconfigured",
    "reserved",
    "waiting",
    "start_waiting",
    "provider_waiting",
    "provider_route_required",
    "closed",
    "spend_waiting",
    "spend_closed",
    "settled",
    "unsubmitted",
    "missing",
  ]),
  group_id: identifier.optional(),
  spend_reservation_id: identifier.optional(),
  reason: identifier.optional(),
  start_rate_required: z.literal(true).optional(),
  start_rate_budgets: providerStartBudgets,
});
const delegationStartStatus = z.discriminatedUnion("state", [
  z.object({ state: z.literal("unconfigured") }),
  z.object({ state: z.literal("missing") }),
  z.object({
    state: z.literal("started"),
    group_id: identifier,
    started_at: z.iso.datetime({ offset: true }),
  }),
]);
type DelegationCapacityInput = {
  scope: string;
  route: string;
  group_decision: string | null;
  key: string;
};

type DelegationStartInput = Omit<DelegationCapacityInput, "group_decision"> & {
  group_decision: string;
  assignment: string;
  attempt: string;
  execution: string;
};
const delegationProviderStart = z.strictObject({
  route_key: z.string().regex(/^native-(?:codex|openrouter):[a-f0-9]{64}$/u),
  proof_digest: z.string().regex(/^[a-f0-9]{64}$/u),
});
export type DelegationProviderStart = z.infer<typeof delegationProviderStart>;
export type ConversationSteering = {
  parent_owner_operation_id: string;
  turn_id: string;
  owner_attempt_id: string;
  tools_digest?: string;
};
export type DelegatedTurnSpend = {
  reservation_id: string;
  assignment_id: string;
  assignment_attempt_id: string;
};
const delegationProviderRequirement = z.discriminatedUnion("state", [
  z.object({
    state: z.literal("unconfigured"),
    funded: z.literal(true).optional(),
  }),
  z.object({
    state: z.literal("required"),
    funded: z.literal(true).optional(),
    retained: delegationProviderStart
      .extend({
        route_key: z
          .string()
          .regex(
            /^(?:native-codex|native-openrouter|capture-openrouter):[a-f0-9]{64}$/u,
          ),
      })
      .optional(),
  }),
]);
const conversationProviderRequirement = z.discriminatedUnion("state", [
  z.object({ state: z.literal("unconfigured") }),
  z.object({
    state: z.literal("required"),
    retained: delegationProviderStart.optional(),
    reservation_state: z
      .enum(["reserved", "started", "unsubmitted"])
      .optional(),
    denial_id: identifier.optional(),
  }),
]);
type ConversationProviderStartAddress = {
  scope: string;
  route: string;
  key: string;
};
const conversationProviderStartStatus = z
  .object({
    state: z.enum([
      "reserved",
      "waiting",
      "unconfigured",
      "started",
      "unsubmitted",
    ]),
    reason: z.literal("startup_budget_changed").optional(),
    start_rate_budgets: providerStartBudgets,
  })
  .refine((result) => !result.reason || result.state === "waiting");

export type AdmissionReviewTarget = Pick<
  GovernedOperation,
  "scope" | "route" | "target"
> &
  (
    | {
        operation: "automation.dispatch" | "workflow.submit";
        operationKey: string;
      }
    | ({ operation: "automation.suspend"; intentDigest: string } & (
        | { operationKey: string }
        | { approvalId: string; occurrenceId: string }
      ))
  );

export type ConversationStartOrigin = "direct" | "scheduled" | "supervision";
type DecisionOwner = Pick<
  GovernedOperation,
  "scope" | "route" | "operation"
> & {
  startOrigin?:
    | ConversationStartOrigin
    | "suite_chat"
    | "suite_chat_tool"
    | "suite_chat_paired";
};

export interface OperationPolicy {
  checkConversationFallback?(
    decisionId: string,
    owner: Pick<DecisionOwner, "scope" | "route">,
  ): Promise<"ready" | "inactive" | "budget_changed">;
  verifyDecisionPrincipal?(
    decisionId: string,
    owner: DecisionOwner,
  ): Promise<void>;
  readonly enforcementIdentity?: string;
  readonly enforcementProject?: string;
  readonly sharedInterventions?: boolean;
  readonly automationAuthority?: string;
  readonly supervisionAuthority?: string;
  recheckAutomationBudgetDispatch?(
    decisionId: string,
    schedule?: { id: string; budget: boolean },
  ): Promise<string>;
  reserveAutomationCapacity?(
    decisionId: string,
  ): Promise<"reserved" | "waiting" | "settled" | "closed">;
  settleAutomationCapacity?(decisionId: string): Promise<void>;
  closeAdmissionReviews?(target: AdmissionReviewTarget): Promise<void>;
  inspectConversationQueueGrant?(
    decisionId: string,
  ): Promise<ConversationQueueGrant | undefined>;
  inspectApprovalStatus?(
    approvalId: string,
  ): Promise<ApprovalStatus | undefined>;
  hasIndependentApproval?(approvalId: string): Promise<boolean>;
  delegationGroupUsage?(
    input: GroupUsageInput,
  ): Promise<z.infer<typeof groupUsage> | undefined>;
  reserveDelegationCapacity?(
    input: DelegationCapacityInput & {
      member_decision: string;
      previous?: string;
      spend_meter_actor?: string;
      provider_start?: DelegationProviderStart;
    },
  ): Promise<z.infer<typeof delegationCapacityStatus> | undefined>;
  delegationProviderRequirement?(
    input: DelegationCapacityInput,
  ): Promise<z.infer<typeof delegationProviderRequirement> | undefined>;
  conversationProviderRequirement?(
    input: ConversationProviderStartAddress,
  ): Promise<z.infer<typeof conversationProviderRequirement> | undefined>;
  reserveConversationProviderStart?(
    input: ConversationProviderStartAddress & {
      decision_id: string;
      provider_start: DelegationProviderStart;
    },
  ): Promise<z.infer<typeof conversationProviderStartStatus> | undefined>;
  withdrawConversationProviderStart?(
    input: ConversationProviderStartAddress & {
      decision_id: string;
      denial_id: string;
    },
  ): Promise<{ state: "unsubmitted"; denial_id: string } | undefined>;
  recordConversationProviderStart?(
    input: ConversationProviderStartAddress,
    execution?: string,
  ): Promise<z.infer<typeof conversationProviderStartStatus> | undefined>;
  confirmDelegationStart?(
    input: DelegationStartInput,
  ): Promise<z.infer<typeof delegationStartStatus> | undefined>;
  settleDelegationCapacity?(
    input: DelegationCapacityInput & {
      assignment?: string;
      attempt?: string;
      unsubmitted?: boolean;
      before_dispatch?: boolean;
      member_decision?: string;
    },
  ): Promise<z.infer<typeof delegationCapacityStatus> | undefined>;
  readonly supportsDelegationTrees?: boolean;
  authorizeDelegationGroup?(operation: GovernedOperation): Promise<
    | {
        decisionId: string;
        capacityRequired: boolean;
        spendingLimitAccepted?: boolean;
      }
    | undefined
  >;
  authorize(
    operation: GovernedOperation,
    options?: AuthorizationOptions,
  ): Promise<string | undefined>;
}

export async function authorizeScopedRead(
  policy: OperationPolicy | undefined,
  address: Pick<GovernedOperation, "operation" | "scope" | "route" | "target">,
  query: Facts = {},
  parameters?: Facts,
) {
  if (!policy) return;
  const { operation, scope, route, target } = address;
  const action = operation.slice(operation.lastIndexOf(".") + 1);
  await policy.authorize({
    ...address,
    operationKey: `${action}:${target}`,
    intentDigest: canonicalDigest([operation, scope, route, target, query]),
    context: query,
    parameters: { ...parameters, query },
  });
}

export class SentinelPolicy implements OperationPolicy {
  private readonly origin: string;
  private readonly rotations = new Map<
    string,
    { proof: string; switched: boolean }
  >();

  get supportsDelegationTrees() {
    return this.options.mode !== "observe";
  }

  get enforcementProject() {
    return this.options.mode === "observe" ? undefined : this.options.project;
  }

  // The service performing a handoff can differ from its administrator.
  get supervisionAuthority() {
    if (this.options.mode === "observe") return undefined;
    return canonicalDigest([this.origin, this.options.project]);
  }

  get automationAuthority() {
    return this.supervisionAuthority;
  }

  get enforcementIdentity() {
    if (this.options.mode === "observe") return undefined;
    return createHash("sha256")
      .update(
        JSON.stringify([this.origin, this.options.project, this.options.actor]),
      )
      .digest("hex");
  }

  constructor(
    private readonly options: {
      url: string;
      token: string;
      gatewayToken?: string;
      payerGateway?: { operator: string; token: string };
      nextToken?: string;
      additionalRotations?: readonly { current: string; next: string }[];
      project: string;
      actor: string;
      mode?: "enforce" | "observe";
      observeChange?: { id: string; operation: string };
      sharedInterventions?: boolean;
      approval?: SentinelApproval;
      onPreview?: (operation: GovernedOperation, decision: Decision) => void;
      onPreviewUnavailable?: (operation: GovernedOperation) => void;
    },
  ) {
    const url = URL.parse(options.url);
    const loopback = ["127.0.0.1", "[::1]", "localhost"];
    if (
      !url ||
      url.username ||
      url.password ||
      url.search ||
      url.hash ||
      url.pathname !== "/" ||
      (url.protocol !== "https:" &&
        !(url.protocol === "http:" && loopback.includes(url.hostname)))
    ) {
      throw new Error(
        "Configure Sentinel with an HTTPS origin or a loopback HTTP origin.",
      );
    }
    if (
      !identifier.safeParse(options.project).success ||
      !identifier.safeParse(options.actor).success
    ) {
      throw new Error(
        "Configure valid Sentinel project and actor identifiers.",
      );
    }
    if (!options.token || !/^[!-~]+$/.test(options.token)) {
      throw new Error("Configure a valid Sentinel client credential.");
    }
    const gateways = [options.gatewayToken, options.payerGateway?.token].filter(
      (value): value is string => value !== undefined,
    );
    const credentials = [
      options.token,
      options.nextToken,
      options.payerGateway?.operator,
      ...(options.additionalRotations ?? []).flatMap(({ current, next }) => [
        current,
        next,
      ]),
    ];
    if (
      new Set(gateways).size !== gateways.length ||
      gateways.some(
        (value) =>
          !/^[A-Za-z0-9_-]{43}$/u.test(value) || credentials.includes(value),
      ) ||
      (options.payerGateway &&
        (!options.payerGateway.operator ||
          [options.token, options.nextToken].includes(
            options.payerGateway.operator,
          )))
    )
      throw new Error(
        "Configure distinct Sentinel gateway and caller credentials.",
      );
    const scheduled = new Map<string, string>();
    if (options.nextToken !== undefined)
      scheduled.set(options.token, options.nextToken);
    for (const { current, next } of options.additionalRotations ?? []) {
      if (
        current === options.token ||
        next === options.token ||
        (scheduled.has(current) && scheduled.get(current) !== next)
      )
        throw new Error(
          "Keep Sentinel client and reporting credentials separate.",
        );
      scheduled.set(current, next);
    }
    const successors = new Set<string>();
    for (const [current, next] of scheduled) {
      if (
        !/^[!-~]+$/u.test(current) ||
        !/^[A-Za-z0-9_-]{43}$/u.test(next) ||
        scheduled.has(next) ||
        successors.has(next)
      )
        throw new Error("Configure a distinct scheduled Sentinel credential.");
      successors.add(next);
      const previous = createHash("sha256").update(current).digest("hex");
      this.rotations.set(current, {
        proof: `scr1.${previous}.${next}`,
        switched: false,
      });
    }
    if (
      options.approval &&
      !identifier.safeParse(options.approval.approvalId).success
    ) {
      throw new Error("Configure a valid Sentinel approval identifier.");
    }
    if (
      options.observeChange &&
      (options.mode !== "observe" ||
        !identifier.safeParse(options.observeChange.id).success ||
        !identifier.safeParse(options.observeChange.operation).success)
    ) {
      throw new Error(
        "Configure a valid Sentinel policy change and operation in observe mode.",
      );
    }
    this.origin = url.origin;
  }

  get sharedInterventions() {
    return this.options.sharedInterventions === true;
  }

  async checkConversationFallback(
    decisionId: string,
    owner: Pick<DecisionOwner, "scope" | "route">,
  ) {
    if (!this.enforcementIdentity)
      throw new SentinelPolicyError(
        "policy_unavailable",
        "A backup launch requires an enforcing client.",
      );
    const result = await this.request(
      "conversation-fallback/check",
      z.strictObject({
        decision_id: z.literal(decisionId),
        project_id: z.literal(this.options.project),
        actor_id: z.literal(this.options.actor),
        state: z.enum(["ready", "inactive", "budget_changed"]),
      }),
      JSON.stringify({
        decision_id: decisionId,
        scope: owner.scope,
        route: owner.route,
      }),
    );
    if (!result)
      throw new SentinelPolicyError(
        "policy_unavailable",
        "The fallback budget check returned no result.",
      );
    return result.state;
  }

  async verifyDecisionPrincipal(decisionId: string, owner: DecisionOwner) {
    if (!this.enforcementIdentity)
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Replay requires the original enforcing Sentinel client.",
      );
    const principal = await this.request(
      "decision-principal",
      z
        .object({
          decision_id: z.literal(decisionId),
          project_id: z.literal(this.options.project),
          actor_id: z.literal(this.options.actor),
        })
        .strict(),
      JSON.stringify({
        decision_id: decisionId,
        operation: owner.operation,
        start_origin: owner.startOrigin,
        scope: owner.scope,
        route: owner.route,
      }),
      404,
    );
    if (!principal)
      throw new SentinelPolicyError(
        "policy_denied",
        "The original Sentinel decision could not be verified for this client.",
      );
  }

  async currentBudgetChange(input: z.infer<typeof budgetChangeCurrentInput>) {
    return this.request(
      "budget-changes/current",
      budgetChangeSnapshot.extend({
        project_id: identifier,
        target: budgetChangeTarget,
      }),
      JSON.stringify(input),
    );
  }

  async proposeBudgetChange(input: z.infer<typeof budgetChangeProposal>) {
    if (!this.enforcementIdentity)
      throw new Error("Budget adjustments require Sentinel enforcement.");
    return this.request(
      "budget-changes",
      budgetAdjustment,
      JSON.stringify(input),
    );
  }

  async getBudgetChange(id: string) {
    return this.request(
      `budget-changes/${identifier.parse(id)}`,
      budgetAdjustment.extend({ id: z.literal(id) }),
    );
  }

  async scheduleBudgetChange(id: string, approvalId: string) {
    if (!this.enforcementIdentity)
      throw new Error("Budget adjustments require Sentinel enforcement.");
    return this.request(
      `budget-changes/${identifier.parse(id)}/schedule`,
      budgetAdjustment.extend({ id: z.literal(id) }),
      JSON.stringify({ approval_id: approvalId }),
    );
  }

  async authorize(
    operation: GovernedOperation,
    options?: AuthorizationOptions,
  ) {
    const decision = await this.decide(
      operation,
      randomUUID(),
      options?.recoverApproval,
      undefined,
      Boolean(options?.onAutomationCapacity),
      Boolean(options?.onAutomationSchedule),
    );
    if (
      operation.context?.project_budget_threshold &&
      ["automation.dispatch", "automation.enable"].includes(
        operation.operation,
      ) &&
      (decision?.automation_budget_threshold?.state !== "clear" ||
        decision.automation_budget_threshold.project_id !==
          this.enforcementProject)
    )
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Sentinel did not verify the current automation budget threshold.",
      );
    if (
      operation.context?.suite_task_tools &&
      (operation.operation === "delegation.assign"
        ? decision?.suite_task_tool_review !== true
        : operation.operation !== "delegation.worker_tools" ||
          !decision?.suite_task_inventory_digest ||
          decision.suite_task_inventory_digest !==
            operation.context.mcp_inventory_digest)
    )
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Sentinel did not confirm the delegated worker tool review.",
      );
    if (operation.context?.suite_worker_mcp) {
      const evidence = z
        .object({ selection_digest: z.string() })
        .parse(operation.context.suite_worker_mcp);
      if (decision?.suite_worker_mcp_digest !== evidence.selection_digest)
        throw new SentinelPolicyError(
          "policy_unavailable",
          "Sentinel did not confirm the captured worker MCP selection.",
        );
    }
    if (
      operation.context?.suite_worker_mode &&
      decision?.suite_worker_mode !== operation.context.suite_worker_mode
    )
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Sentinel did not confirm the captured worker preset.",
      );
    if (
      operation.context?.opencode_worker_tools &&
      decision?.opencode_worker_tools !==
        operation.context.opencode_worker_tools
    )
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Sentinel did not confirm the OpenCode worker tools.",
      );
    if (
      operation.context?.fork_launch_decision_id &&
      decision?.fork_launch_decision_id !==
        operation.context.fork_launch_decision_id
    )
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Sentinel did not bind this fork to its original launch.",
      );
    if (
      operation.context?.fork_decision_id &&
      decision?.fork_decision_id !== operation.context.fork_decision_id
    )
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Sentinel did not confirm the retained fork decision.",
      );
    if (
      operation.context?.turn_launch_decision_id &&
      decision?.turn_launch_decision_id !==
        operation.context.turn_launch_decision_id
    )
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Sentinel did not confirm the original turn launch grant.",
      );
    if (
      operation.context?.disable_goals === true &&
      decision?.disable_goals !== true
    )
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Sentinel did not confirm disabled goals for this worker.",
      );
    if (
      operation.context?.codex_worker_restriction &&
      decision?.codex_worker_restriction !==
        operation.context.codex_worker_restriction
    )
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Sentinel did not confirm the read-only worker restriction.",
      );
    if (
      operation.context?.codex_access &&
      (!decision?.codex_permission_mode ||
        decision.codex_permission_mode !== operation.context.permission_mode)
    )
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Sentinel did not confirm the requested Codex permission mode.",
      );
    if (
      operation.context?.delegation_tree_parent &&
      (!decision?.delegation_tree_depth || decision.delegation_tree_depth < 2)
    )
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Sentinel did not confirm this nested delegation.",
      );
    if (
      operation.context?.startup_transition &&
      (!decision?.approval_id || !decision.startup_transition_reviewed)
    )
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Sentinel did not confirm approval of the change in startup cost basis.",
      );
    if (
      [
        "conversation.send",
        "conversation.steer",
        "conversation.queue_dispatch",
      ].includes(operation.operation) &&
      operation.context?.quota_payer_state === "changed" &&
      (!decision?.approval_id || !decision.provider_handover_reviewed)
    )
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Sentinel did not confirm independent review of the provider account change.",
      );
    if (
      operation.operation === "automation.dispatch" &&
      operation.context?.schedule_decision_id !== undefined &&
      (!decision?.automation_schedule_id ||
        decision.automation_schedule_id !== operation.context.schedule_id)
    )
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Sentinel did not verify the schedule authority.",
      );
    const mandate = operation.parameters?.mandate_grant;
    if (
      operation.operation.startsWith("supervision.") &&
      mandate !== undefined &&
      (!mandate ||
        typeof mandate !== "object" ||
        Array.isArray(mandate) ||
        !decision?.mandate_decision_id ||
        decision.mandate_decision_id !== mandate.decision_id)
    )
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Sentinel did not verify the retained supervision mandate.",
      );
    if (this.enforcementIdentity && operation.context) {
      const facts = operation.context;
      const roster = facts.impact_project_digests;
      if (
        roster !== undefined &&
        (!decision?.authorized_projects ||
          canonicalDigest(decision.authorized_projects) !==
            canonicalDigest(roster))
      )
        throw new SentinelPolicyError(
          "policy_unavailable",
          "Sentinel did not confirm every affected project.",
        );
      const pair =
        "reader_project_id" in facts && "target_project_id" in facts
          ? operation.operation === "conversation.background_stop"
            ? [facts.reader_project_id, facts.target_project_id]
            : [facts.target_project_id, facts.reader_project_id]
          : "source_project_id" in facts
            ? [facts.source_project_id, facts.project_id]
            : undefined;
      if (
        pair &&
        pair[0] !== pair[1] &&
        (decision?.authorized_projects?.length !== 2 ||
          decision.authorized_projects[0] !== pair[0] ||
          decision.authorized_projects[1] !== pair[1])
      )
        throw new SentinelPolicyError(
          "policy_unavailable",
          "Sentinel did not confirm both project grants.",
        );
    }
    if (operation.context?.conversation_handoff && this.enforcementIdentity) {
      const authority =
        operation.context.start_authority_id ??
        operation.context.schedule_decision_id ??
        (mandate && typeof mandate === "object" && !Array.isArray(mandate)
          ? mandate.decision_id
          : undefined);
      if (!authority || decision?.start_authority_id !== authority)
        throw new SentinelPolicyError(
          "policy_unavailable",
          "Sentinel did not verify the original launch authority.",
        );
    }
    if (decision?.supervision_monitor_id)
      options?.onSupervisionMandate?.(decision.supervision_monitor_id);
    if (decision?.automation_schedule_id)
      options?.onAutomationSchedule?.(decision.automation_schedule_id);
    if (decision?.approval_id) options?.onApproved?.(decision.approval_id);
    if (decision?.automation_capacity)
      options?.onAutomationCapacity?.(decision.decision_id);
    return decision?.decision_id;
  }

  async reserveAutomationCapacity(decisionId: string) {
    const result = await this.request(
      "automation-capacity/reserve",
      z.strictObject({
        state: z.enum(["reserved", "waiting", "settled", "closed"]),
      }),
      JSON.stringify({ decision_id: identifier.parse(decisionId) }),
    );
    if (!result)
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Sentinel did not confirm automation capacity.",
      );
    return result.state;
  }

  async settleAutomationCapacity(decisionId: string) {
    await this.request(
      "automation-capacity/settle",
      z.strictObject({ state: z.literal("settled") }),
      JSON.stringify({ decision_id: identifier.parse(decisionId) }),
    );
  }

  async authorizeDelegationGroup(operation: GovernedOperation) {
    const decision = await this.decide(operation, randomUUID());
    return (
      decision && {
        decisionId: decision.decision_id,
        capacityRequired: decision.delegation_capacity_required === true,
        spendingLimitAccepted: decision.delegation_spending_limit !== undefined,
      }
    );
  }

  async recheckAutomationBudgetDispatch(
    decisionId: string,
    schedule?: { id: string; budget: boolean },
  ) {
    const decision = await this.request(
      "automation-budget/dispatch-check",
      result,
      JSON.stringify({ decision_id: identifier.parse(decisionId) }),
    );
    if (decision?.effect === "DENY")
      throw new SentinelPolicyError(
        "policy_denied",
        "Sentinel denied the automation dispatch at handoff.",
        decision,
      );
    if (
      decision?.effect !== "ALLOW" ||
      !decision.decision_id ||
      (schedule && decision.automation_schedule_id !== schedule.id) ||
      ((!schedule || schedule.budget) &&
        (decision.automation_budget_threshold?.state !== "clear" ||
          decision.automation_budget_threshold.project_id !==
            this.enforcementProject))
    )
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Sentinel did not verify the automation dispatch at handoff.",
      );
    return decision.decision_id;
  }

  async inspectApprovalStatus(approvalId: string) {
    return (await this.readApprovalStatus(approvalId))?.status;
  }

  async hasIndependentApproval(approvalId: string) {
    const approval = await this.readApprovalStatus(approvalId);
    return (
      approval?.reviewed_independently === true &&
      (approval.status === "approved" || approval.status === "redeemed")
    );
  }

  private async readApprovalStatus(approvalId: string) {
    if (!identifier.safeParse(approvalId).success)
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Sentinel returned an invalid approval.",
      );
    const approval = await this.request(
      `approvals/${encodeURIComponent(approvalId)}/status`,
      approvalStatus,
      undefined,
      404,
    );
    if (approval && approval.approval_id !== approvalId)
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Sentinel returned a different approval.",
      );
    return approval;
  }

  async reserveDelegationCapacity(
    input: DelegationCapacityInput & {
      member_decision: string;
      previous?: string;
      spend_meter_actor?: string;
      provider_start?: DelegationProviderStart;
    },
  ) {
    return this.request(
      "delegation-capacity/reserve",
      delegationCapacityStatus,
      JSON.stringify(input),
    );
  }

  async delegationProviderRequirement(input: DelegationCapacityInput) {
    return this.request(
      "delegation-capacity/provider-route",
      delegationProviderRequirement,
      JSON.stringify(input),
      404,
    );
  }

  async conversationProviderRequirement(
    input: ConversationProviderStartAddress,
  ) {
    return this.request(
      "conversation-provider-starts/requirement",
      conversationProviderRequirement,
      JSON.stringify(input),
      404,
    );
  }

  async admitNativeCliStart(input: {
    scope: string;
    decision_id: string;
    execution: string;
    launch_digest: string;
    provider_start: DelegationProviderStart;
  }) {
    return this.request(
      "conversation-provider-starts/terminal",
      z.object({ state: z.enum(["waiting", "started", "unconfigured"]) }),
      JSON.stringify(input),
    );
  }

  async reserveConversationProviderStart(
    input: ConversationProviderStartAddress & {
      decision_id: string;
      provider_start: DelegationProviderStart;
    },
  ) {
    return this.request(
      "conversation-provider-starts/reserve",
      conversationProviderStartStatus,
      JSON.stringify(input),
    );
  }

  async withdrawConversationProviderStart(
    input: ConversationProviderStartAddress & {
      decision_id: string;
      denial_id: string;
    },
  ) {
    return this.request(
      "conversation-provider-starts/withdraw",
      z.object({ state: z.literal("unsubmitted"), denial_id: identifier }),
      JSON.stringify(input),
    );
  }

  async recordConversationProviderStart(
    input: ConversationProviderStartAddress,
    execution?: string,
  ) {
    return this.request(
      execution
        ? "conversation-provider-starts/start"
        : "conversation-provider-starts/unsubmitted",
      conversationProviderStartStatus,
      JSON.stringify({ ...input, execution }),
    );
  }

  async confirmDelegationStart(input: DelegationStartInput) {
    return this.request(
      "delegation-capacity/start",
      delegationStartStatus,
      JSON.stringify(input),
      404,
    );
  }

  async settleDelegationCapacity(
    input: DelegationCapacityInput & {
      assignment?: string;
      attempt?: string;
      unsubmitted?: boolean;
      before_dispatch?: boolean;
      member_decision?: string;
    },
  ) {
    return this.request(
      "delegation-capacity/settle",
      delegationCapacityStatus,
      JSON.stringify(input),
    );
  }

  async delegationGroupUsage(input: GroupUsageInput) {
    const { operation_key, ...address } = input;
    return this.request(
      "delegation-spend/usage",
      groupUsage.extend({
        project_id: z.literal(this.options.project),
        actor_id: z.literal(this.options.actor),
        scope: z.literal(input.scope),
        route: z.literal(input.route),
        group_decision: z.literal(input.group_decision),
        operation_key: z.literal(operation_key),
      }),
      JSON.stringify(address),
      404,
    );
  }

  async pendingDelegationSpend(scope: string, route: string, after: string) {
    return this.request(
      "delegation-spend/pending",
      z.strictObject({
        reservations: z.array(
          z.strictObject({
            id: identifier,
            attempt_key: identifier,
            meter_actor_id: identifier,
          }),
        ),
        next_after: z.string(),
      }),
      JSON.stringify({ scope, route, after, limit: 50 }),
    );
  }

  async delegationContinuations(scope: string, route: string, after: string) {
    return this.request(
      "delegation-spend/pending",
      z.strictObject({
        reservations: z.array(
          z.strictObject({
            id: identifier,
            attempt_key: identifier,
            meter_actor_id: identifier,
            external_index: z.int().positive(),
          }),
        ),
        next_after: z.string(),
      }),
      JSON.stringify({ scope, route, after, limit: 10, external: true }),
    );
  }

  async settleDelegationSpend(
    token: string,
    evidence: {
      reservation_id: string;
      attempt_key: string;
      status: "completed" | "failed" | "cancelled" | "unsubmitted";
    } & Record<string, string | number>,
  ) {
    return this.request(
      "delegation-spend/settle",
      z.strictObject({
        reservation_id: z.literal(evidence.reservation_id),
        ...(typeof evidence.external_index === "number" && {
          external_index: z.literal(evidence.external_index),
        }),
        state: z.literal(
          evidence.status === "unsubmitted" ? "unsubmitted" : "settled",
        ),
      }),
      JSON.stringify(evidence),
      undefined,
      token,
    );
  }

  async inspectConversationQueueGrant(decisionId: string) {
    const response = await this.request(
      `conversation-queue/${encodeURIComponent(identifier.parse(decisionId))}`,
      z.strictObject({
        decision_id: z.literal(decisionId),
        grant: conversationQueueGrant.nullable(),
      }),
    );
    // Only an authenticated response with an explicit null grant authorizes
    // the owner's defaults. A missing decision cannot establish those facts.
    if (
      !response ||
      (response.grant && response.grant.decision_id !== decisionId)
    )
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Sentinel returned a different queue grant.",
      );
    return response.grant ?? undefined;
  }

  async confirmWorkflowDisclosure(
    grantId: string,
    readerDecisionId: string,
    sourceDecisionId: string,
    snapshotDigest: string,
    runnerDecisionId?: string,
  ) {
    const receipt = await this.request(
      `workflow-disclosure-grants/${z.uuid().parse(grantId)}/release`,
      z.strictObject({
        grant_id: z.literal(grantId),
        reader_decision_id: z.literal(readerDecisionId),
        source_decision_id: z.literal(sourceDecisionId),
        source_snapshot_digest: z.literal(snapshotDigest),
        ...(runnerDecisionId && {
          runner_decision_id: z.literal(runnerDecisionId),
        }),
      }),
      JSON.stringify({
        reader_decision_id: identifier.parse(readerDecisionId),
        source_decision_id: identifier.parse(sourceDecisionId),
        source_snapshot_digest: z
          .string()
          .regex(/^[a-f0-9]{64}$/u)
          .parse(snapshotDigest),
        ...(runnerDecisionId && {
          runner_decision_id: identifier.parse(runnerDecisionId),
        }),
      }),
      403,
    );
    if (!receipt)
      throw new SentinelPolicyError(
        "policy_denied",
        "Sentinel withdrew authorization for this workflow disclosure.",
      );
  }

  async reserveJob(
    operation: Omit<GovernedOperation, "operation">,
    admissionKey: string,
    recoverApproval?: ApprovalRecovery,
  ) {
    if (this.options.mode === "observe")
      throw new Error("Job capacity requires Sentinel enforcement.");
    const decision = await this.decide(
      { ...operation, operation: "job.run" },
      admissionKey,
      recoverApproval,
      operation.context?.conductor_operation === "workflow.submit"
        ? admissionKey
        : undefined,
    );
    if (!decision) throw new Error("Sentinel returned no job decision.");
    return decision.decision_id;
  }

  async workReview(
    decisionId: string,
    command: Record<string, string | number>,
    reviewToken: string,
  ) {
    if (
      !this.enforcementIdentity ||
      !reviewToken ||
      reviewToken === this.options.token
    )
      throw new SentinelPolicyError(
        "policy_denied",
        "An enrolled Work operator is required.",
      );
    const reply = await this.request(
      "work/reviews",
      z.union([
        z.strictObject({
          schema_version: z.literal(1),
          items: z.array(z.record(z.string(), z.unknown())).max(100),
          more: z.boolean(),
        }),
        z.strictObject({
          schema_version: z.literal(1),
          id: identifier,
          state: z.enum(["approved", "rejected"]),
        }),
      ]),
      JSON.stringify({
        schema_version: 1,
        decision_id: identifier.parse(decisionId),
        command,
      }),
      409,
      reviewToken,
    );
    if (!reply)
      throw new SentinelPolicyError(
        "policy_denied",
        "Refresh the current approval.",
      );
    return reply;
  }

  async manageWorkBudget(
    decisionId: string,
    command: Record<string, string | number>,
  ) {
    if (!this.enforcementIdentity)
      throw new SentinelPolicyError(
        "policy_denied",
        "Work admission requires enforcement.",
      );
    const result = await this.request(
      "work/budget",
      z.strictObject({
        schema_version: z.literal(1),
        result: z.record(z.string(), z.unknown()),
      }),
      JSON.stringify({
        schema_version: 1,
        decision_id: identifier.parse(decisionId),
        command,
      }),
      409,
    );
    if (!result)
      throw new SentinelPolicyError(
        "budget_reservation_conflict",
        "Work admission is waiting for capacity, a current limit or a settled charge.",
      );
    return result.result;
  }

  async inspectWorkUsage(
    scope: string,
    route: string,
    source:
      | { kind: "workflow"; run_decision_id: string }
      | {
          kind: "agent";
          assignment_id: string;
          assignment_attempt_id: string;
          conversation_id: string;
          turn_id: string;
        }
      | {
          kind: "supervisor";
          turns: { conversation_id: string; turn_id: string }[];
        },
  ) {
    if (!this.enforcementIdentity)
      throw new SentinelPolicyError(
        "policy_denied",
        "Usage inspection requires enforcement.",
      );
    const digest = canonicalDigest(source);
    const decisionId = await this.authorize({
      operation: "work.plan.inspect",
      scope,
      route,
      target: digest,
      operationKey: `work-usage:${digest}`,
      intentDigest: digest,
      context: {
        surface: "usage",
        scope_digest: digest,
        target_kind: source.kind,
      },
    });
    if (!decisionId)
      throw new SentinelPolicyError(
        "policy_denied",
        "Usage inspection requires a current decision.",
      );
    const amount = z
      .string()
      .regex(/^(?:0|[1-9][0-9]*)$/u)
      .transform(Number)
      .pipe(z.int().nonnegative());
    return this.request(
      "work/usage",
      z.strictObject({
        schema_version: z.literal(1),
        source: z.literal(source.kind),
        source_id: z.literal(digest),
        settled: z.boolean(),
        cost_micros: amount.optional(),
        tokens: amount.optional(),
      }),
      JSON.stringify({ schema_version: 1, decision_id: decisionId, source }),
      404,
    );
  }

  async inspectRun(decisionId: string) {
    const run = await this.request(
      `runs/${encodeURIComponent(decisionId)}`,
      runStatus,
      undefined,
      404,
    );
    if (run && run.decision_id !== decisionId) {
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Sentinel returned a different run.",
      );
    }
    return run;
  }

  async inspectRunUsageReservation(decisionId: string) {
    const retained = await this.request(
      `runs/${encodeURIComponent(identifier.parse(decisionId))}/usage-reservation`,
      runUsageReservation,
      undefined,
      404,
    );
    if (!retained || retained.run_decision_id !== decisionId)
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Sentinel could not confirm this run's usage reservation.",
      );
    return retained;
  }

  async issueWorkflowDispatchGrant(
    decisionId: string,
    binding: {
      home: string;
      submission_key: string;
      submission_digest: string;
    },
    version: 1 | 2 | 3 | 4 = 1,
  ) {
    const grant = await this.request(
      `runs/${encodeURIComponent(identifier.parse(decisionId))}/dispatch-grant`,
      z.object({
        schema_version: z.literal(version),
        decision_id: z.literal(decisionId),
        home: z.literal(binding.home),
        submission_key: z.literal(binding.submission_key),
        submission_digest: z.literal(binding.submission_digest),
        token: z
          .string()
          .regex(/^sdg[1234]\.[a-f0-9]{64}$/u)
          .refine((token) => token.startsWith(`sdg${version}.`)),
      }),
      JSON.stringify({ schema_version: version, ...binding }),
    );
    if (!grant)
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Sentinel returned no scoped workflow dispatch grant.",
      );
    return { origin: this.origin, token: grant.token };
  }

  async extendRunUsage(decisionId: string, input: UsageExtension) {
    if (!this.enforcementIdentity)
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Usage extensions require Sentinel enforcement.",
      );
    const { extensionId, expectedRevision, increase, reason, approvalId } =
      usageExtensionSchema.parse(input);
    const decision = await this.request(
      `runs/${encodeURIComponent(identifier.parse(decisionId))}/usage-reservation`,
      extensionDecision,
      JSON.stringify({
        schema_version: 1,
        extension_id: extensionId,
        expected_revision: expectedRevision,
        increase,
        reason,
        approval_id: approvalId,
      }),
      409,
    );
    if (!decision)
      throw new SentinelPolicyError(
        "budget_reservation_conflict",
        "The run's usage reservation or extension intent changed.",
      );
    if (decision.effect === "DENY")
      throw new SentinelPolicyError(
        "policy_denied",
        `Sentinel denied the extension (${decision.reason}).`,
        decision,
      );
    if (decision.effect === "REQUIRE_APPROVAL" && decision.approval_id)
      throw new SentinelPolicyError(
        "policy_approval_required",
        "Sentinel requires approval for this usage extension.",
        decision,
      );
    const receipt = decision.usage_extension;
    if (
      decision.effect !== "ALLOW" ||
      !decision.decision_id ||
      receipt?.run_decision_id !== decisionId ||
      receipt.extension_id !== extensionId ||
      receipt.revision !== expectedRevision + 1
    )
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Sentinel did not confirm the exact usage extension.",
      );
    return { ...receipt, decision_id: decision.decision_id };
  }

  async checkRunIncident(
    decisionId: string,
    kind: RunIncidentKind = "heartbeat_missing",
  ) {
    if (this.options.mode === "observe")
      throw new Error("Incident intervention requires Sentinel enforcement.");
    const query = kind === "heartbeat_missing" ? "" : `?kind=${kind}`;
    const response = await this.request(
      `runs/${encodeURIComponent(decisionId)}/check-incident${query}`,
      incidentCheck,
      "{}",
    );
    if (
      !response ||
      (response.incident &&
        (response.incident.decision_id !== decisionId ||
          response.incident.kind !== kind ||
          (kind === "run_usage_exceeded" && !response.incident.usage)))
    )
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Sentinel returned a different workflow incident.",
      );
    return response.incident;
  }

  async checkBudgetRecovery(decisionId: string) {
    const response = await this.request(
      `runs/${encodeURIComponent(identifier.parse(decisionId))}/budget-recovery`,
      z.object({
        decision_id: identifier,
        required: z.boolean(),
        allowed: z.boolean(),
        reason: identifier,
      }),
    );
    if (
      !response ||
      response.decision_id !== decisionId ||
      !response.required ||
      response.allowed !== (response.reason === "budget_recovery_ready")
    )
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Sentinel could not confirm the protected workflow budget.",
      );
    return response;
  }

  async runnerIncidentRuns(
    home: string,
    scope: string,
    after?: string,
    limit = 50,
    includeChildren = false,
    includeDeadlines = false,
    includeUsage = false,
  ) {
    const query = new URLSearchParams({ home, scope, limit: String(limit) });
    if (after) query.set("after", after);
    if (includeChildren) query.set("include_children", "true");
    if (includeDeadlines) query.set("include_deadlines", "true");
    if (includeUsage) query.set("include_usage", "true");
    return this.request(
      `runs/runner-incidents?${query}`,
      z.strictObject({
        runs: z.array(
          z.strictObject({
            decision_id: z.string(),
            job_id: z.string(),
            budget_operation: z.literal("runner.child.run").optional(),
          }),
        ),
        next_after: z.string().nullable(),
      }),
      undefined,
      404,
    );
  }

  async checkConversationTurnMeter(actor: string, token: string) {
    return this.request(
      "conversation-turn-spend/meter",
      z.strictObject({
        project_id: z.literal(this.options.project),
        actor_id: z.literal(actor),
      }),
      undefined,
      undefined,
      token,
    );
  }

  async inspectConversationTurnPayer(target: ManagedTurnPayerTarget) {
    return this.request(
      "conversation-turn-spend/payer",
      managedTurnPayerRevision,
      JSON.stringify(target),
      404,
    );
  }

  async enrollConversationTurnPayer(
    target: ManagedTurnPayerTarget & {
      expected_project_id: string;
      turn_launch_decision_id?: string;
    },
    operatorToken: string,
  ) {
    if (target.expected_project_id !== this.options.project) {
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Payer enrollment requires enforcement and an operator for the configured project.",
      );
    }
    return this.request(
      "conversation-turn-spend/payer/enroll",
      managedTurnPayerRevision,
      JSON.stringify(target),
      undefined,
      this.managedTurnPayerOperator(operatorToken),
    );
  }

  async proposeManagedTurnPayerTransfer(
    intent: ManagedTurnPayerTarget & {
      payer_revision: number;
      destination_project_id: string;
      request_key: string;
      reason: string;
    },
  ) {
    if (!this.enforcementIdentity)
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Payer transfers require Sentinel enforcement.",
      );
    return this.request(
      "conversation-turn-spend/payer/transfer/propose",
      managedTurnPayerTransfer,
      JSON.stringify(intent),
    );
  }

  async acceptManagedTurnPayerTransfer(
    transfer: { transfer_id: string; proposal_digest: string },
    operatorToken: string,
  ) {
    return this.request(
      "conversation-turn-spend/payer/transfer/accept",
      z.union([
        z.strictObject({
          transfer_id: z.literal(transfer.transfer_id),
          state: z.enum(["accepted", "applied"]),
        }),
        z.strictObject({
          transfer_id: z.literal(transfer.transfer_id),
          state: z.literal("pending_review"),
          approval_id: identifier,
        }),
      ]),
      JSON.stringify(transfer),
      undefined,
      this.managedTurnPayerOperator(operatorToken),
    );
  }

  async applyManagedTurnPayerTransfer(
    intent: ManagedTurnPayerTarget & {
      transfer_id: string;
      proposal_digest: string;
      payer_revision: number;
      owner_idle: boolean;
    },
    operatorToken: string,
  ) {
    return this.request(
      "conversation-turn-spend/payer/transfer/apply",
      managedTurnPayerTransfer.extend({
        transfer_id: z.literal(intent.transfer_id),
        proposal_digest: z.literal(intent.proposal_digest),
        state: z.literal("applied"),
      }),
      JSON.stringify(intent),
      undefined,
      this.managedTurnPayerOperator(operatorToken),
    );
  }

  private managedTurnPayerOperator(token: string) {
    if (!this.enforcementIdentity || !/^[!-~]+$/u.test(token))
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Payer administration requires Sentinel enforcement and an operator credential.",
      );
    return token;
  }

  async reserveConversationTurn(intent: {
    decision_id: string;
    scope: string;
    route: string;
    conversation_id: string;
    owner_operation_id: string;
    native_thread_id: string;
    meter_actor_id: string;
    estimate_tokens: number;
    payer_owner_id?: string;
    payer_revision?: number;
    queue_id?: string;
    queue_revision?: number;
    steering?: ConversationSteering;
    delegation?: DelegatedTurnSpend;
    cost_estimate?: UsageEstimate["cost"];
    command_name?: string;
    estimate_source?: string;
    delivery_digest?: string;
  }) {
    return this.request(
      "conversation-turn-spend/reserve",
      z.union([
        conversationTurnReservation.extend({
          conversation_id: z.literal(intent.conversation_id),
          owner_operation_id: z.literal(intent.owner_operation_id),
          native_thread_id: z.literal(intent.native_thread_id),
          queue_id:
            intent.queue_id === undefined
              ? z.undefined().optional()
              : z.literal(intent.queue_id),
          queue_revision:
            intent.queue_revision === undefined
              ? z.undefined().optional()
              : z.literal(intent.queue_revision),
          command_name:
            intent.command_name === undefined
              ? z.undefined().optional()
              : z.literal(intent.command_name),
        }),
        z.strictObject({
          decision_id: z.literal(intent.decision_id),
          state: z.literal("blocked"),
          reason: identifier,
        }),
      ]),
      JSON.stringify(intent),
    );
  }

  async pendingConversationTurns(
    scope: string,
    route: string,
    after: string,
    includeSteering = false,
  ) {
    const shape = z.strictObject({
      reservations: z.array(
        conversationTurnReservation.extend({
          state: z.literal("reserved"),
          steering: z.literal(true).optional(),
        }),
      ),
      next_after: z.string(),
    });
    const query = { scope, route, after, limit: 50 };
    const current = await this.request(
      "conversation-turn-spend/pending",
      shape,
      JSON.stringify(
        includeSteering ? { ...query, include_steering: true } : query,
      ),
      includeSteering ? 400 : undefined,
    );
    // Older Sentinel instances reject the optional flag. Keep reconciling their root turns.
    return (
      current ??
      this.request(
        "conversation-turn-spend/pending",
        shape,
        JSON.stringify(query),
      )
    );
  }

  async conversationContinuations(
    scope: string,
    route: string,
    after: string,
    follow?: {
      conversation_id: string;
      native_thread_id: string;
      baseline_native_turn_id: string;
    },
  ) {
    return this.request(
      "conversation-turn-spend/pending",
      z.strictObject({
        reservations: z
          .array(
            conversationTurnReservation.extend({
              state: z.literal("settled"),
              meter_actor_id: identifier,
              owner_attempt_id: identifier,
              turn_id: identifier,
              root_native_turn_id: identifier,
              baseline_native_turn_id: identifier,
              external_index: z.int().positive(),
            }),
          )
          .max(16),
        next_after: z.string(),
      }),
      JSON.stringify({
        scope,
        route,
        after,
        limit: follow ? 1 : 16,
        external: true,
        follow,
      }),
      400,
    );
  }

  async settleConversationTurn(
    meterToken: string,
    evidence: {
      decision_id: string;
      owner_operation_id: string;
      queue_id?: string;
      queue_revision?: number;
    } & (
      | { status: "unsubmitted" }
      | {
          status: "completed" | "cancelled" | "failed";
          owner_attempt_id: string;
          external_index?: number;
          baseline_native_turn_id?: string;
          capture_retry_at_ms?: number;
          provider_rejection?:
            | "provider_rate_limited"
            | "provider_quota_exhausted";
          turn_id: string;
          native_thread_id: string;
          native_turn_id: string;
          input_tokens: number;
          output_tokens: number;
        }
    ),
  ) {
    const receipt = await this.request(
      "conversation-turn-spend/settle",
      conversationTurnReservation.extend({
        decision_id: z.literal(evidence.decision_id),
        owner_operation_id: z.literal(evidence.owner_operation_id),
        ...("external_index" in evidence &&
          evidence.external_index !== undefined && {
            external_index: z.literal(evidence.external_index),
            native_thread_id: z.literal(evidence.native_thread_id),
          }),
        state: z.literal(
          evidence.status === "unsubmitted" ? "unsubmitted" : "settled",
        ),
      }),
      JSON.stringify(evidence),
      undefined,
      meterToken,
    );
    if (!receipt)
      throw new Error("Sentinel did not retain the exact turn settlement.");
    return receipt;
  }

  async pendingApprovalEscalations(
    scope: string,
    route: string,
    after: number,
    limit: number,
  ) {
    return this.request(
      "approval-escalations",
      z.strictObject({
        notices: z.array(approvalEscalationNotice),
        next_after: z.int().nonnegative(),
      }),
      JSON.stringify({ scope, route, after, limit }),
    );
  }

  async checkApprovalEscalationDispatch(
    approvalId: string,
    scope: string,
    route: string,
    recipient: string,
    contentDigest: string,
  ) {
    return this.request(
      "approval-escalations/check",
      z.strictObject({
        approval_id: z.literal(approvalId),
        fresh_for_ms: z.int().min(0).max(5_000),
      }),
      JSON.stringify({
        approval_id: approvalId,
        scope,
        route,
        recipient,
        content_sha256: contentDigest,
      }),
    );
  }

  async reportApprovalEscalationDelivery(
    approvalId: string,
    scope: string,
    route: string,
    outcome: { receiptId: number } | { approvalId: string },
  ) {
    return this.request(
      "approval-escalations/delivery",
      approvalEscalationNotice.extend({ approval_id: z.literal(approvalId) }),
      JSON.stringify({
        approval_id: approvalId,
        scope,
        route,
        ...("receiptId" in outcome
          ? { receipt_id: outcome.receiptId }
          : { owner_approval_id: outcome.approvalId }),
      }),
    );
  }

  async pendingBudgetNotices(
    scope: string,
    route: string,
    after: number,
    limit: number,
  ) {
    return this.pendingProjectNotices(
      "budget-threshold-notices",
      scope,
      route,
      after,
      limit,
    );
  }

  async pendingProjectNotices(
    channel: "budget-threshold-notices" | "monitoring-alerts",
    scope: string,
    route: string,
    after: number,
    limit: number,
  ) {
    return this.request(
      channel,
      z.object({
        notices: z.array(
          projectNotice.extend({
            resolved_at: z.iso.datetime({ offset: true }).nullable().optional(),
          }),
        ),
        next_after: z.int().nonnegative(),
      }),
      JSON.stringify({ scope, route, after, limit }),
    );
  }

  async reportBudgetNoticeDelivery(
    noticeId: string,
    decisionId: string,
    outcome: { receiptId: number } | { approvalId: string },
  ) {
    return this.reportProjectNoticeDelivery(
      "budget-threshold-notices",
      noticeId,
      decisionId,
      outcome,
    );
  }

  async reportProjectNoticeDelivery(
    channel: "budget-threshold-notices" | "monitoring-alerts",
    noticeId: string,
    decisionId: string,
    outcome: { receiptId: number } | { approvalId: string },
  ) {
    return this.request(
      `${channel}/${identifier.parse(noticeId)}`,
      projectNotice.extend({ id: z.literal(noticeId) }),
      JSON.stringify({
        decision_id: decisionId,
        ...("receiptId" in outcome
          ? { receipt_id: outcome.receiptId }
          : { owner_approval_id: outcome.approvalId }),
      }),
    );
  }

  async abandonRunAdmission(decisionId: string) {
    const confirmation = await this.request(
      `runs/${encodeURIComponent(decisionId)}/abandon`,
      z.object({
        decision_id: z.literal(decisionId),
        status: z.literal("abandoned"),
      }),
      "{}",
      409,
    );
    return confirmation !== undefined;
  }

  async closeWorkflowAdmission(key: string) {
    return this.request(
      `workflow-admissions/${encodeURIComponent(identifier.parse(key))}/close`,
      z.strictObject({
        evaluation_key: z.literal(key),
        queue_ticket: identifier.nullable(),
        decision_id: identifier.nullable(),
      }),
      "{}",
    );
  }

  async closeAdmissionReviews(target: AdmissionReviewTarget) {
    const body = {
      operation: target.operation,
      resource_id: resourceId(target.target),
      conductor_scope: target.scope,
      owner_route: target.route,
      ...("operationKey" in target
        ? { operation_key: target.operationKey }
        : {
            approval_id: target.approvalId,
            occurrence_id: target.occurrenceId,
          }),
      ...(target.operation === "automation.suspend" && {
        intent_digest: target.intentDigest,
      }),
    };
    await this.request(
      "admission-reviews/close",
      z.strictObject({
        operation: z.literal(body.operation),
        resource_id: z.literal(body.resource_id),
        operation_key:
          "operationKey" in target
            ? z.literal(target.operationKey)
            : z.string().min(1).max(256),
        conductor_scope: z.literal(body.conductor_scope),
        owner_route: z.literal(body.owner_route),
        decision_id: identifier,
        ...(target.operation === "automation.suspend" && {
          intent_digest: z.literal(target.intentDigest),
        }),
      }),
      JSON.stringify(body),
    );
  }

  async withdrawJobQueue(ticket: string) {
    return this.jobQueueStatus(ticket, true);
  }

  async inspectJobQueue(ticket: string) {
    return this.jobQueueStatus(ticket, false);
  }

  private async jobQueueStatus(ticket: string, withdraw: boolean) {
    const path = `job-queue/${encodeURIComponent(identifier.parse(ticket))}`;
    return this.request(
      withdraw ? `${path}/withdraw` : path,
      z.discriminatedUnion("state", [
        z.object({
          id: z.literal(ticket),
          state: z.literal("admitted"),
          decision_id: identifier,
        }),
        z.object({
          id: z.literal(ticket),
          state: z.enum(["pending", "withdrawn", "expired"]),
          reason: z.enum(["approval_expired", "approval_rejected"]).optional(),
        }),
      ]),
      withdraw ? "{}" : undefined,
      404,
    );
  }

  async reportRun(
    decisionId: string,
    kind: RunEvent,
    sequence: number,
    timeout?: number,
    observedAtMs?: number,
  ) {
    const event = {
      ...(observedAtMs === undefined ? {} : { observed_at_ms: observedAtMs }),
      schema_version: 1,
      event_id: `${kind}:${decisionId}:${sequence}`,
      decision_id: decisionId,
      kind,
      sequence,
      ...(timeout === undefined ? {} : { heartbeat_timeout_seconds: timeout }),
    };
    return (
      (await this.request(
        "events",
        z.object({
          schema_version: z.literal(1),
          event_id: z.literal(event.event_id),
          decision_id: z.literal(decisionId),
          kind: z.literal(kind),
          sequence: z.literal(sequence),
          ...(observedAtMs === undefined
            ? {}
            : { observed_at_ms: z.literal(observedAtMs) }),
        }),
        JSON.stringify(event),
        409,
      )) !== undefined
    );
  }

  private async decide(
    operation: GovernedOperation,
    evaluationKey: string,
    recoverApproval?: ApprovalRecovery,
    workflowAdmissionKey?: string,
    automationCapacity = false,
    automationSchedule = false,
  ) {
    const observe = this.options.mode === "observe";
    const observation =
      observe && this.options.observeChange?.operation === operation.operation
        ? { changeId: this.options.observeChange.id, id: randomUUID() }
        : undefined;
    const sharedIntervention =
      this.sharedInterventions &&
      operation.operation.startsWith("supervision.") &&
      operation.context?.target_intervention_number !== undefined;
    const configured = this.options.approval;
    const approvalId =
      configured?.operationKey === operation.operationKey
        ? configured.approvalId
        : recoverApproval?.approvalId;
    const context: Facts = {
      ...operation.context,
      ...(automationSchedule && !observe && { schedule_authority_protocol: 1 }),
      conductor_scope: operation.scope,
      owner_route: operation.route,
    };
    if (sharedIntervention) delete context.target_intervention_number;
    const request = {
      schema_version: 1,
      operation: operation.operation,
      actor_id: this.options.actor,
      project_id: this.options.project,
      resource_id: resourceId(operation.target),
      context,
      parameters: {
        ...operation.parameters,
        operation_key: operation.operationKey,
        intent_digest: operation.intentDigest,
      },
      ...(operation.usageEstimate
        ? { usage_estimate: operation.usageEstimate }
        : {}),
      ...(operation.operation === "job.run" && operation.emergencyCapacity
        ? { emergency_capacity: operation.emergencyCapacity }
        : {}),
    };
    let revalidateApproval = false;
    if (recoverApproval && !observe && approvalId) {
      const status = await this.inspectApprovalStatus(approvalId);
      // Workflow admission rechecks current policy with its stable redemption key.
      if (status === "pending" && operation.operation !== "job.run")
        throw new SentinelPolicyError(
          "policy_approval_required",
          "Sentinel is waiting for approval for this operation.",
          {
            schema_version: 1,
            effect: "REQUIRE_APPROVAL",
            reason: "approval_pending",
            approval_id: approvalId,
          },
        );
      if (!status)
        throw new SentinelPolicyError(
          "policy_denied",
          "Sentinel could not find the retained approval.",
          {
            schema_version: 1,
            effect: "DENY",
            reason: "approval_not_found",
            approval_id: approvalId,
          },
        );
      revalidateApproval =
        recoverApproval.revalidate === true &&
        (status === "approved" || status === "redeemed");
      evaluationKey = createHash("sha256")
        .update(
          JSON.stringify([
            revalidateApproval
              ? "approval-revalidation"
              : "approval-redemption",
            approvalId,
            request,
            ...(operation.operation === "job.run" ? [evaluationKey] : []),
          ]),
        )
        .digest("hex");
    }
    const lineage = sharedIntervention
      ? operation.delegationLineage
      : undefined;
    const body = JSON.stringify({
      request:
        automationCapacity &&
        !observe &&
        operation.operation === "automation.dispatch"
          ? {
              ...request,
              context: { ...context, automation_capacity_protocol: 1 },
            }
          : request,
      ...(observation ? { observation_id: observation.id } : {}),
      ...(sharedIntervention ? { shared_intervention: true } : {}),
      ...(lineage
        ? {
            delegation_lineage: {
              root_assignment_id: resourceId(lineage.assignmentIds[0]),
              assignment_ids: lineage.assignmentIds.map(resourceId),
            },
          }
        : {}),
      ...(!observe
        ? {
            evaluation_key: evaluationKey,
            approval_id: approvalId,
            ...(revalidateApproval ? { revalidate_approval: true } : {}),
            ...(recoverApproval?.workflowDisclosure && !approvalId
              ? { recover_workflow_disclosure_review: true }
              : {}),
          }
        : {}),
    });
    const decision = await (observation
      ? this.request(
          `policy-changes/${encodeURIComponent(observation.changeId)}/observe`,
          z.object({
            observation_id: z.literal(observation.id),
            policy_change_id: z.literal(observation.changeId),
            candidate: result,
          }),
          body,
        ).then((receipt) => receipt?.candidate)
      : workflowAdmissionKey
        ? this.request(
            `workflow-admissions/${encodeURIComponent(workflowAdmissionKey)}/evaluate`,
            result,
            body,
            404,
          ).then(
            (decision) => decision ?? this.request("evaluate", result, body),
          )
        : this.request(observe ? "preview" : "evaluate", result, body)
    ).catch((error) => {
      if (!observe || !(error instanceof SentinelPolicyError)) throw error;
      this.options.onPreviewUnavailable?.(operation);
      return undefined;
    });
    if (!decision && observe) return undefined;
    if (!decision)
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Sentinel returned no decision.",
      );
    if (observe) {
      this.options.onPreview?.(operation, decision);
      return undefined;
    }
    if (!decision.decision_id) {
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Sentinel returned an invalid decision.",
      );
    }
    if (decision.effect === "DENY") {
      throw new SentinelPolicyError(
        "policy_denied",
        `Sentinel denied the operation (${decision.reason}).${quotaResetNotice(context)}`,
        decision,
      );
    }
    if (decision.effect === "REQUIRE_APPROVAL") {
      if (!decision.approval_id) {
        throw new SentinelPolicyError(
          "policy_unavailable",
          "Sentinel returned an invalid approval.",
        );
      }
      throw new SentinelPolicyError(
        "policy_approval_required",
        "Sentinel requires approval for this operation.",
        decision,
      );
    }
    return { ...decision, decision_id: decision.decision_id };
  }

  private async request<T>(
    endpoint: string,
    schema: z.ZodType<T>,
    body?: string,
    permittedStatus?: number,
    explicitToken?: string,
  ) {
    // Select the enrolled host before rotation. Never attach the client's
    // gateway key to an independent meter or operator request.
    const gateway =
      explicitToken === undefined || explicitToken === this.options.token
        ? this.options.gatewayToken
        : explicitToken === this.options.payerGateway?.operator
          ? this.options.payerGateway?.token
          : undefined;
    const send = (token: string) =>
      fetch(`${this.origin}/v1/${endpoint}`, {
        method: body === undefined ? "GET" : "POST",
        headers: {
          authorization: `Bearer ${token}`,
          ...(gateway && { "X-Sentinel-Gateway": `Bearer ${gateway}` }),
          "content-type": "application/json",
        },
        body,
        redirect: "error",
        signal: AbortSignal.timeout(3_000),
      });
    try {
      // Keep ambiguous transport retries on the same credential and body.
      const deliver = (token: string) => send(token).catch(() => send(token));
      const token = explicitToken ?? this.options.token;
      const rotation =
        explicitToken === this.options.token
          ? undefined
          : this.rotations.get(token);
      const active = rotation?.switched ? rotation.proof : token;
      let response = await deliver(active);
      if (response.status === 401 && rotation && active !== rotation.proof) {
        await response.body?.cancel();
        // Sentinel verifies the exact predecessor before handling the request.
        response = await deliver(rotation.proof);
        if (response.ok) rotation.switched = true;
      }
      if (response.ok) return schema.parse(await response.json());
      if (response.status === 403 && permittedStatus !== 403) {
        const denial = z
          .object({ code: z.literal("service_forbidden"), error: z.string() })
          .strict()
          .safeParse(await response.json());
        if (denial.success)
          throw new SentinelPolicyError(
            "policy_denied",
            "The Sentinel service grant does not permit this operation.",
          );
      } else {
        await response.body?.cancel();
        if (response.status === permittedStatus) return undefined;
      }
    } catch (error) {
      if (error instanceof SentinelPolicyError) throw error;
      // Keep credentials, request contents, and upstream errors out of caller output.
    }
    throw new SentinelPolicyError(
      "policy_unavailable",
      "Sentinel could not confirm a policy decision.",
    );
  }
}

export function openSentinelPolicy(
  env = process.env,
): SentinelPolicy | undefined {
  const url = env.CONDUCTOR_SENTINEL_URL;
  const token = env.CONDUCTOR_SENTINEL_TOKEN;
  const nextToken = env.CONDUCTOR_SENTINEL_NEXT_TOKEN;
  const gatewayToken = env.CONDUCTOR_SENTINEL_GATEWAY_TOKEN;
  const payerHost = env.CONDUCTOR_SENTINEL_TURN_PAYER_OPERATOR_GATEWAY_TOKEN;
  const operator = env.CONDUCTOR_SENTINEL_TURN_PAYER_OPERATOR_TOKEN;
  if (payerHost !== undefined && !operator)
    throw new Error(
      "Configure the Sentinel payer operator before its gateway.",
    );
  const additionalRotations = [];
  for (const role of [
    "TURN_METER",
    "DELEGATION_METER",
    "TURN_PAYER_OPERATOR",
  ]) {
    const next = env[`CONDUCTOR_SENTINEL_${role}_NEXT_TOKEN`];
    if (next === undefined) continue;
    const current = env[`CONDUCTOR_SENTINEL_${role}_TOKEN`];
    if (!current || !token)
      throw new Error(
        "Set the current Sentinel credentials before scheduling rotation.",
      );
    additionalRotations.push({ current, next });
  }
  const project = env.CONDUCTOR_SENTINEL_PROJECT;
  const actor = env.CONDUCTOR_SENTINEL_ACTOR;
  const mode = env.CONDUCTOR_SENTINEL_MODE;
  const change = env.CONDUCTOR_SENTINEL_OBSERVE_CHANGE;
  const operation = env.CONDUCTOR_SENTINEL_OBSERVE_OPERATION;
  const operationKey = env.CONDUCTOR_SENTINEL_APPROVAL_OPERATION;
  const approvalId = env.CONDUCTOR_SENTINEL_APPROVAL_ID;
  const sharedInterventions = env.CONDUCTOR_SENTINEL_SHARED_INTERVENTIONS;
  if (
    sharedInterventions !== undefined &&
    !["0", "1"].includes(sharedInterventions)
  )
    throw new Error("Set CONDUCTOR_SENTINEL_SHARED_INTERVENTIONS to 0 or 1.");
  if (
    sharedInterventions !== "1" &&
    ![
      url,
      token,
      nextToken,
      gatewayToken,
      payerHost,
      project,
      actor,
      mode,
      change,
      operation,
      operationKey,
      approvalId,
    ].some((value) => value !== undefined)
  )
    return;
  if (
    !url ||
    !token ||
    !project ||
    !actor ||
    (mode !== undefined && mode !== "enforce" && mode !== "observe")
  ) {
    throw new Error(
      "Configure the Sentinel URL, project, actor, credential, and a valid policy mode.",
    );
  }
  if (Boolean(operationKey) !== Boolean(approvalId)) {
    throw new Error(
      "Configure both a Sentinel approval ID and its operation key.",
    );
  }
  if (
    (change !== undefined || operation !== undefined) &&
    (!change || !operation || mode !== "observe")
  ) {
    throw new Error(
      "Configure both Sentinel observation settings in observe mode.",
    );
  }
  return new SentinelPolicy({
    url,
    token,
    nextToken,
    gatewayToken,
    payerGateway:
      payerHost !== undefined && operator
        ? { operator, token: payerHost }
        : undefined,
    additionalRotations,
    project,
    actor,
    mode,
    observeChange: change && operation ? { id: change, operation } : undefined,
    sharedInterventions: sharedInterventions === "1",
    approval:
      operationKey && approvalId ? { operationKey, approvalId } : undefined,
    onPreview: ({ operation: evaluated, operationKey }, decision) =>
      console.error(
        JSON.stringify({
          kind: "sentinel_preview",
          operation: evaluated,
          operationKey,
          ...(evaluated === operation ? { policyChangeId: change } : {}),
          effect: decision.effect,
          reason: decision.reason,
          targetInterventionNumber: decision.target_intervention_number,
        }),
      ),
    onPreviewUnavailable: ({ operation: evaluated, operationKey }) =>
      console.error(
        JSON.stringify({
          kind: "sentinel_preview_unavailable",
          operation: evaluated,
          operationKey,
          ...(evaluated === operation ? { policyChangeId: change } : {}),
        }),
      ),
  });
}
