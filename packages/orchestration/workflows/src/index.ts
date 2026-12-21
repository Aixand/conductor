import { createHash } from "node:crypto";
import {
  type AutomationOrigin,
  automationOriginMetadata,
  automationOriginSchema,
  combineAutomationOrigins,
  type OperationIdentity,
  type OperationJournal,
  type OperationRecord,
  operationKey,
  type operationPageSchema,
  operationScope,
  runnerIncidentWatchKind,
} from "@conductor/operations";
import {
  emergencyCapacityMetadata,
  emergencyCapacitySchema,
  type GovernedOperation,
  type OperationPolicy,
  type RunIncidentKind,
  type SentinelPolicy,
  SentinelPolicyError,
  type UsageEstimate,
  type UsageExtension,
  usageEstimateSchema,
} from "@conductor/operations/sentinel";
import {
  type JobControlAction,
  jobControl,
  jobControlReceipt,
  jobControlTarget,
  runnerJsonObject as jsonObject,
  RunnerError,
  type RunnerTransport,
  RunnerTransportError,
  runnerJson,
} from "@conductor/runner";
import { compositionBounds } from "@conductor/workflow-composition";
import {
  type DefinitionReference,
  definitionReferenceSchema,
  type LocalWorkflowLibrary,
  savedWorkflowReference,
  type WorkflowDefinitions,
  type WorkflowSubmissionFingerprint,
  workflowSubmissionFingerprint,
} from "@conductor/workflow-definitions";
import { z } from "zod";
import {
  type ApprovalEscalationOptions,
  reconcileApprovalEscalations,
} from "./approval-escalations.js";
import {
  type IncidentNoticeOwner,
  reconcileIncidentNotices,
} from "./incident-notices.js";
import {
  type ProjectNoticeOptions,
  reconcileProjectNotices,
} from "./project-notices.js";

export { RunnerError } from "@conductor/runner";

const fields = {
  key: operationKey,
  inputs: jsonObject.default({}),
  metadata: jsonObject.default({}),
};
export const workflowSubmissionSchema = z.union([
  z.strictObject({ ...fields, workflow: jsonObject }),
  z.strictObject({ ...fields, reference: definitionReferenceSchema }),
]);
export type WorkflowSubmission = z.input<typeof workflowSubmissionSchema>;
export const workflowSupervisionMetadata = "conductor.supervision";
export const savedWorkflowMetadata = "conductor.saved_workflow_ref";
const savedContinuationMetadata = "conductor.saved_workflow_continuation";
const compensationMetadata = "conductor.compensation";
const failedChatOperation = z.enum([
  "aixand.project.chat",
  "runner.chat.start",
]);
const failedEffectSelector = {
  key: operationKey,
  attemptId: operationKey,
  invocationId: operationKey,
};
export const failedWorkflowEffectSchema = z.strictObject({
  ...failedEffectSelector,
  operation: failedChatOperation.optional(),
});
export const refusedWorkflowPublicationSchema =
  z.strictObject(failedEffectSelector);
const effectReceipt = {
  job_id: operationKey,
  submission_key: operationKey,
  attempt_id: operationKey,
  invocation_id: operationKey,
};
const effectDigest = z.string().regex(/^sha256:[a-f0-9]{64}$/u);
const failedWorkflowEffect = z.strictObject({
  ...effectReceipt,
  owner_task_id: operationKey,
  operation: failedChatOperation,
  report_digest: effectDigest,
});
const failedDeliveryEffect = z.strictObject({
  ...effectReceipt,
  operation: z.literal("carrier.human.deliver"),
  publication_id: operationKey,
  publication_digest: effectDigest,
  decision_id: operationKey,
});
const compensationFields = {
  key: operationKey,
  reference: definitionReferenceSchema,
  inputs: jsonObject.default({}),
  reason: z.string().trim().min(1).max(1000),
};
export const workflowCompensationSchema = z.strictObject({
  ...compensationFields,
  source: failedWorkflowEffectSchema.extend({
    ownerTaskId: failedWorkflowEffect.shape.owner_task_id,
    reportDigest: failedWorkflowEffect.shape.report_digest,
  }),
});
export const publicationCompensationSchema = z.strictObject({
  ...compensationFields,
  source: refusedWorkflowPublicationSchema.extend({
    publicationId: operationKey,
    publicationDigest: effectDigest,
    decisionId: operationKey,
  }),
});
type SubmissionAuthority = {
  admit(): boolean;
  admissionDeadline?: number;
  checkBudgetBeforeHandoff?(): Promise<void>;
  checkBeforeHandoff?(): Promise<void>;
  automation?: AutomationOrigin;
  compensation?: {
    operationId: string;
    source:
      | Omit<z.output<typeof failedWorkflowEffect>, "submission_key">
      | Omit<z.output<typeof failedDeliveryEffect>, "submission_key">;
  };
  savedWorkflow?: {
    reference: z.output<typeof savedWorkflowReference>;
    registry: { identity: string; scope: string };
    assertActive(): void;
    retainExecutable(fingerprint: WorkflowSubmissionFingerprint): void;
  };
  supervision?: {
    monitorId: string;
    conversationId: string;
    projectId: string | null;
  };
};

const state = z.enum([
  "queued",
  "running",
  "completed",
  "failed",
  "cancelled",
  "blocked",
  "uncertain",
]);
const jobId = z.string().min(1);
const approver = z
  .string()
  .min(1)
  .max(128)
  .refine((name) => name === name.trim() && !/\p{Cc}/u.test(name));
const humanDecision = z.enum(["approve", "reject"]);
const waitId = z.string().regex(/^WAIT-[a-f0-9-]{36}$/u);
const answerFields = z.strictObject({
  key: approver,
  decision: humanDecision,
  comment: z.string().max(2000).optional(),
});
const waitStatus = z.looseObject({
  id: waitId,
  job_id: jobId,
  call_id: z.string(),
  opened_at: z.int().nonnegative(),
  expires_at: z.int().nonnegative(),
  resolved_at: z.int().nonnegative().nullable(),
  state: z.enum(["pending", "approved", "rejected", "expired", "cancelled"]),
});
const wait = waitStatus.extend({
  request: z.looseObject({ prompt: z.string(), responder: approver }),
  answer: answerFields
    .extend({ responder: approver, comment: z.string().nullable() })
    .nullable(),
});
const waitReceipt = z.union([
  waitStatus.extend({
    request: z.null(),
    answer: z.null(),
    wait_payload_withheld: z.literal(true),
  }),
  wait,
]);
const planControlStatus = z.object({
  id: jobId,
  revision: z.int().nonnegative(),
  phase: z.string(),
  held: z.boolean(),
  status_sequence: z.int().nonnegative(),
});
const amendmentReceipt = z.object({
  revision: z.int().positive(),
  replayed: z.boolean(),
  plan: planControlStatus,
});

function planControlView(id: string, request: OwnerRequest, reply: unknown) {
  const amended =
    request.op === "amend" ? unpack(amendmentReceipt, reply) : undefined;
  const plan = amended?.plan ?? unpack(planControlStatus, reply);
  if (
    plan.id !== id ||
    (request.op === "hold" && !plan.held) ||
    (request.op === "release" && plan.held) ||
    (request.op === "enable_edits" && plan.revision === 0) ||
    (amended &&
      (amended.revision - 1 !== request.expected_revision ||
        (amended.replayed
          ? plan.revision < amended.revision
          : plan.revision !== amended.revision)))
  )
    throw new RunnerError(
      "Runner returned a different workflow plan control receipt.",
      "owner_conflict",
    );
  const summary = { ...plan, plan_payload_withheld: true };
  return amended ? { ...amended, plan: summary } : summary;
}

const waits = z.looseObject({
  waits: z.array(z.looseObject({ sequence: z.int().positive(), wait })),
  next_after: z.int().nonnegative(),
  has_more: z.boolean(),
});
const waitAnswerTarget = z.strictObject({
  job_id: jobId,
  wait_job_id: jobId,
  wait_id: waitId,
  expires_at: z.int().positive(),
  applied: z.boolean(),
});
const continuationSchema = z.looseObject({
  id: z.string().min(1),
  parent_id: jobId,
  key: operationKey,
  state: z.string(),
  child_id: jobId.nullable(),
  error: runnerJson,
});
function continuationControlView(receipt: z.infer<typeof continuationSchema>) {
  const { id, parent_id, key, state, child_id } = receipt;
  const error = z.object({ code: z.string() }).safeParse(receipt.error);
  return {
    id,
    parent_id,
    key,
    state,
    child_id,
    error: error.success ? error.data : null,
  };
}
const continuationsSchema = z.looseObject({
  continuations: z.array(continuationSchema),
});
const continuationRequest = z.strictObject({
  key: operationKey,
  target: workflowSubmissionSchema,
  input_map: z.record(z.string(), z.string().max(2000)).default({}),
});
export const savedContinuationTarget = z.strictObject({
  key: operationKey,
  savedReference: savedWorkflowReference,
  inputs: jsonObject.default({}),
  metadata: jsonObject.default({}),
});
export const workflowAmendmentSchema = z.strictObject({
  key: operationKey,
  expected_revision: z.int().positive(),
  workflow: jsonObject,
  authoring: jsonObject.optional(),
});
export const workflowEditSchema = z.strictObject({
  key: operationKey,
  authoring: jsonObject.optional(),
  groups: z.record(z.string(), z.array(z.string())).optional(),
  identities: z.record(z.string(), z.string()).optional(),
});
const rootBudgetContract = z.strictObject({
  authority: z.string().regex(/^[a-f0-9]{64}$/),
  scope: operationScope,
  usage_estimate: usageEstimateSchema.nullable(),
});
const budgetIncidentSource = rootBudgetContract
  .pick({ authority: true, scope: true })
  .extend({ home: operationKey });
const meteringBindingSchema = workflowSubmissionFingerprint;
type MeteringBinding = z.infer<typeof meteringBindingSchema>;
const conductorMeteringReceipt = meteringBindingSchema
  .omit({ submission_key: true })
  .extend({
    decision_id: operationScope,
    token_meter_required: z.literal(true).optional(),
    recovery_authority: z
      .string()
      .regex(/^[a-f0-9]{64}$/u)
      .optional(),
    delegated_recovery: z.literal(true).optional(),
  });
type RunnerBudgetHandoff = {
  owner: "runner";
  contract: z.infer<typeof rootBudgetContract>;
};
type BudgetNegotiation =
  | (RunnerBudgetHandoff & { savedExecutableHome?: string })
  | {
      owner: "conductor";
      binding?: MeteringBinding;
      recoveryAuthority?: string;
      dispatchAuthority?: string;
      dispatchGrant?: boolean;
      usageIncidentGrant?: boolean;
      runIncidentGrant?: boolean;
      delegatedRecoveryGrant?: boolean;
      chatDeadline?: boolean;
    };
type BudgetHandoff =
  | RunnerBudgetHandoff
  | {
      owner: "conductor";
      metering?: z.infer<typeof conductorMeteringReceipt>;
      wall_deadline_at?: string;
      dispatch_budget_authority?: string;
      dispatch_budget_grant?: { origin: string; token: string };
    };
type RunnerIncident = {
  id: string;
  decision_id: string;
} & (
  | {
      last_sequence: number;
    }
  | { kind: "run_deadline_exceeded" | "run_usage_exceeded" }
);
const jobSchema = z.looseObject({
  id: jobId,
  state,
  sequence: z.int().positive(),
  conductor_metering: conductorMeteringReceipt.optional(),
  usage_incident_guard: z.literal(true).optional(),
  run_incident_guard: z.literal(true).optional(),
  submission: z.looseObject({
    key: operationKey,
    workflow: jsonObject,
    inputs: jsonObject,
    metadata: jsonObject,
  }),
  request_digest: z.string(),
  engine_digest: z.string(),
  attempt_id: z.string().nullable(),
  created_at: z.int().nonnegative(),
  updated_at: z.int().nonnegative(),
  cancel_requested: z.boolean(),
  control_sequence: z.int().positive().optional(),
  result: runnerJson,
  error: runnerJson,
  root_budget: z
    .strictObject({
      state: z.enum(["pending", "awaiting_approval", "started", "closed"]),
      approval_id: z.string().nullable(),
      decision_id: z.string().nullable(),
      queue_id: z.string().optional(),
    })
    .optional(),
});
const submitReceipt = z.looseObject({ job: jobSchema, replayed: z.boolean() });
const jobControlReceiptSchema = z.union([
  jobSchema,
  jobSchema.extend({
    submission: z.null(),
    submission_binding: z.strictObject({
      key: operationKey,
      digest: z.string().regex(/^[a-f0-9]{64}$/u),
    }),
  }),
]);
const health = z.looseObject({
  service: z.literal("runner"),
  version: z.string(),
  protocol: z.literal(1),
  engine_digest: z.string(),
  workers: z.int().nonnegative(),
  capabilities: jsonObject,
});
const retainedBudgetJob = z.strictObject({
  id: jobId,
  home: operationKey,
  state,
  attempt_id: z.string().nullable(),
  cancel_requested: z.boolean(),
  submission_key: operationKey,
  decision_id: z.string().nullable(),
  closed: z.boolean(),
  budget_operation: z.literal("runner.child.run").optional(),
  token_meter_required: z.literal(true).optional(),
});
const legacyBudgetJobs = z.strictObject({
  runs: z.array(
    z.strictObject({
      decision_id: z.string(),
      job_id: operationKey,
      budget_operation: z.literal("runner.child.run").optional(),
    }),
  ),
  next_after: z.int().positive().nullable(),
});
const page = z.strictObject({
  after: z.int().nonnegative().default(0),
  limit: z.int().min(1).max(500).default(100),
});
const eventPage = z.looseObject({
  events: z.array(
    z.looseObject({
      sequence: z.int().positive(),
      job_id: jobId,
      recorded_at: z.int().nonnegative(),
      kind: z.string(),
      data: runnerJson,
    }),
  ),
  state,
  next_after: z.int().nonnegative(),
  has_more: z.boolean(),
});
const result = z.looseObject({
  id: jobId,
  state,
  control_sequence: z.int().positive().optional(),
  result: runnerJson,
  error: runnerJson,
});

type Job = z.infer<typeof jobSchema>;
type JobControlResult = z.infer<typeof jobControlReceiptSchema>;
function terminalRunEvent(state: Job["state"]) {
  if (state === "completed") return "succeeded";
  if (state === "failed" || state === "cancelled") return "failed";
}
type OwnerRequest = Parameters<RunnerTransport>[0];
type Intervention = {
  operationId: string;
  jobId: string;
  action: JobControlAction;
  expectedAttemptId?: string;
  expectedControlRevision?: string;
};
export type WorkflowJobReference = {
  schema: "aixand.workflow-job-ref/v1";
  operationId: string;
  key: string;
  route: string;
  jobId: string | null;
  policyDecisionId?: string;
  runDecisionId?: string;
};

export type WorkflowRoute = {
  id: string;
  request: RunnerTransport;
  /** A dedicated scope can retain existing owner keys and cancellation tombstones. */
  preserveSubmissionKeys?: boolean;
};

export type WorkflowControlOptions = {
  scope: string;
  /** Scope pinned by the host for a shared Runner's own budget policy. */
  runnerBudgetScope?: string;
  /** Trusted caller identity set by the execution host, never by a workflow tool request. */
  humanResponder?: string;
  journal: OperationJournal;
  route: WorkflowRoute;
  /** Resolve a retained route by identity when it differs from the current route. */
  retainedRoute?: (route: string) => WorkflowRoute | undefined;
  definitions?: Pick<WorkflowDefinitions, "resolve" | "assertActive">;
  savedWorkflows?: Pick<
    LocalWorkflowLibrary,
    "resolve" | "registry" | "assertActive" | "recordExecutable"
  >;
  policy?: OperationPolicy;
  approvalEscalations?: ApprovalEscalationOptions;
  budgetNotices?: ProjectNoticeOptions;
  monitoringAlerts?: ProjectNoticeOptions;
  jobBudget?: {
    policy: SentinelPolicy;
    heartbeatSeconds: number;
    incidentAction?: "hold" | "cancel";
    incidentChildren?: boolean;
    incidentDeadlines?: boolean;
    incidentUsage?: boolean;
    incidentNotices?: IncidentNoticeOwner;
    usageEstimate?: UsageEstimate;
  };
};

const owner = "runner";
const kind = "workflow";

function parse<T>(schema: z.ZodType<T>, input: unknown): T {
  const value = schema.safeParse(input);
  if (!value.success)
    throw new RunnerError("Invalid workflow control request.", "request");
  return value.data;
}

function permanentSubmissionRejection(error: unknown): error is Error & {
  code: "definition_retired" | "authority_revoked";
} {
  return (
    error instanceof Error &&
    "code" in error &&
    (error.code === "definition_retired" || error.code === "authority_revoked")
  );
}

function definitionAdmissionError(error: unknown): boolean {
  return (
    error instanceof Error &&
    "code" in error &&
    (error.code === "definition_retired" ||
      error.code === "definition_not_found" ||
      error.code === "definition_unavailable")
  );
}

function unpack<T>(schema: z.ZodType<T>, raw: unknown): T {
  const value = schema.safeParse(raw);
  if (!value.success)
    throw new RunnerError("Unexpected Runner response.", "runner_protocol");
  return value.data;
}

function reference(record: OperationRecord): WorkflowJobReference {
  return {
    schema: "aixand.workflow-job-ref/v1",
    operationId: record.id,
    key: record.key,
    route: record.route,
    jobId: record.externalId,
    ...(record.policyDecisionId
      ? { policyDecisionId: record.policyDecisionId }
      : {}),
  };
}

function digest(value: unknown) {
  const canonical = JSON.stringify(value, (_key, item) =>
    item && typeof item === "object" && !Array.isArray(item)
      ? Object.fromEntries(
          Object.keys(item)
            .sort()
            .map((key) => [key, item[key]]),
        )
      : item,
  );
  return createHash("sha256").update(canonical).digest("hex");
}

// Runner hashes RFC 8785 JSON. Stringifying a sorted object would reorder
// integer-like property names numerically, which changes the reviewed bytes.
function materialDigest(value: unknown) {
  function canonical(item: unknown): string {
    if (Array.isArray(item)) return `[${item.map(canonical).join(",")}]`;
    if (item !== null && typeof item === "object") {
      const pairs = Object.entries(item).sort(([a], [b]) =>
        a < b ? -1 : a > b ? 1 : 0,
      );
      return `{${pairs.map(([key, entry]) => `${JSON.stringify(key)}:${canonical(entry)}`).join(",")}}`;
    }
    return JSON.stringify(item);
  }
  return `sha256:${createHash("sha256").update(canonical(value)).digest("hex")}`;
}

function submissionDigest(submission: Omit<Job["submission"], "key">) {
  return digest({
    workflow: submission.workflow,
    inputs: submission.inputs,
    metadata: submission.metadata,
  });
}

// A control grant does not grant a read. Older Runner versions return the
// whole job here, so project only control fields after verifying the binding.
function controlJobView(record: OperationRecord, job: JobControlResult) {
  const error = z.object({ code: z.string() }).safeParse(job.error);
  return {
    id: job.id,
    state: job.state,
    sequence: job.sequence,
    control_sequence: job.control_sequence,
    attempt_id: job.attempt_id,
    created_at: job.created_at,
    updated_at: job.updated_at,
    cancel_requested: job.cancel_requested,
    submission: null,
    submission_binding: { key: record.ownerKey, digest: record.digest },
    result: null,
    result_payload_withheld: true,
    error: error.success ? error.data : null,
  };
}

/** A trusted host configures the caller scope, owner route, and definition registry. */
export class WorkflowControl {
  private readonly scope: string;
  private readonly runnerBudgetScope: string;
  private incidentDiscovery?: Promise<void>;
  private incidentCursor?: string;
  private legacyBudgetCursor = 0;

  constructor(private readonly options: WorkflowControlOptions) {
    this.scope = parse(operationScope, options.scope);
    this.runnerBudgetScope = parse(
      operationScope,
      options.runnerBudgetScope ?? this.scope,
    );
    parse(operationKey, options.route.id);
    if (options.humanResponder !== undefined)
      parse(approver, options.humanResponder);
  }

  async health() {
    return unpack(health, await this.options.route.request({ op: "health" }));
  }

  async submit(input: WorkflowSubmission, authority?: SubmissionAuthority) {
    const {
      submission: { key, ...resolvedPayload },
      checkRevisions: checkDefinitions,
      definition,
    } = await this.submission(input);
    const supervision = authority?.supervision;
    const savedLaunch = authority?.savedWorkflow;
    const savedWorkflow = savedLaunch?.reference;
    const compensation = authority?.compensation;
    const checkRevisions = savedLaunch?.assertActive ?? checkDefinitions;
    const authorizedPayload = savedWorkflow
      ? {
          ...resolvedPayload,
          metadata: {
            ...resolvedPayload.metadata,
            [savedWorkflowMetadata]: savedWorkflow,
          },
        }
      : supervision
        ? {
            ...resolvedPayload,
            metadata: {
              ...resolvedPayload.metadata,
              [workflowSupervisionMetadata]: supervision,
            },
          }
        : resolvedPayload;
    const origin =
      authority?.automation &&
      automationOriginSchema.parse(authority.automation);
    const withOrigin = origin
      ? {
          ...authorizedPayload,
          metadata: {
            ...authorizedPayload.metadata,
            [automationOriginMetadata]: origin,
          },
        }
      : authorizedPayload;
    // Snapshot the exact JSON that policy checks and Runner will receive.
    // The JSON validators preserve references to caller-owned nested values.
    const payload = structuredClone(
      compensation
        ? {
            ...withOrigin,
            metadata: {
              ...withOrigin.metadata,
              [compensationMetadata]: compensation,
            },
          }
        : withOrigin,
    );
    const identity = this.identity(key);
    const previous = this.options.journal.lookup(identity);
    const intentDigest = submissionDigest(payload);
    let record = this.options.journal.admit(identity, this.currentOwner(key), {
      digest: intentDigest,
      automationOrigin: origin,
    });
    // A previous acceptance remains reachable, including when cancellation has settled it.
    if (record.externalId !== null || record.cancellationRequested) {
      const settled = await this.observe(record);
      if (settled.job) return { ...settled, job: settled.job, replayed: true };
      throw new RunnerError(
        "The submission key has been cancelled.",
        "cancelled",
      );
    }

    if (
      previous &&
      (authority ||
        checkRevisions ||
        this.options.policy ||
        this.options.jobBudget)
    ) {
      const settled = await this.observe(record);
      if (settled.job) return { ...settled, job: settled.job, replayed: true };
    }
    const requireAuthority = () => {
      if (authority && !authority.admit())
        throw new RunnerError(
          "Workflow launch authority has been revoked.",
          "authority_revoked",
        );
    };
    let raw: unknown;
    try {
      const submission: Job["submission"] = {
        ...payload,
        key: record.ownerKey,
      };
      const requestedCapacity = submission.metadata[emergencyCapacityMetadata];
      const emergencyCapacity =
        requestedCapacity === undefined
          ? undefined
          : parse(emergencyCapacitySchema, requestedCapacity);
      requireAuthority();
      const journal = this.options.journal;
      const policy = this.options.policy;
      if (
        !policy &&
        ((savedWorkflow && record.policyDecisionId) ||
          journal.controlApproval(record, intentDigest) ||
          journal.submissionAuthority(record))
      )
        throw new SentinelPolicyError(
          "policy_unavailable",
          "The workflow requires its retained Sentinel submission policy.",
        );
      let budget: BudgetHandoff | undefined;
      let savedExecutableHome: string | undefined;
      if (emergencyCapacity && !this.options.jobBudget)
        await this.budgetHandoff(record, submission);
      if (this.options.policy || this.options.jobBudget) {
        await checkRevisions?.();
        requireAuthority();
        if (origin && (savedWorkflow || !this.options.jobBudget)) {
          const identity = policy?.closeAdmissionReviews
            ? policy.enforcementIdentity
            : undefined;
          const legacy =
            identity &&
            !journal.submissionAuthority(record) &&
            journal.controlApproval(record, intentDigest);
          if (legacy) {
            if (!(await policy?.inspectApprovalStatus?.(legacy)))
              throw new SentinelPolicyError(
                "policy_unavailable",
                "The workflow requires its retained Sentinel submission policy.",
              );
            requireAuthority();
          }
          const retained = journal.submissionAuthority(record, identity);
          if (retained && retained !== identity)
            throw new SentinelPolicyError(
              "policy_unavailable",
              "The workflow requires its retained Sentinel submission policy.",
            );
        }
        const operation: GovernedOperation = {
          operation: "workflow.submit",
          operationKey: key,
          scope: this.scope,
          route: this.selectedRoute(record).id,
          target: key,
          intentDigest,
          ...(emergencyCapacity ? { emergencyCapacity } : {}),
          ...(savedWorkflow
            ? { parameters: { saved_workflow_reference: savedWorkflow } }
            : {}),
          context: {
            conductor_operation: "workflow.submit",
            composition_bounds: compositionBounds(submission.workflow),
            workflow_material: {
              schema_version: 1,
              workflow_digest: materialDigest(submission.workflow),
              inputs_digest: materialDigest(submission.inputs),
              metadata_digest: materialDigest(submission.metadata),
            },
            ...(authority?.admissionDeadline !== undefined && {
              admission_deadline: authority.admissionDeadline,
            }),
            definition: definition ?? null,
            ...(definition ? { definition_id: definition.definitionId } : {}),
            ...(savedWorkflow
              ? { saved_workflow_reference: savedWorkflow }
              : {}),
            ...(supervision ? { supervision } : {}),
            ...(compensation ? { compensation } : {}),
            workflow_schema:
              "schema" in payload.workflow &&
              typeof payload.workflow.schema === "string"
                ? payload.workflow.schema
                : null,
          },
        };
        const submitDecision = savedWorkflow
          ? await this.authorizeRetainedPolicy(
              record,
              operation,
              "The saved workflow requires its Sentinel submission policy.",
              true,
            )
          : undefined;
        if (submitDecision)
          record = this.options.journal.recordPolicyDecision(
            record,
            submitDecision,
          );
        requireAuthority();
        if (this.options.jobBudget) {
          const negotiated = await this.budgetHandoff(
            record,
            submission,
            savedLaunch?.registry,
          );
          requireAuthority();
          if (negotiated?.owner === "runner") {
            budget = { owner: "runner", contract: negotiated.contract };
            savedExecutableHome = negotiated.savedExecutableHome;
            this.options.journal.trackRunnerRun(
              record,
              budget.contract.authority,
            );
          } else {
            const run = await this.startBudgetedRun(
              record,
              operation,
              negotiated?.binding,
            );
            const retained =
              this.options.journal.runAdmission(record)?.meteringBinding;
            const binding =
              retained && meteringBindingSchema.parse(JSON.parse(retained));
            const recoveryAuthority =
              negotiated?.recoveryAuthority ===
              this.options.jobBudget.policy.enforcementIdentity
                ? negotiated?.recoveryAuthority
                : undefined;
            const delegatedRecovery = Boolean(
              binding &&
                run.budget_recovery_required &&
                run.delegated_recovery_grant_supported &&
                negotiated?.delegatedRecoveryGrant &&
                !negotiated.recoveryAuthority &&
                this.options.policy?.enforcementIdentity &&
                this.options.policy.enforcementIdentity ===
                  this.options.jobBudget.policy.enforcementIdentity,
            );
            if (
              run.budget_recovery_required &&
              (!binding || (!recoveryAuthority && !delegatedRecovery))
            )
              throw new RunnerError(
                "Runner requires matching Sentinel workflow controls or delegated recovery for this budget.",
                "budget_owner_conflict",
              );
            if (negotiated) {
              let incidentGrantVersion: 2 | 3 | undefined;
              if (this.options.jobBudget.incidentAction) {
                if (
                  negotiated.runIncidentGrant &&
                  run.run_incident_grant_supported
                )
                  incidentGrantVersion = 3;
                else if (
                  negotiated.usageIncidentGrant &&
                  run.usage_incident_grant_supported &&
                  this.options.jobBudget.incidentUsage
                )
                  incidentGrantVersion = 2;
              }
              const dispatchGrant =
                binding &&
                (delegatedRecovery ||
                  incidentGrantVersion ||
                  (negotiated.dispatchGrant &&
                    !negotiated.dispatchAuthority &&
                    run.dispatch_budget_grant_supported))
                  ? await this.options.jobBudget.policy.issueWorkflowDispatchGrant(
                      run.decision_id,
                      {
                        home: binding.home,
                        submission_key: binding.submission_key,
                        submission_digest: binding.submission_digest,
                      },
                      delegatedRecovery ? 4 : (incidentGrantVersion ?? 1),
                    )
                  : undefined;
              budget = {
                owner: "conductor",
                ...(binding
                  ? {
                      ...(negotiated.chatDeadline && run.wall_deadline_at
                        ? { wall_deadline_at: run.wall_deadline_at }
                        : {}),
                      ...(negotiated.dispatchAuthority && !dispatchGrant
                        ? {
                            dispatch_budget_authority:
                              negotiated.dispatchAuthority,
                          }
                        : {}),
                      ...(dispatchGrant
                        ? { dispatch_budget_grant: dispatchGrant }
                        : {}),
                      metering: {
                        home: binding.home,
                        submission_digest: binding.submission_digest,
                        decision_id: run.decision_id,
                        ...(run.token_meter_required
                          ? { token_meter_required: true }
                          : {}),
                        ...(run.budget_recovery_required && recoveryAuthority
                          ? { recovery_authority: recoveryAuthority }
                          : {}),
                        ...(delegatedRecovery
                          ? { delegated_recovery: true as const }
                          : {}),
                      },
                    }
                  : {}),
              };
            }
            if (!submitDecision)
              record = this.options.journal.recordPolicyDecision(
                record,
                run.decision_id,
              );
          }
        }
        if (!savedWorkflow && !this.options.jobBudget) {
          const decision =
            origin || authority?.admissionDeadline !== undefined
              ? await this.authorizeRetainedPolicy(
                  record,
                  operation,
                  "The scheduled workflow requires its retained Sentinel submission policy.",
                  true,
                )
              : await this.options.policy?.authorize(operation);
          if (decision)
            record = this.options.journal.recordPolicyDecision(
              record,
              decision,
            );
        }
        if (record.externalId !== null || record.cancellationRequested) {
          const settled = await this.observe(record);
          if (settled.job)
            return { ...settled, job: settled.job, replayed: true };
          throw new RunnerError(
            "The submission key has been cancelled.",
            "cancelled",
          );
        }
      }
      if (
        !this.options.jobBudget &&
        this.options.journal.runAdmission(record)
      ) {
        throw new SentinelPolicyError(
          "policy_unavailable",
          "The retained workflow requires its Sentinel budget route.",
        );
      }
      await checkRevisions?.();
      requireAuthority();
      if (savedLaunch && savedExecutableHome) {
        const fingerprint = unpack(
          workflowSubmissionFingerprint,
          await this.route(record)({
            op: "workflow_submission_fingerprint",
            submission,
          }),
        );
        if (
          fingerprint.home !== savedExecutableHome ||
          fingerprint.submission_key !== submission.key
        )
          throw new RunnerError(
            "Runner fingerprinted a different saved workflow submission.",
            "budget_owner_conflict",
          );
        requireAuthority();
        savedLaunch.retainExecutable(fingerprint);
      }
      if (authority?.checkBudgetBeforeHandoff) {
        await authority.checkBudgetBeforeHandoff();
        requireAuthority();
      }
      if (authority?.checkBeforeHandoff) {
        await authority.checkBeforeHandoff();
        requireAuthority();
      }
      raw = await this.route(record)(
        budget
          ? { op: "submit_with_budget", submission, budget }
          : { op: "submit", submission },
      );
    } catch (error) {
      if (permanentSubmissionRejection(error)) {
        if (await this.sealUnsubmitted(record).catch(() => false)) {
          if (this.options.jobBudget) {
            this.options.journal.rejectRunAdmission(record);
            await this.reportUnsubmitted(record, true).catch(() => {});
          }
          throw new RunnerError(error.message, error.code, { sealed: true });
        }
        const settled = await this.observe(record).catch(() => undefined);
        if (settled?.job)
          return { ...settled, job: settled.job, replayed: true };
        throw error;
      }
      if (!(error instanceof RunnerTransportError)) {
        if (
          this.options.jobBudget &&
          error instanceof RunnerError &&
          [
            "cancelled",
            "conflict",
            "budget_owner_conflict",
            "inputs",
            "missing_binding",
            "request",
            "request_limit",
            "validation",
          ].includes(error.code)
        ) {
          this.options.journal.rejectRunAdmission(record);
          await this.reportUnsubmitted(record).catch(() => {});
        }
        throw error;
      }
      const observed = await this.observe(record).catch(() => {
        throw error;
      });
      if (observed.job)
        return { ...observed, job: observed.job, replayed: true };
      throw error;
    }
    const { job, replayed } = unpack(submitReceipt, raw);
    const accepted = this.bind(record, job);
    await this.reportBudgetObservation(record, job).catch(() => {});
    return { reference: accepted, job, replayed };
  }

  /** Observation can bind an authoritative receipt after a lost submit reply. */
  async lookup(key: string) {
    const record = this.options.journal.lookup(this.identity(key));
    return record ? this.observe(record) : null;
  }

  get supportsUsageExtensions() {
    return Boolean(this.options.jobBudget?.policy.enforcementIdentity);
  }

  private async usageReservationTarget(key: string, jobId: string) {
    const policy = this.options.jobBudget?.policy;
    if (!policy?.enforcementIdentity)
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Workflow usage extensions require Sentinel enforcement.",
      );
    const retained = await this.lookup(key);
    if (retained?.job?.id !== jobId || !retained.reference.runDecisionId)
      throw new RunnerError(
        "The workflow has no confirmed budget for this job.",
        "owner_conflict",
      );
    return {
      policy,
      runDecisionId: retained.reference.runDecisionId,
      state: retained.job.state,
    };
  }

  async inspectActiveRunIncident(
    key: string,
    jobId: string,
    kind: RunIncidentKind,
  ) {
    if (!this.supportsUsageExtensions) return null;
    const { policy, runDecisionId, state } = await this.usageReservationTarget(
      key,
      jobId,
    );
    if (!["queued", "running", "uncertain"].includes(state)) return null;
    const incident = await policy.checkRunIncident(runDecisionId, kind);
    return incident?.review_requested_at && !incident.resolved_at
      ? incident
      : null;
  }

  async inspectUsageReservation(key: string, jobId: string) {
    const target = await this.usageReservationTarget(key, jobId);
    return target.policy.inspectRunUsageReservation(target.runDecisionId);
  }

  async extendUsageReservation(
    key: string,
    jobId: string,
    runDecisionId: string,
    input: UsageExtension,
  ) {
    const target = await this.usageReservationTarget(key, jobId);
    if (target.runDecisionId !== runDecisionId)
      throw new RunnerError(
        "The usage extension names a different workflow run.",
        "owner_conflict",
      );
    return target.policy.extendRunUsage(runDecisionId, input);
  }

  async reconcileJobBudgets(after = 0, limit = 50) {
    if (!this.options.jobBudget) return { nextAfter: 0, unobserved: 0 };
    const journal = this.options.journal;
    let unobserved = await this.discoverRunnerIncidents(limit).then(
      () => 0,
      () => 1,
    );
    const page = journal.pendingWorkflowBudgets(
      this.scope,
      this.currentOwner(),
      after,
      limit,
      true,
    );
    for (const { kind, key } of page) {
      try {
        const record = journal.lookup({ scope: this.scope, kind, key });
        if (!record) unobserved++;
        else if (kind === runnerIncidentWatchKind)
          await this.checkDiscoveredIncident(record);
        else if (
          !(await this.reportUnsubmitted(record)) &&
          !(await this.observe(record, true)).job
        )
          unobserved++;
      } catch {
        unobserved++;
      }
    }
    return {
      nextAfter: page.length === limit ? (page.at(-1)?.cursor ?? 0) : 0,
      unobserved,
    };
  }

  async reconcileApprovalEscalations(after = 0, limit = 50) {
    return this.options.approvalEscalations
      ? reconcileApprovalEscalations(
          this.options.approvalEscalations,
          this.scope,
          after,
          limit,
        )
      : { nextAfter: 0, unavailable: 0 };
  }

  async reconcileMonitoringAlerts(after = 0, limit = 50) {
    return this.options.monitoringAlerts
      ? reconcileProjectNotices(
          this.options.monitoringAlerts,
          this.scope,
          after,
          limit,
          "monitoring-alerts",
        )
      : { nextAfter: 0, unavailable: 0 };
  }

  async reconcileBudgetNotices(after = 0, limit = 50) {
    return this.options.budgetNotices
      ? reconcileProjectNotices(
          this.options.budgetNotices,
          this.scope,
          after,
          limit,
        )
      : { nextAfter: 0, unavailable: 0 };
  }

  async reconcileIncidentNotices(after = { runs: 0, notices: 0 }, limit = 50) {
    const budget = this.options.jobBudget;
    if (!budget?.incidentNotices)
      return { nextAfter: { runs: 0, notices: 0 }, unavailable: 0 };
    const discoveryUnavailable = await this.discoverRunnerIncidents(limit).then(
      () => 0,
      () => 1,
    );
    const page = await reconcileIncidentNotices(
      {
        scope: this.scope,
        runner: this.currentOwner(),
        journal: this.options.journal,
        policy: budget.policy,
        owner: budget.incidentNotices,
        includeChildren: budget.incidentChildren,
        includeDeadlines: budget.incidentDeadlines,
        includeUsage: budget.incidentUsage,
      },
      after,
      limit,
    );
    return { ...page, unavailable: page.unavailable + discoveryUnavailable };
  }

  private discoverRunnerIncidents(limit: number) {
    this.incidentDiscovery ??= this.loadRunnerIncidents(limit).finally(() => {
      this.incidentDiscovery = undefined;
    });
    return this.incidentDiscovery;
  }

  private async loadRunnerIncidents(limit: number) {
    const budget = this.options.jobBudget;
    if (
      !budget ||
      (!budget.incidentAction &&
        !budget.incidentNotices &&
        !budget.incidentDeadlines &&
        !budget.incidentUsage)
    )
      return;
    const route = this.currentOwner();
    const { journal } = this.options;
    const authority = budget.policy.enforcementIdentity;
    if (!authority) return;
    const snapshot = await this.health().catch((error) => {
      if (error instanceof RunnerTransportError) return undefined;
      throw error;
    });
    const includeChildren = budget.incidentChildren === true;
    const childSource =
      includeChildren && snapshot?.capabilities.workflow_budget_incidents;
    if (snapshot) {
      const {
        workflow_root_budget: root,
        workflow_root_budget_home: rootHome,
      } = snapshot.capabilities;
      const source = childSource
        ? unpack(budgetIncidentSource, childSource)
        : root && rootHome !== undefined
          ? {
              ...unpack(rootBudgetContract, root),
              home: unpack(operationKey, rootHome),
            }
          : undefined;
      if (!source) return;
      if (
        source.authority !== authority ||
        source.scope !== this.runnerBudgetScope
      )
        throw new RunnerError(
          "The Runner incident source belongs to a different Sentinel scope.",
          "budget_owner_conflict",
        );
      journal.retainRunnerIncidentHome(
        this.scope,
        route.route,
        authority,
        source.home,
      );
    }
    const home = journal.runnerIncidentHome(this.scope, route.route, authority);
    if (!home) return;
    const [discovered, legacy] = await Promise.allSettled([
      budget.policy.runnerIncidentRuns(
        home,
        this.runnerBudgetScope,
        this.incidentCursor,
        limit,
        includeChildren && (!snapshot || Boolean(childSource)),
        budget.incidentDeadlines,
        budget.incidentUsage,
      ),
      snapshot
        ? this.options.route
            .request({
              op: "legacy_workflow_budget_jobs",
              after: this.legacyBudgetCursor,
              limit,
              ...(childSource ? { include_children: true } : {}),
            })
            .then((value) => unpack(legacyBudgetJobs, value))
        : undefined,
    ]);
    const sentinelPage =
      discovered.status === "fulfilled" ? discovered.value : undefined;
    const legacyPage = legacy.status === "fulfilled" ? legacy.value : undefined;
    let invalidReceipt: unknown;
    for (const run of [
      ...(sentinelPage?.runs ?? []),
      ...(legacyPage?.runs ?? []),
    ]) {
      if (run.budget_operation && !includeChildren) continue;
      try {
        journal.retainRunnerIncidentRun(
          this.scope,
          route,
          authority,
          parse(operationKey, run.job_id),
          run.decision_id,
          run.budget_operation,
        );
      } catch (error) {
        invalidReceipt ??= error;
      }
    }
    if (discovered.status === "fulfilled")
      this.incidentCursor = sentinelPage?.next_after ?? undefined;
    if (legacyPage) this.legacyBudgetCursor = legacyPage.next_after ?? 0;
    if (discovered.status === "rejected") throw discovered.reason;
    if (legacy.status === "rejected") throw legacy.reason;
    if (invalidReceipt) throw invalidReceipt;
  }

  private async checkDiscoveredIncident(record: OperationRecord) {
    const budget = this.options.jobBudget;
    const journal = this.options.journal;
    const admission = journal.runAdmission(record);
    if (
      !budget ||
      !record.externalId ||
      !admission?.decisionId ||
      admission.runnerAuthority !== budget.policy.enforcementIdentity
    )
      return;
    const home = journal.runnerIncidentHome(
      this.scope,
      record.route,
      admission.runnerAuthority,
    );
    const decisionId = admission.decisionId;
    const run = await budget.policy.inspectRun(decisionId);
    if (!run)
      throw new RunnerError(
        "Sentinel lost the Runner budget reference.",
        "budget_owner_conflict",
      );
    if (run.status !== "running") {
      journal.closeRunAdmission(record, decisionId);
      return;
    }
    if (admission.budgetOperation && !budget.incidentChildren) return;
    const deadlineDue = await this.wallDeadlineDue(budget, run);
    if (
      !budget.incidentAction ||
      (!deadlineDue &&
        !budget.incidentUsage &&
        Date.parse(run.deadline_at) > Date.now())
    )
      return;
    const job = unpack(
      retainedBudgetJob.nullable(),
      await this.route(record)({
        op: "inspect_workflow_budget_job",
        id: record.externalId,
      }),
    );
    if (
      !home ||
      !job ||
      job.home !== home ||
      job.id !== record.externalId ||
      job.decision_id !== decisionId ||
      (job.budget_operation ?? null) !== admission.budgetOperation
    )
      throw new RunnerError(
        "Runner returned a different incident job.",
        "owner_conflict",
      );
    if (
      job.state === "running" &&
      !job.cancel_requested &&
      job.attempt_id &&
      !job.closed
    )
      await this.respondToDueRunIncidents(
        record,
        job.id,
        job.attempt_id,
        budget.policy,
        budget.incidentAction,
        decisionId,
        deadlineDue,
        Date.parse(run.deadline_at) <= Date.now(),
        budget.incidentUsage,
        {
          submissionKey: job.submission_key,
          budgetOperation: admission.budgetOperation ?? undefined,
        },
      );
  }

  /** Adopt one accepted job from a trusted, workspace-private Runner route. */
  async adoptRetained(input: { key: string; jobId: string }) {
    const identity = this.identity(input.key);
    const expectedId = parse(jobId, input.jobId);
    const route = this.options.route;
    if (!route.preserveSubmissionKeys)
      throw new RunnerError(
        "Adoption requires a Runner route that preserves submission keys.",
        "unsupported",
      );
    const binding = this.currentOwner(identity.key);
    const previous = this.options.journal.lookup(identity);
    if (
      previous &&
      (previous.route !== binding.route || previous.ownerKey !== identity.key)
    )
      throw new RunnerError(
        "The key belongs to another Runner route.",
        "owner_conflict",
      );
    const job = unpack(
      jobSchema.nullable(),
      await route.request({ op: "lookup", key: identity.key }),
    );
    if (!job || job.id !== expectedId || job.submission.key !== identity.key)
      throw new RunnerError(
        "The Runner key and job ID do not match.",
        "not_found",
      );
    const record = this.options.journal.admit(identity, binding, {
      digest: submissionDigest(job.submission),
    });
    if (record.route !== binding.route || record.ownerKey !== identity.key)
      throw new RunnerError(
        "The key belongs to another Runner route.",
        "owner_conflict",
      );
    await this.trackRetainedRunnerBudget(record, job);
    return { reference: this.bind(record, job), job };
  }

  get operationBinding() {
    return `runner:${digest([this.scope, this.options.route.id])}`;
  }

  automationOrigin(key: string) {
    const { journal } = this.options;
    const operation = journal.lookup(this.identity(key));
    return operation && journal.automationOrigin(operation.id);
  }

  async workflowObservationOrigin(
    key: string,
    snapshot: { id: string; control_sequence?: number },
  ) {
    const origin = this.automationOrigin(key);
    const sequence = snapshot.control_sequence;
    if (sequence === undefined) return origin;
    const { record } = await this.interventionOwner(key, snapshot.id);
    const { journal } = this.options;
    const origins = [origin];
    for (const saved of journal.workflowControlOrigins(record, sequence)) {
      let appliedSequence = saved.appliedSequence;
      if (!saved.confirmed) {
        const control = parse(jobControl, JSON.parse(saved.control));
        const receipt = await this.ownerControl(record, control, false);
        if (!receipt) continue;
        appliedSequence = this.confirmInterventionOrigin(record, receipt);
      }
      if (appliedSequence !== null && appliedSequence <= sequence)
        origins.push(automationOriginSchema.parse(JSON.parse(saved.origin)));
    }
    return combineAutomationOrigins(...origins) ?? undefined;
  }

  operationChanges(after: number, limit: number) {
    return this.options.journal.changes(
      this.scope,
      kind,
      this.currentOwner(),
      after,
      limit,
      "workflow-continuation:",
    );
  }

  listOperations(input: z.input<typeof operationPageSchema> = {}) {
    const page = this.options.journal.list(
      this.scope,
      kind,
      this.currentOwner(),
      input,
    );
    return {
      nextAfter: page.nextAfter,
      operations: page.records.map(({ operation }) => ({
        reference: reference(operation),
        cancellationRequested: operation.cancellationRequested,
      })),
    };
  }

  /** Host adapters can look up handles returned by compatible Runner clients. */
  referenceForId(id: string) {
    const record = this.options.journal.lookupExternal(
      this.scope,
      kind,
      this.currentOwner(),
      parse(jobId, id),
    );
    return record ? reference(record) : null;
  }

  referenceForOwnerKey(key: string) {
    const record = this.options.journal.lookupOwnerKey(
      this.scope,
      kind,
      this.currentOwner(),
      parse(operationKey, key),
    );
    return record ? reference(record) : null;
  }

  async inspect(key: string) {
    return this.lookup(key);
  }

  async status(key: string) {
    const observation = await this.lookup(key);
    if (!observation) return null;
    const { reference, job, cancellationRequested } = observation;
    return {
      reference,
      state: job?.state ?? null,
      settled:
        job !== null && job.state !== "queued" && job.state !== "running",
      cancellationRequested:
        cancellationRequested || job?.cancel_requested === true,
    };
  }

  async events(key: string, options: z.input<typeof page> = {}) {
    const args = parse(page, options);
    const { record, id } = await this.accepted(key);
    const events = unpack(
      eventPage,
      await this.route(record)({ op: "events", id, ...args }),
    );
    if (events.events.some((event) => event.job_id !== id)) {
      throw new RunnerError(
        "Runner returned events for a different job.",
        "owner_conflict",
      );
    }
    return events;
  }

  async result(key: string) {
    const { record, id } = await this.accepted(key);
    const value = unpack(
      result,
      await this.route(record)({ op: "result", id }),
    );
    if (value.id !== id)
      throw new RunnerError(
        "Runner returned a different job result.",
        "owner_conflict",
      );
    if (this.options.jobBudget && terminalRunEvent(value.state))
      await this.reportBudgetObservation(record, value).catch(() => {});
    return value;
  }

  async cancel(key: string) {
    const identity = this.identity(key);
    const existing = this.options.journal.lookup(identity);
    await this.authorizeControl(
      "cancel",
      key,
      existing ? this.selectedRoute(existing).id : this.options.route.id,
      existing?.externalId ?? key,
      { submissionKey: key },
    );
    const record = this.options.journal.requestCancellation(
      identity,
      existing
        ? { owner, route: this.selectedRoute(existing).id }
        : this.currentOwner(key),
    );
    // Runner writes the tombstone and cancels any accepted job in one transaction.
    const job = unpack(
      jobControlReceiptSchema.nullable(),
      await this.route(record)({ op: "cancel_key", key: record.ownerKey }),
    );
    if (!job && record.externalId !== null) {
      throw new RunnerError(
        "The Runner route lost a bound job.",
        "owner_conflict",
      );
    }
    const jobReference = job
      ? this.bind(record, job, false)
      : reference(record);
    if (job) await this.reportBudgetObservation(record, job).catch(() => {});
    else if (this.options.jobBudget) {
      this.options.journal.rejectRunAdmission(record);
      await this.reportUnsubmitted(record, true).catch(() => {});
    }
    return { reference: jobReference, job: job && controlJobView(record, job) };
  }

  async withdrawPendingBudget(key: string) {
    const identity = this.identity(key);
    const journal = this.options.journal;
    const record = journal.lookup(identity);
    if (!record || record.externalId !== null || !this.options.jobBudget)
      return;
    const admission = journal.runAdmission(record);
    if (!admission || admission.closed || admission.runnerAuthority !== null)
      return;
    await this.expireUnsubmitted(key);
  }

  async expireUnsubmitted(key: string) {
    const identity = this.identity(key);
    const journal = this.options.journal;
    const record = journal.lookup(identity);
    if (record?.externalId) return;
    // Runner arbitrates against concurrent acceptance without cancelling accepted work.
    if (record && !(await this.sealUnsubmitted(record))) return;
    const cancelled = journal.requestCancellation(
      identity,
      record
        ? { owner, route: this.selectedRoute(record).id }
        : this.currentOwner(key),
    );
    await this.closeSubmissionReviews(cancelled, key);
    const admission = journal.runAdmission(cancelled);
    if (!admission || admission.closed) return;
    const budget = this.options.jobBudget;
    if (!budget)
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Use the original Sentinel budget route to settle the expired workflow.",
      );
    journal.rejectRunAdmission(cancelled);
    if (await this.reportUnsubmitted(cancelled, true)) return;
    const retained = journal.runAdmission(cancelled);
    if (retained && !retained.closed)
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Sentinel did not settle the skipped workflow admission.",
      );
  }

  private async closeSubmissionReviews(record: OperationRecord, key: string) {
    const policy = this.options.policy;
    const journal = this.options.journal;
    const retained = journal.submissionAuthority(record);
    const legacy =
      !retained && record.digest
        ? journal.controlApproval(record, record.digest)
        : undefined;
    if (!retained && !legacy) return;
    if (
      !policy?.closeAdmissionReviews ||
      !policy.enforcementIdentity ||
      (retained && retained !== policy.enforcementIdentity) ||
      (legacy && !(await policy.inspectApprovalStatus?.(legacy)))
    )
      throw new SentinelPolicyError(
        "policy_unavailable",
        "The submission requires its retained Sentinel policy to close the review.",
      );
    await policy.closeAdmissionReviews({
      operation: "workflow.submit",
      operationKey: key,
      target: key,
      scope: this.scope,
      route: this.selectedRoute(record).id,
    });
  }

  async plan(key: string) {
    return this.control(key, { op: "plan" });
  }

  async humanWaits(key: string, input: z.input<typeof page> = {}) {
    return unpack(
      waits,
      await this.control(key, { op: "human_waits", ...parse(page, input) }),
    );
  }

  async answerHumanWait(
    key: string,
    id: string,
    input: z.input<typeof answerFields>,
  ) {
    const responder = this.options.humanResponder;
    if (!responder)
      throw new RunnerError(
        "This host has no authorized workflow responder.",
        "responder",
      );
    const request = {
      op: "answer_human_wait",
      wait_id: parse(waitId, id),
      answer: { ...parse(answerFields, input), responder },
    };
    const { record, id: job } = await this.accepted(key);
    const owner = this.route(record);
    const { journal, policy } = this.options;
    const legacy = this.controlOperation(
      request.op,
      key,
      record.route,
      job,
      request,
    );
    const capabilities = unpack(
      health,
      await owner({ op: "health" }),
    ).capabilities;
    const support = z
      .array(z.number())
      .safeParse(capabilities.workflow_human_wait_answer_target);
    const target =
      support.success && support.data.includes(1)
        ? unpack(
            waitAnswerTarget,
            await owner({
              ...request,
              op: "human_wait_answer_target",
              id: job,
              submission_key: record.ownerKey,
            }),
          )
        : undefined;
    if (target && (target.job_id !== job || target.wait_id !== request.wait_id))
      throw new RunnerError(
        "Runner returned a different human wait.",
        "owner_conflict",
      );
    const evidence = target && {
      wait_id: target.wait_id,
      wait_job_id: target.wait_job_id,
      wait_expires_at: target.expires_at,
      responder,
      answer_decision: request.answer.decision,
    };
    const operation =
      evidence && !journal.controlApproval(record, legacy.intentDigest)
        ? this.controlOperation(
            request.op,
            key,
            record.route,
            job,
            { request, evidence },
            evidence,
          )
        : legacy;
    const authority = policy?.enforcementIdentity;
    const previouslyAdmitted =
      authority &&
      journal.controlDispatch(record, operation.intentDigest, authority);
    if (!target?.applied || !previouslyAdmitted) {
      const decision = await this.authorizeRetainedPolicy(
        record,
        operation,
        "The retained workflow response requires its Sentinel policy route.",
        operation !== legacy,
      );
      if (target && authority && decision)
        journal.rememberControlDispatch(
          record,
          operation.intentDigest,
          authority,
          decision,
        );
    }
    const receipt = unpack(waitReceipt, await owner({ ...request, id: job }));
    if (
      receipt.id !== request.wait_id ||
      (target &&
        (receipt.job_id !== target.wait_job_id ||
          receipt.expires_at !== target.expires_at)) ||
      receipt.state !==
        (request.answer.decision === "approve" ? "approved" : "rejected") ||
      receipt.resolved_at === null ||
      (receipt.request &&
        (!receipt.answer || receipt.request.responder !== responder)) ||
      (receipt.answer &&
        (receipt.answer.responder !== responder ||
          receipt.answer.key !== request.answer.key ||
          receipt.answer.decision !== request.answer.decision ||
          receipt.answer.comment !== (request.answer.comment ?? null)))
    )
      throw new RunnerError(
        "Runner returned a different human wait answer.",
        "owner_conflict",
      );
    return {
      ...waitStatus.strip().parse(receipt),
      request: null,
      answer: null,
      wait_payload_withheld: true,
    };
  }

  private async authorizeRetainedPolicy(
    record: OperationRecord,
    operation: GovernedOperation,
    unavailable: string,
    revalidate = false,
  ) {
    const journal = this.options.journal;
    const approvalId = journal.controlApproval(record, operation.intentDigest);
    if (approvalId && !this.options.policy)
      throw new SentinelPolicyError("policy_unavailable", unavailable);
    const policy = this.options.policy;
    if (!policy) return undefined;
    const recovery =
      revalidate &&
      operation.context?.run_decision_id !== undefined &&
      [
        "workflow.release",
        "workflow.resume",
        "workflow.intervention_release",
        "workflow.intervention_resume",
      ].includes(operation.operation);
    try {
      return await policy.authorize(operation, {
        recoverApproval: { approvalId, revalidate },
      });
    } catch (error) {
      let failure = error;
      if (
        recovery &&
        approvalId &&
        error instanceof SentinelPolicyError &&
        error.code === "policy_denied" &&
        error.decision?.approval_id === approvalId &&
        ["approval_authority_revoked", "approval_expired"].includes(
          error.decision.reason,
        )
      ) {
        // Runner can refuse a redeemed review at handoff. Only a fresh review
        // can replace it for the same held revision. Never dispatch on this retry.
        try {
          await policy.authorize(operation);
        } catch (replacement) {
          failure = replacement;
        }
      }
      if (
        failure instanceof SentinelPolicyError &&
        failure.code === "policy_approval_required" &&
        failure.decision?.decision_id &&
        failure.decision.approval_id
      )
        journal.rememberControlApproval(
          record,
          operation.intentDigest,
          failure.decision.approval_id,
          recovery ? approvalId : undefined,
        );
      throw failure;
    }
  }

  async failedChatEffect(input: z.input<typeof failedWorkflowEffectSchema>) {
    return this.readFailedEffect(
      parse(failedWorkflowEffectSchema, input),
      failedWorkflowEffect,
      "chat",
    );
  }

  async refusedPublication(
    input: z.input<typeof refusedWorkflowPublicationSchema>,
  ) {
    return this.readFailedEffect(
      parse(refusedWorkflowPublicationSchema, input),
      failedDeliveryEffect,
      "delivery",
    );
  }

  private async readFailedEffect<
    T extends {
      job_id: string;
      submission_key: string;
      attempt_id: string;
      invocation_id: string;
      operation: string;
    },
  >(
    request: z.output<typeof failedWorkflowEffectSchema>,
    schema: z.ZodType<T>,
    kind: "chat" | "delivery",
  ) {
    const policy = this.options.policy;
    if (!policy?.enforcementIdentity)
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Failed effect receipts require Sentinel enforcement.",
      );
    const { record, id } = await this.accepted(request.key);
    const query = {
      expected_attempt_id: request.attemptId,
      invocation_id: request.invocationId,
      ...(request.operation ? { effect_operation: request.operation } : {}),
    };
    const authorized = await policy.authorize({
      operation: `workflow.read_failed_${kind}_effect`,
      operationKey: `failed-${kind}:${digest([id, query])}`,
      scope: this.scope,
      route: record.route,
      target: id,
      intentDigest: digest([id, record.ownerKey, query]),
      context: query,
    });
    if (!authorized)
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Sentinel did not authorize the failed effect receipt.",
      );
    const receipt = unpack(
      schema.nullable(),
      await this.route(record)({
        op: `failed_${kind}_effect`,
        id,
        submission_key: record.ownerKey,
        attempt_id: request.attemptId,
        invocation_id: request.invocationId,
        ...(request.operation ? { effect_operation: request.operation } : {}),
      }),
    );
    if (
      !receipt ||
      receipt.job_id !== id ||
      receipt.submission_key !== record.ownerKey ||
      receipt.attempt_id !== request.attemptId ||
      receipt.invocation_id !== request.invocationId ||
      receipt.operation !==
        (kind === "delivery"
          ? "carrier.human.deliver"
          : (request.operation ?? "aixand.project.chat"))
    )
      throw new RunnerError(
        "Runner has no exact failed effect receipt for this attempt.",
        "failed_effect_unavailable",
      );
    const { submission_key: _, ...view } = receipt;
    return view;
  }

  async compensate(input: z.input<typeof workflowCompensationSchema>) {
    return this.compensateEffect(parse(workflowCompensationSchema, input));
  }

  async compensatePublication(
    input: z.input<typeof publicationCompensationSchema>,
  ) {
    return this.compensateEffect(parse(publicationCompensationSchema, input));
  }

  private async compensateEffect(
    parsed: z.output<
      typeof workflowCompensationSchema | typeof publicationCompensationSchema
    >,
  ) {
    // The JSON schema preserves caller-owned input objects. Keep one snapshot
    // from the first receipt lookup through policy review and Runner handoff.
    const request = structuredClone(parsed);
    const policy = this.options.policy;
    if (!policy?.enforcementIdentity)
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Workflow compensation requires Sentinel enforcement.",
      );
    if (request.reference.scope !== this.scope)
      throw new RunnerError(
        "The compensating definition belongs to another scope.",
        "definition_scope",
      );
    const { record: source, id } = await this.accepted(request.source.key);
    if (source.route !== this.options.route.id)
      throw new RunnerError(
        "Compensation requires the original Runner route.",
        "owner_conflict",
      );
    const effect = request.source;
    const identity = {
      job_id: id,
      attempt_id: effect.attemptId,
      invocation_id: effect.invocationId,
    };
    const evidence =
      "publicationId" in effect
        ? {
            ...identity,
            operation: "carrier.human.deliver" as const,
            publication_id: effect.publicationId,
            publication_digest: effect.publicationDigest,
            decision_id: effect.decisionId,
          }
        : {
            ...identity,
            owner_task_id: effect.ownerTaskId,
            operation: effect.operation ?? "aixand.project.chat",
            report_digest: effect.reportDigest,
          };
    const journal = this.options.journal;
    const key = `compensation:${digest([this.scope, request.key])}`;
    let record = journal.admit(
      { scope: this.scope, kind: "workflow-compensation", key },
      { owner: source.owner, route: source.route },
      {
        digest: digest([request, policy.enforcementIdentity]),
        parentOperationId: source.id,
      },
    );
    const metadata = { operationId: record.id, source: evidence };
    if (record.policyDecisionId) {
      const retained = await this.lookup(key);
      if (retained?.job) {
        if (
          retained.reference.route !== source.route ||
          digest(
            retained.job.submission.metadata[compensationMetadata] ?? null,
          ) !== digest(metadata)
        )
          throw new RunnerError(
            "Runner retained a different compensation.",
            "owner_conflict",
          );
        return {
          ...retained,
          replayed: true,
          policyDecisionId: record.policyDecisionId,
        };
      }
    }
    const { key: sourceKey, attemptId, invocationId } = effect;
    const selection = { key: sourceKey, attemptId, invocationId };
    const proof =
      "publicationId" in effect
        ? await this.refusedPublication(selection)
        : await this.failedChatEffect({
            ...selection,
            operation: effect.operation,
          });
    if (digest(proof) !== digest(evidence))
      throw new RunnerError(
        "The exact failed effect receipt changed.",
        "failed_effect_unavailable",
      );
    const intentDigest = digest([request, evidence]);
    const decision = await this.authorizeRetainedPolicy(
      record,
      {
        operation: "workflow.compensate",
        operationKey: key,
        scope: this.scope,
        route: source.route,
        target: id,
        intentDigest,
        context: { failed_effect: evidence, definition: request.reference },
        parameters: {
          failed_effect: evidence,
          definition: request.reference,
          inputs_digest: digest(request.inputs),
          reason: request.reason,
        },
      },
      "Configure Sentinel enforcement for workflow compensation.",
      true,
    );
    if (!decision)
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Sentinel did not authorize workflow compensation.",
      );
    const approval = journal.controlApproval(record, intentDigest);
    const approvalStatus =
      approval && (await policy.inspectApprovalStatus?.(approval));
    if (approvalStatus !== "approved" && approvalStatus !== "redeemed")
      throw new RunnerError(
        "The exact workflow compensation requires a recorded operator review.",
        "compensation_review_required",
      );
    record = journal.recordPolicyDecision(record, decision);
    const result = await this.submit(
      { key, reference: request.reference, inputs: request.inputs },
      {
        admit: () => true,
        compensation: metadata,
      },
    );
    return { ...result, policyDecisionId: record.policyDecisionId };
  }

  async hold(key: string) {
    return this.control(key, { op: "hold" });
  }

  async release(key: string) {
    return this.control(key, { op: "release" });
  }

  async resume(key: string) {
    const { record, id } = await this.accepted(key);
    const recovery = await this.recoveryTarget(record, id);
    const delegated = recovery
      ? await this.authorizeRecovery(
          record,
          id,
          "resume",
          key,
          { id },
          recovery,
        )
      : undefined;
    if (!recovery)
      await this.authorizeControl("resume", key, record.route, id, { id });
    const job = unpack(
      jobControlReceiptSchema,
      await this.route(record)(
        delegated ?? {
          op: "resume",
          id,
          ...(recovery ? { expected_control_revision: recovery.revision } : {}),
        },
      ),
    );
    this.bind(record, job);
    return controlJobView(record, job);
  }

  async intervene(
    key: string,
    input: Intervention,
    admit?: () => boolean,
    automationOrigin?: AutomationOrigin,
  ) {
    const receipt = await this.controlReceipt(
      key,
      input,
      true,
      admit,
      automationOrigin,
    );
    if (!receipt)
      throw new RunnerError(
        "Runner returned no control receipt.",
        "owner_conflict",
      );
    return receipt;
  }

  async inspectIntervention(key: string, input: Intervention) {
    return this.controlReceipt(key, input, false);
  }

  async interventionTarget(key: string, jobId: string) {
    const { record, id } = await this.interventionOwner(key, jobId);
    return this.readControlTarget(record, id);
  }

  private async readControlTarget(record: OperationRecord, id: string) {
    const target = unpack(
      jobControlTarget,
      await this.route(record)({
        op: "job_control_target",
        id,
        submission_key: record.ownerKey,
      }),
    );
    if (target.job_id !== id || target.submission_key !== record.ownerKey)
      throw new RunnerError(
        "Runner returned a different control target.",
        "owner_conflict",
      );
    return target;
  }

  private async interventionOwner(key: string, jobId: string) {
    const { record, id } = await this.accepted(key);
    if (id !== jobId)
      throw new RunnerError(
        "The control names a different job.",
        "owner_conflict",
      );
    return { record, id };
  }

  private async controlReceipt(
    key: string,
    input: Intervention,
    dispatch: boolean,
    admit?: () => boolean,
    automationOrigin?: AutomationOrigin,
  ) {
    const { record, id } = await this.interventionOwner(key, input.jobId);
    const control = parse(jobControl, {
      operation_id: parse(operationKey, input.operationId),
      job_id: id,
      submission_key: record.ownerKey,
      action: input.action,
      expected_attempt_id: input.expectedAttemptId ?? null,
      ...(input.expectedControlRevision === undefined
        ? {}
        : {
            expected_control_revision: input.expectedControlRevision,
          }),
    });
    const { journal } = this.options;
    let delegatedRecovery: OwnerRequest | undefined;
    let retained = journal.workflowControlOrigin(record, control.operation_id);
    if (retained && retained.control !== JSON.stringify(control))
      throw new RunnerError(
        "The control key already names a different request.",
        "owner_conflict",
      );
    if (dispatch && retained && !admit)
      throw new RunnerError(
        "The supervisor no longer owns this workflow intervention.",
        "authority_revoked",
      );
    if (dispatch) {
      const operation = `intervention_${input.action.replaceAll("-", "_")}`;
      const continuesWork =
        input.action === "release" || input.action === "resume";
      if (continuesWork) {
        const existing = await this.ownerControl(record, control, false);
        if (existing) {
          if (admit && !admit())
            throw new RunnerError(
              "The supervisor no longer owns this workflow intervention.",
              "authority_revoked",
            );
          if (retained) this.confirmInterventionOrigin(record, existing);
          return existing;
        }
      }
      if (automationOrigin && !retained) {
        const capabilities = unpack(
          health,
          await this.route(record)({ op: "health" }),
        ).capabilities;
        if (
          !Array.isArray(capabilities.job_control_lineage) ||
          !capabilities.job_control_lineage.includes(1)
        )
          throw new RunnerError(
            "Runner must support workflow control ancestry for this scheduled evaluation.",
            "unsupported",
          );
      }
      const recovery = continuesWork
        ? await this.recoveryTarget(record, id)
        : undefined;
      if (recovery) {
        if (control.expected_control_revision !== recovery.revision)
          throw new RunnerError(
            "The workflow control target changed. Review its current state.",
            "stale_control",
          );
        delegatedRecovery = await this.authorizeRecovery(
          record,
          id,
          operation,
          input.operationId,
          control,
          recovery,
          { expected_attempt_id: input.expectedAttemptId ?? null },
          control,
        );
      } else
        await this.authorizeControl(
          operation,
          input.operationId,
          record.route,
          id,
          control,
          {
            expected_attempt_id: input.expectedAttemptId ?? null,
            ...(control.expected_control_revision === undefined
              ? {}
              : {
                  expected_control_revision: control.expected_control_revision,
                }),
          },
        );
    }
    if (admit && !admit())
      throw new RunnerError(
        "The supervisor no longer owns this workflow intervention.",
        "authority_revoked",
      );
    if (dispatch && automationOrigin)
      retained = journal.retainWorkflowControlOrigin(
        record,
        control.operation_id,
        JSON.stringify(control),
        automationOrigin,
      );
    const receipt = await this.ownerControl(
      record,
      control,
      dispatch,
      undefined,
      delegatedRecovery,
    );
    if (receipt && retained) this.confirmInterventionOrigin(record, receipt);
    return receipt;
  }

  private confirmInterventionOrigin(
    record: OperationRecord,
    receipt: z.infer<typeof jobControlReceipt>,
  ) {
    if (receipt.applied === undefined)
      throw new RunnerError(
        "Runner omitted evidence about the workflow control effect.",
        "owner_conflict",
      );
    const sequence =
      receipt.applied && !receipt.error ? receipt.status_sequence : null;
    this.options.journal.confirmWorkflowControlOrigin(
      record,
      receipt.control.operation_id,
      sequence,
    );
    return sequence;
  }

  private async ownerControl(
    record: OperationRecord,
    control: z.infer<typeof jobControl>,
    dispatch: boolean,
    incident?: RunnerIncident,
    delegated?: OwnerRequest,
  ) {
    const receipt = unpack(
      jobControlReceipt.nullable(),
      await this.route(record)(
        delegated ??
          (dispatch && incident
            ? { op: "job_incident_control", control, incident }
            : {
                op: dispatch ? "job_control" : "job_control_receipt",
                control,
              }),
      ),
    );
    if (
      receipt &&
      (Object.keys(control) as (keyof typeof control)[]).some(
        (field) => receipt.control[field] !== control[field],
      )
    )
      throw new RunnerError(
        "Runner returned a different control receipt.",
        "owner_conflict",
      );
    return receipt;
  }

  async amend(key: string, input: z.input<typeof workflowAmendmentSchema>) {
    const args = parse(workflowAmendmentSchema, input);
    return this.control(key, { op: "amend", ...args });
  }

  async continuations(key: string) {
    const { record, id } = await this.accepted(key);
    return this.readContinuations(record, id);
  }

  private retainedContinuation(operationId: string) {
    const route = this.currentOwner();
    const record = this.options.journal.lookupId(
      parse(operationKey, operationId),
      this.scope,
      route,
    );
    if (
      !record?.parentOperationId ||
      record.kind !== `workflow-continuation:${record.parentOperationId}`
    )
      return null;
    const parent = this.options.journal.lookupId(
      record.parentOperationId,
      this.scope,
      route,
    );
    if (!parent?.externalId || parent.kind !== kind)
      throw new RunnerError(
        "The recorded continuation parent is unavailable.",
        "owner_conflict",
      );
    return { record, parent, parentId: parent.externalId, route };
  }

  async cancelRetainedContinuation(
    operationId: string,
    continuationId: string,
  ) {
    const retained = this.retainedContinuation(operationId);
    if (!retained || retained.record.externalId !== continuationId)
      throw new RunnerError(
        "The continuation does not match the recorded operation.",
        "owner_conflict",
      );
    return this.cancelContinuation(retained.parent.key, continuationId);
  }

  async inspectRetainedContinuation(operationId: string) {
    const retained = this.retainedContinuation(operationId);
    if (!retained) return null;
    const { record, parent, parentId, route } = retained;
    const selected = this.selectedRoute(parent);
    const ownerKey = selected.preserveSubmissionKeys
      ? record.key
      : record.ownerKey;
    let continuation: z.infer<typeof continuationSchema> | undefined;
    if (
      record.externalId &&
      (await this.supportsContinuation(parent, "workflow_continuation_read"))
    ) {
      continuation = unpack(
        continuationSchema,
        await selected.request({
          op: "inspect_bound_continuation",
          id: record.externalId,
          parent_id: parentId,
          submission_key: parent.ownerKey,
          registration_key: ownerKey,
        }),
      );
    } else {
      const { continuations } = await this.readContinuations(parent, parentId);
      continuation = continuations.find(
        (candidate) => candidate.key === ownerKey,
      );
    }
    if (!continuation) {
      if (record.externalId)
        throw new RunnerError(
          "The bound Runner continuation is unavailable.",
          "owner_conflict",
        );
      return { record, parent, continuation: null };
    }
    if (
      continuation.key !== ownerKey ||
      continuation.parent_id !== parent.externalId ||
      (record.externalId && record.externalId !== continuation.id)
    )
      throw new RunnerError(
        "Runner returned a different continuation.",
        "owner_conflict",
      );
    const bound = this.options.journal.bind(
      record,
      route,
      record.ownerKey,
      continuation.id,
    );
    return { record: bound, parent, continuation };
  }

  async continueSaved(
    parentKey: string,
    input: {
      key: string;
      target: z.input<typeof savedContinuationTarget>;
      input_map?: Record<string, string>;
    },
  ) {
    const library = this.options.savedWorkflows;
    if (!library)
      throw new RunnerError(
        "The saved workflow library is unavailable.",
        "definition_unavailable",
      );
    const { savedReference: reference, ...target } = parse(
      savedContinuationTarget,
      input.target,
    );
    if (reference.scope !== this.scope)
      throw new RunnerError(
        "The saved workflow belongs to another scope.",
        "definition_scope",
      );
    const saved = library.resolve(reference);
    return this.continue(
      parentKey,
      { ...input, target: { ...target, workflow: saved.workflow } },
      {
        reference,
        registry: library.registry,
        assertActive: () => library.assertActive(reference),
        retainExecutable: (fingerprint) =>
          library.recordExecutable(reference, fingerprint),
      },
    );
  }

  async continue(
    parentKey: string,
    input: z.input<typeof continuationRequest>,
    saved?: NonNullable<SubmissionAuthority["savedWorkflow"]>,
  ) {
    const { key, target, input_map } = parse(continuationRequest, input);
    const { id, record: parent } = await this.accepted(parentKey);
    const {
      submission: resolved,
      checkRevisions: checkDefinitions,
      definition,
    } = await this.submission(target);
    const checkRevisions = saved?.assertActive ?? checkDefinitions;
    const payload = saved
      ? {
          ...resolved,
          metadata: {
            ...resolved.metadata,
            [savedWorkflowMetadata]: saved.reference,
            [savedContinuationMetadata]: true,
          },
        }
      : resolved;
    const route = { owner: parent.owner, route: parent.route };
    const record = this.options.journal.admit(
      {
        scope: this.scope,
        kind: `workflow-continuation:${parent.id}`,
        key,
      },
      route,
      { digest: digest({ payload, input_map }), parentOperationId: parent.id },
    );
    const selected = this.selectedRoute(parent);
    const registrationKey = selected.preserveSubmissionKeys
      ? record.key
      : record.ownerKey;
    let continuation: z.infer<typeof continuationSchema> | undefined;
    const request = { id, key: registrationKey, target: payload, input_map };
    const replay = async (allowHistory: boolean) => {
      try {
        const receipt = await selected.request({
          op: "replay_continuation",
          ...request,
        });
        return unpack(continuationSchema.nullable(), receipt) ?? undefined;
      } catch (error) {
        if (
          !allowHistory ||
          saved ||
          !(error instanceof RunnerError) ||
          error.code !== "request"
        )
          throw error;
        // Old owners only expose a policy-checked history read.
        const list = await this.readContinuations(parent, id);
        return list.continuations.find((item) => item.key === registrationKey);
      }
    };
    if (record.externalId) {
      continuation = await replay(true);
    } else {
      try {
        if (saved) {
          await checkRevisions?.();
          await this.authorizeRetainedPolicy(
            record,
            this.controlOperation(
              "continue",
              key,
              parent.route,
              id,
              { payload, input_map },
              {
                saved_workflow_reference: saved.reference,
              },
            ),
            "The retained saved continuation requires its Sentinel policy route.",
            true,
          );
        } else if (this.options.policy) {
          await checkRevisions?.();
          await this.authorizeControl(
            "continue",
            key,
            parent.route,
            id,
            { payload, input_map },
            definition ? { definition } : undefined,
          );
        }
        await checkRevisions?.();
        if (saved) {
          const { capabilities } = unpack(
            health,
            await selected.request({ op: "health" }),
          );
          const binding = z
            .object({ version: z.literal(1), home: operationScope })
            .safeParse(capabilities.saved_workflow_continuation_binding);
          const registry = z
            .object({
              version: z.literal(1),
              identity: z.uuid(),
              scope: operationScope,
            })
            .safeParse(capabilities.saved_workflow_definition_admission);
          if (
            !binding.success ||
            registry.data?.identity !== saved.registry.identity ||
            registry.data?.scope !== saved.registry.scope
          )
            throw new RunnerError(
              "Runner does not match this saved continuation registry and budget route.",
              "budget_owner_conflict",
            );
          const fingerprint = unpack(
            workflowSubmissionFingerprint,
            await selected.request({
              op: "workflow_continuation_fingerprint",
              ...request,
            }),
          );
          if (
            fingerprint.home !== binding.data.home ||
            fingerprint.submission_key !==
              `runner:continuation:${digest([id, registrationKey])}`
          )
            throw new RunnerError(
              "Runner fingerprinted another continuation.",
              "budget_owner_conflict",
            );
          saved.retainExecutable(fingerprint);
        }
        continuation = unpack(
          continuationSchema,
          await selected.request({ op: "continue", ...request }),
        );
      } catch (error) {
        if (
          definitionAdmissionError(error) ||
          error instanceof RunnerTransportError
        ) {
          continuation = await replay(
            error instanceof RunnerTransportError,
          ).catch((cause) => {
            if (
              error instanceof RunnerTransportError ||
              (cause instanceof RunnerError && cause.code === "request")
            )
              throw error;
            throw cause;
          });
        } else {
          throw error;
        }
        if (!continuation) throw error;
      }
    }
    if (
      continuation?.parent_id !== id ||
      (record.externalId !== null && continuation.id !== record.externalId) ||
      continuation.key !== registrationKey
    ) {
      throw new RunnerError(
        "Runner continuation does not match the recorded parent and key.",
        "owner_conflict",
      );
    }
    this.options.journal.bind(record, route, record.ownerKey, continuation.id);
    return {
      operationId: record.id,
      continuation: continuationControlView(continuation),
    };
  }

  async cancelContinuation(parentKey: string, id: string) {
    parse(jobId, id);
    const { record, id: parentId } = await this.accepted(parentKey);
    const route = this.selectedRoute(record);
    const registration = this.options.journal.lookupExternal(
      this.scope,
      `workflow-continuation:${record.id}`,
      { owner: record.owner, route: record.route },
      id,
    );
    let registrationKey: string;
    let request: OwnerRequest;
    if (
      registration &&
      registration.parentOperationId === record.id &&
      (await this.supportsContinuation(record, "workflow_bound_continuation"))
    ) {
      registrationKey = route.preserveSubmissionKeys
        ? registration.key
        : registration.ownerKey;
      request = {
        op: "cancel_bound_continuation",
        id,
        parent_id: parentId,
        submission_key: record.ownerKey,
        registration_key: registrationKey,
      };
    } else {
      // A foreign or legacy registration still needs a separately authorized parent lookup.
      const list = await this.readContinuations(record, parentId);
      const found = list.continuations.find((item) => item.id === id);
      if (!found)
        throw new RunnerError(
          "Unknown continuation for this parent.",
          "not_found",
        );
      registrationKey = found.key;
      request = { op: "cancel_continuation", id };
    }
    await this.authorizeControl(
      "cancel_continuation",
      parentKey,
      record.route,
      id,
      { id, parentId, registrationKey, submissionKey: record.ownerKey },
      { parent_job_id: parentId, continuation_id: id },
    );
    const receipt = unpack(
      continuationSchema,
      await route.request(request).catch((error: unknown) => {
        if (error instanceof RunnerError && error.code === "child_submitted")
          throw new RunnerError(
            "Cancel the linked child run through its own controls.",
            error.code,
          );
        throw error;
      }),
    );
    if (
      receipt.id !== id ||
      receipt.parent_id !== parentId ||
      receipt.key !== registrationKey ||
      receipt.state !== "cancelled" ||
      receipt.child_id !== null
    )
      throw new RunnerError(
        "Runner returned a different continuation cancellation.",
        "owner_conflict",
      );
    return continuationControlView(receipt);
  }

  async enableEdits(key: string, input: z.input<typeof workflowEditSchema>) {
    const args = parse(workflowEditSchema, input);
    return this.control(key, { op: "enable_edits", ...args });
  }

  private async supportsContinuation(
    record: OperationRecord,
    capability: "workflow_bound_continuation" | "workflow_continuation_read",
  ) {
    const { capabilities } = unpack(
      health,
      await this.route(record)({ op: "health" }),
    );
    return (
      z
        .array(z.number())
        .safeParse(capabilities[capability])
        .data?.includes(1) ?? false
    );
  }

  private async readContinuations(record: OperationRecord, id: string) {
    const list = unpack(
      continuationsSchema,
      await this.route(record)({ op: "continuations", id }),
    );
    if (list.continuations.some((item) => item.parent_id !== id)) {
      throw new RunnerError(
        "Runner returned continuations for a different job.",
        "owner_conflict",
      );
    }
    return list;
  }

  private async submission(input: WorkflowSubmission) {
    const { key, inputs, metadata, ...source } = parse(
      workflowSubmissionSchema,
      input,
    );
    if (
      Object.hasOwn(metadata, workflowSupervisionMetadata) ||
      Object.hasOwn(metadata, savedWorkflowMetadata) ||
      Object.hasOwn(metadata, savedContinuationMetadata) ||
      Object.hasOwn(metadata, compensationMetadata) ||
      Object.hasOwn(metadata, automationOriginMetadata)
    )
      throw new RunnerError(
        "Reserved workflow metadata is set by the workflow launch owner.",
        "request",
      );
    if ("reference" in source) {
      if (source.reference.scope !== this.scope) {
        throw new RunnerError(
          "The definition belongs to another scope.",
          "definition_scope",
        );
      }
      const definitions = this.options.definitions;
      if (!definitions) {
        throw new RunnerError(
          "Workflow definitions are unavailable.",
          "definition_unavailable",
        );
      }
      const resolved = await definitions.resolve(source.reference);
      if (digest(resolved.reference) !== digest(source.reference)) {
        throw new RunnerError(
          "The registry returned a different definition revision.",
          "definition_digest_mismatch",
        );
      }
      return {
        definition: resolved.reference,
        submission: {
          key,
          workflow: resolved.workflow,
          inputs,
          metadata: {
            ...metadata,
            "conductor.definition_ref": resolved.reference,
          },
        },
        checkRevisions: resolved.retirement
          ? () => {
              throw new RunnerError(
                "This workflow definition revision has been retired.",
                "definition_retired",
              );
            }
          : this.revisionCheck([resolved.reference]),
      };
    }
    if (Object.hasOwn(metadata, "conductor.definition_ref")) {
      throw new RunnerError(
        "Use a published reference to select a definition.",
        "request",
      );
    }
    if (
      source.workflow.schema === "aixand.workflow-composition-prepared/v1" ||
      source.workflow.schema === "aixand.workflow-composition-prepared/v2" ||
      source.workflow.schema === "aixand.workflow-composition-prepared/v3"
    ) {
      const root = z
        .object({ scope: operationScope })
        .safeParse(source.workflow.root);
      if (!root.success || root.data.scope !== this.scope) {
        throw new RunnerError(
          "The prepared composition belongs to another scope.",
          "definition_scope",
        );
      }
      const parsed = parse(
        z.object({
          root: definitionReferenceSchema,
          definitions: z.array(
            z.object({ reference: definitionReferenceSchema }),
          ),
        }),
        source.workflow,
      );
      const references = [
        parsed.root,
        ...parsed.definitions.map(({ reference }) => reference),
      ];
      if (references.some(({ scope }) => scope !== this.scope))
        throw new RunnerError(
          "A prepared definition belongs to another scope.",
          "definition_scope",
        );
      return {
        definition: parsed.root,
        submission: { key, workflow: source.workflow, inputs, metadata },
        checkRevisions: this.revisionCheck(references),
      };
    }
    return { submission: { key, workflow: source.workflow, inputs, metadata } };
  }

  private revisionCheck(references: readonly DefinitionReference[]) {
    const definitions = this.options.definitions;
    return async () => {
      if (!definitions)
        throw new RunnerError(
          "Connect the workflow definition registry before admitting a prepared composition.",
          "definition_unavailable",
        );
      if (definitions.assertActive) {
        await definitions.assertActive(references);
        return;
      }
      for (const reference of references) {
        const resolved = await definitions.resolve(reference);
        if (digest(resolved.reference) !== digest(reference))
          throw new RunnerError(
            "The registry returned a different definition revision.",
            "definition_digest_mismatch",
          );
        if (resolved.retirement)
          throw new RunnerError(
            "This workflow definition revision has been retired.",
            "definition_retired",
          );
      }
    };
  }

  private async control(key: string, request: OwnerRequest) {
    const { record, id } = await this.accepted(key);
    if (request.op === "release") {
      const recovery = await this.recoveryTarget(record, id);
      if (recovery) {
        const delegated = await this.authorizeRecovery(
          record,
          id,
          "release",
          key,
          request,
          recovery,
        );
        return planControlView(
          id,
          request,
          await this.route(record)(
            delegated ?? {
              ...request,
              id,
              expected_control_revision: recovery.revision,
            },
          ),
        );
      }
    }
    if (["hold", "release", "enable_edits", "amend"].includes(request.op)) {
      const operationKey = typeof request.key === "string" ? request.key : key;
      await this.authorizeControl(
        request.op,
        operationKey,
        record.route,
        id,
        request,
      );
      try {
        return planControlView(
          id,
          request,
          await this.route(record)({ ...request, id }),
        );
      } catch (error) {
        if (
          request.op === "amend" &&
          error instanceof RunnerError &&
          error.code === "step_locked"
        )
          throw new RunnerError(
            "A started step cannot be changed.",
            error.code,
          );
        throw error;
      }
    }
    return this.route(record)({ ...request, id });
  }

  private async recoveryTarget(record: OperationRecord, id: string) {
    const policy = this.options.jobBudget?.policy;
    const decisionId = this.options.journal.runAdmission(record)?.decisionId;
    if (!policy || !decisionId) return undefined;
    const run = await policy.inspectRun(decisionId);
    if (!run?.budget_recovery_required) return undefined;
    const recovery = await policy.checkBudgetRecovery(decisionId);
    if (!recovery.allowed)
      throw new RunnerError(
        "Sentinel blocked recovery under the existing job budget.",
        "budget_recovery_blocked",
        { reason: recovery.reason, decision_id: decisionId },
      );
    const { revision, delegated_recovery } = await this.readControlTarget(
      record,
      id,
    );
    return { revision, decisionId, delegated: delegated_recovery === true };
  }

  private async authorizeRecovery(
    record: OperationRecord,
    id: string,
    action: string,
    key: string,
    request: unknown,
    recovery: { revision: string; decisionId: string; delegated: boolean },
    target?: GovernedOperation["context"],
    intervention?: z.infer<typeof jobControl>,
  ) {
    const control = recovery.delegated
      ? (intervention ??
        parse(jobControl, {
          operation_id: digest([
            "workflow-recovery",
            id,
            action,
            recovery.revision,
          ]),
          job_id: id,
          submission_key: record.ownerKey,
          action,
          expected_attempt_id: null,
          expected_control_revision: recovery.revision,
        }))
      : undefined;
    const evidence = {
      ...target,
      run_decision_id: recovery.decisionId,
      expected_control_revision: recovery.revision,
    };
    const decision = await this.authorizeRetainedPolicy(
      record,
      {
        ...this.controlOperation(
          action,
          key,
          record.route,
          id,
          { request, evidence, ...(control && { control }) },
          evidence,
        ),
        parameters: {
          ...evidence,
          ...(control && { workflow_recovery_control: control }),
        },
      },
      "The retained workflow control requires its Sentinel policy route.",
      true,
    );
    if (!control) return undefined;
    if (!decision)
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Sentinel did not authorize the exact recovery control.",
      );
    return {
      op: "workflow_recovery_control",
      control,
      decision_id: decision,
      native: !intervention,
    };
  }

  private authorizeControl(
    operation: string,
    operationKey: string,
    route: string,
    target: string,
    intent: unknown,
    context?: GovernedOperation["context"],
  ) {
    const policy = this.options.policy;
    if (!policy) return undefined;
    const control = this.controlOperation(
      operation,
      operationKey,
      route,
      target,
      intent,
      context,
    );
    // Runner may ask for a second review after Conductor redeems its own.
    // Only retry these idempotent controls against the exact, still-live grant.
    if (operation === "cancel" || operation === "cancel_continuation")
      return policy.authorize(control, {
        recoverApproval: { revalidate: true },
      });
    return policy.authorize(control);
  }

  private controlOperation(
    operation: string,
    operationKey: string,
    route: string,
    target: string,
    intent: unknown,
    context?: GovernedOperation["context"],
  ): GovernedOperation {
    return {
      operation: `workflow.${operation}`,
      operationKey,
      scope: this.scope,
      route,
      target,
      intentDigest: digest([operation, target, intent]),
      context,
    };
  }

  private async startBudgetedRun(
    record: OperationRecord,
    operation: GovernedOperation,
    metering?: MeteringBinding,
  ) {
    const budget = this.options.jobBudget;
    if (!budget) throw new Error("No Sentinel workflow budget is configured.");
    for (let attempt = 0; attempt < 2; attempt++) {
      const decisionId = await this.reserveBudgetedRun(
        record,
        operation,
        budget.policy,
        budget.usageEstimate,
        metering,
      );
      const run = await budget.policy.inspectRun(decisionId);
      if (run?.status === "running") return run;
      if (run) {
        throw new SentinelPolicyError(
          "policy_denied",
          "The Sentinel workflow run has already settled.",
        );
      }
      if (
        await budget.policy.reportRun(
          decisionId,
          "started",
          1,
          budget.heartbeatSeconds,
        )
      ) {
        const started = await budget.policy.inspectRun(decisionId);
        if (started?.status === "running") return started;
        throw new SentinelPolicyError(
          "policy_unavailable",
          "Sentinel did not confirm the workflow run start.",
        );
      }
      if (await budget.policy.abandonRunAdmission(decisionId)) {
        this.options.journal.clearAbandonedRunAdmission(record, decisionId);
        const journal = this.options.journal;
        const key = digest(["job.run", operation.intentDigest]);
        const approval = journal.controlApproval(record, key);
        if (approval) journal.forgetControlApproval(record, key, approval);
      } else {
        const started = await budget.policy.inspectRun(decisionId);
        if (started?.status === "running") return started;
        break;
      }
    }
    throw new SentinelPolicyError(
      "policy_denied",
      "Sentinel did not accept the workflow run start.",
    );
  }

  private async budgetHandoff(
    record: OperationRecord,
    submission?: Job["submission"],
    savedRegistry?: { identity: string; scope: string },
  ): Promise<BudgetNegotiation | undefined> {
    const budget = this.options.jobBudget;
    const emergency =
      submission?.metadata[emergencyCapacityMetadata] !== undefined;
    if (!budget && !emergency) return undefined;
    const { capabilities } = unpack(
      health,
      await this.route(record)({ op: "health" }),
    );
    const protocol = z
      .array(z.number())
      .safeParse(capabilities.workflow_budget_ownership);
    const supportsHandoff = protocol.success && protocol.data.includes(1);
    const advertised = capabilities.workflow_root_budget;
    if (emergency) {
      const version = z
        .array(z.number())
        .safeParse(capabilities.workflow_emergency_capacity);
      if (
        !version.success ||
        !version.data.includes(1) ||
        !supportsHandoff ||
        (advertised === undefined &&
          (!budget ||
            capabilities.workflow_emergency_reporter !==
              budget.policy.enforcementIdentity))
      )
        throw new RunnerError(
          "Runner cannot verify emergency capacity for this workflow route.",
          "budget_owner_conflict",
        );
    }
    if (!budget) return undefined;
    const retained = this.options.journal.runAdmission(record);
    if (advertised === undefined) {
      if (retained?.runnerAuthority)
        throw new RunnerError(
          "The Runner route lost its root workflow budget contract.",
          "budget_owner_conflict",
        );
      if (!supportsHandoff) return undefined;
      if (
        !submission ||
        (retained && !retained.meteringBinding) ||
        !z
          .array(z.number())
          .parse(capabilities.workflow_budget_metering ?? [])
          .includes(1)
      ) {
        if (emergency)
          throw new RunnerError(
            "Emergency capacity requires Runner to prepare the exact workflow submission.",
            "budget_owner_conflict",
          );
        return { owner: "conductor" };
      }
      const binding = unpack(
        meteringBindingSchema,
        await this.route(record)({
          op: "prepare_workflow_budget_metering",
          submission,
        }),
      );
      if (binding.submission_key !== submission.key)
        throw new SentinelPolicyError(
          "policy_unavailable",
          "Runner prepared metering for a different submission.",
        );
      const recovery = z
        .string()
        .regex(/^[a-f0-9]{64}$/u)
        .safeParse(capabilities.workflow_budget_recovery);
      const chatDeadline = z
        .array(z.number())
        .safeParse(capabilities.workflow_budget_chat_deadline);
      const authority = budget.policy.enforcementIdentity;
      const dispatchGrant = z
        .array(z.number())
        .safeParse(capabilities.workflow_budget_dispatch_grant);
      return {
        owner: "conductor",
        binding,
        recoveryAuthority: recovery.data,
        dispatchAuthority:
          capabilities.workflow_budget_dispatch_reporter === authority
            ? authority
            : undefined,
        dispatchGrant: dispatchGrant.data?.includes(1),
        usageIncidentGrant: dispatchGrant.data?.includes(2),
        runIncidentGrant: dispatchGrant.data?.includes(3),
        delegatedRecoveryGrant: dispatchGrant.data?.includes(4),
        chatDeadline: chatDeadline.data?.includes(1),
      };
    }
    const contract = unpack(rootBudgetContract, advertised);
    const incidentProtocol = z
      .array(z.number())
      .safeParse(capabilities.workflow_root_incident_control);
    const deadlineProtocol = z
      .array(z.number())
      .safeParse(capabilities.workflow_deadline_incident_control);
    const usageProtocol = z
      .array(z.number())
      .safeParse(capabilities.workflow_usage_incident_control);
    if (
      !supportsHandoff ||
      contract.authority !== budget.policy.enforcementIdentity ||
      contract.scope !== this.runnerBudgetScope ||
      (budget.usageEstimate !== undefined &&
        digest(contract.usage_estimate) !== digest(budget.usageEstimate)) ||
      (budget.incidentAction &&
        !(incidentProtocol.success && incidentProtocol.data.includes(1))) ||
      (budget.incidentAction &&
        budget.incidentDeadlines &&
        !(deadlineProtocol.success && deadlineProtocol.data.includes(1))) ||
      (budget.incidentAction &&
        budget.incidentUsage &&
        !(usageProtocol.success && usageProtocol.data.includes(1))) ||
      (retained && retained.runnerAuthority !== contract.authority)
    )
      throw new RunnerError(
        "Runner's root budget contract does not match this workflow route's configured budget owner.",
        "budget_owner_conflict",
      );
    const savedProtocol = z
      .array(z.number())
      .safeParse(capabilities.saved_workflow_executable_binding);
    if (!savedRegistry || !savedProtocol.data?.includes(1))
      return { owner: "runner", contract };
    const registry = z
      .object({
        version: z.literal(1),
        identity: z.uuid(),
        scope: operationScope,
      })
      .safeParse(capabilities.saved_workflow_definition_admission);
    const home = operationScope.safeParse(
      capabilities.workflow_root_budget_home,
    );
    if (
      registry.data?.identity !== savedRegistry.identity ||
      registry.data?.scope !== savedRegistry.scope ||
      !home.success
    )
      throw new RunnerError(
        "Runner no longer matches the saved workflow registry and budget home.",
        "budget_owner_conflict",
      );
    return { owner: "runner", contract, savedExecutableHome: home.data };
  }

  private async reserveBudgetedRun(
    record: OperationRecord,
    operation: GovernedOperation,
    policy: SentinelPolicy,
    estimate?: UsageEstimate,
    metering?: MeteringBinding,
  ) {
    const journal = this.options.journal;
    const preparedBinding =
      metering === undefined ? undefined : JSON.stringify(metering);
    const admission =
      journal.runAdmission(record) ??
      journal.openRunAdmission(
        record,
        estimate === undefined
          ? undefined
          : usageEstimateSchema.parse(estimate),
        preparedBinding,
      );
    if (admission.runnerAuthority !== null)
      throw new RunnerError(
        "Runner owns this workflow budget.",
        "budget_owner_conflict",
      );
    if (admission.rejected) {
      throw new RunnerError(
        "Runner rejected admission for this submission key.",
        "cancelled",
      );
    }
    if (
      admission.meteringBinding !== null &&
      admission.meteringBinding !== preparedBinding
    )
      throw new SentinelPolicyError(
        "policy_unavailable",
        "The Runner metering binding changed before dispatch.",
      );
    let decisionId = admission.decisionId;
    if (!decisionId) {
      const approvalKey = digest(["job.run", operation.intentDigest]);
      const approvalId = journal.controlApproval(record, approvalKey);
      try {
        if (admission.queueTicket) {
          const queued = await policy.inspectJobQueue(admission.queueTicket);
          if (queued?.state === "admitted") {
            journal.bindRunDecision(record, admission.key, queued.decision_id);
            return queued.decision_id;
          }
          if (queued?.state === "expired" || queued?.state === "withdrawn")
            throw new SentinelPolicyError(
              "policy_denied",
              "The workflow is no longer waiting for budget capacity.",
              {
                schema_version: 1,
                effect: "DENY",
                reason: queued.reason ?? `budget_queue_${queued.state}`,
                approval_id: queued.reason ? approvalId : undefined,
              },
            );
        }
        const usageEstimate =
          admission.usageEstimate === null
            ? undefined
            : usageEstimateSchema.parse(JSON.parse(admission.usageEstimate));
        decisionId = await policy.reserveJob(
          {
            ...operation,
            usageEstimate,
            context: {
              ...operation.context,
              ...(admission.meteringBinding && metering
                ? { conductor_metering: metering }
                : {}),
            },
          },
          admission.key,
          operation.emergencyCapacity || admission.queueTicket || approvalId
            ? { approvalId }
            : undefined,
        );
      } catch (error) {
        if (error instanceof SentinelPolicyError && error.decision) {
          const ticket = error.decision.job_queue?.id;
          if (ticket)
            journal.rememberRunQueueTicket(record, admission.key, ticket);
          if (error.code === "policy_approval_required") {
            const review = error.decision.approval_id;
            if (review && review !== approvalId)
              journal.rememberControlApproval(
                record,
                approvalKey,
                review,
                approvalId,
              );
          } else if (error.decision.reason !== "budget_queue_waiting") {
            if (
              admission.queueTicket &&
              ["approval_expired", "approval_rejected"].includes(
                error.decision.reason,
              )
            )
              await policy.withdrawJobQueue(admission.queueTicket);
            journal.discardRunAdmission(record, admission.key, "open");
            if (
              approvalId &&
              [
                "approval_policy_changed",
                "approval_expired",
                "approval_not_found",
                "approval_already_redeemed",
              ].includes(error.decision.reason)
            )
              journal.forgetControlApproval(record, approvalKey, approvalId);
          }
        }
        throw error;
      }
      journal.bindRunDecision(record, admission.key, decisionId);
    }
    return decisionId;
  }

  private async wallDeadlineDue(
    budget: NonNullable<WorkflowControlOptions["jobBudget"]>,
    run: NonNullable<Awaited<ReturnType<SentinelPolicy["inspectRun"]>>>,
  ) {
    if (
      !budget.incidentDeadlines ||
      run.status !== "running" ||
      !run.wall_deadline_at
    )
      return false;
    const now = Date.now();
    const due = Date.parse(run.wall_deadline_at) <= now;
    if (
      (due && !budget.incidentAction) ||
      (!due &&
        !run.wall_warned_at &&
        run.wall_warning_at &&
        Date.parse(run.wall_warning_at) <= now)
    )
      await budget.policy.checkRunIncident(
        run.decision_id,
        "run_deadline_exceeded",
      );
    return due;
  }

  private async reportBudgetObservation(
    record: OperationRecord,
    job: Pick<Job, "id" | "state"> &
      Partial<
        Pick<
          Job,
          | "attempt_id"
          | "cancel_requested"
          | "usage_incident_guard"
          | "run_incident_guard"
        >
      >,
    reconcileIncident = false,
  ) {
    const budget = this.options.jobBudget;
    if (!budget) return;
    const admission = this.options.journal.runAdmission(record);
    if (!admission?.decisionId || admission.closed || job.state === "uncertain")
      return;
    // A slow Sentinel read or incident review cannot refresh this Runner sample.
    const observedAtMs = Date.now();
    const decisionId = admission.decisionId;
    const { incidentAction } = budget;
    const attemptId = job.attempt_id;
    const canIntervene =
      reconcileIncident &&
      incidentAction &&
      job.state === "running" &&
      attemptId &&
      !job.cancel_requested;
    if (admission.runnerAuthority) {
      if (admission.runnerAuthority !== budget.policy.enforcementIdentity)
        throw new RunnerError(
          "The Runner workflow budget belongs to a different Sentinel authority.",
          "budget_owner_conflict",
        );
      if (!canIntervene && !(reconcileIncident && budget.incidentDeadlines))
        return;
    }
    const run = await budget.policy.inspectRun(decisionId);
    if (!run)
      throw new SentinelPolicyError(
        "policy_unavailable",
        "The Sentinel workflow run could not be observed.",
      );
    const deadlineDue =
      reconcileIncident && (await this.wallDeadlineDue(budget, run));
    if (admission.runnerAuthority) {
      if (
        canIntervene &&
        run.status === "running" &&
        (deadlineDue ||
          budget.incidentUsage ||
          Date.parse(run.deadline_at) <= Date.now())
      )
        await this.respondToDueRunIncidents(
          record,
          job.id,
          attemptId,
          budget.policy,
          incidentAction,
          decisionId,
          deadlineDue,
          Date.parse(run.deadline_at) <= Date.now(),
          budget.incidentUsage,
          { submissionKey: record.ownerKey },
        );
      return;
    }
    if (run.status !== "running") {
      this.options.journal.closeRunAdmission(record, decisionId);
      return;
    }
    const terminal = terminalRunEvent(job.state);
    const heartbeatDue =
      Date.parse(run.deadline_at) - Date.now() <= budget.heartbeatSeconds * 500;
    if (
      !terminal &&
      canIntervene &&
      (await this.respondToDueRunIncidents(
        record,
        job.id,
        attemptId,
        budget.policy,
        incidentAction,
        decisionId,
        deadlineDue,
        heartbeatDue,
        budget.incidentUsage,
        undefined,
        job.run_incident_guard
          ? "all"
          : job.usage_incident_guard
            ? "usage"
            : undefined,
      ))
    )
      return;
    if (!terminal && !heartbeatDue) return;
    const accepted = await budget.policy.reportRun(
      decisionId,
      terminal ?? "heartbeat",
      run.last_sequence + 1,
      undefined,
      !terminal && run.heartbeat_time_required ? observedAtMs : undefined,
    );
    if (terminal && accepted)
      this.options.journal.closeRunAdmission(record, decisionId);
  }

  private async respondToDueRunIncidents(
    record: OperationRecord,
    jobId: string,
    attemptId: string,
    policy: SentinelPolicy,
    action: "hold" | "cancel",
    decisionId: string,
    deadlineDue: boolean,
    heartbeatDue: boolean,
    includeUsage?: boolean,
    runner?: { submissionKey: string; budgetOperation?: "runner.child.run" },
    incidentGuard?: "all" | "usage",
  ) {
    const kinds: RunIncidentKind[] = [];
    if (deadlineDue) kinds.push("run_deadline_exceeded");
    if (includeUsage) kinds.push("run_usage_exceeded");
    if (heartbeatDue) kinds.push("heartbeat_missing");
    for (const kind of kinds) {
      const result = await this.respondToRunIncident(
        record,
        jobId,
        attemptId,
        policy,
        action,
        decisionId,
        kind,
        runner,
        incidentGuard === "all" ||
          (incidentGuard === "usage" && kind === "run_usage_exceeded"),
      );
      if (result === "applied") return false;
      if (kind === "heartbeat_missing" && result === "pending") return true;
    }
    return false;
  }

  private async respondToRunIncident(
    record: OperationRecord,
    jobId: string,
    attemptId: string,
    policy: SentinelPolicy,
    action: "hold" | "cancel",
    runDecisionId: string,
    kind: RunIncidentKind,
    runner?: { submissionKey: string; budgetOperation?: "runner.child.run" },
    incidentGuard = false,
  ) {
    const incident = await policy.checkRunIncident(runDecisionId, kind);
    if (!incident?.review_requested_at) return;
    const journal = this.options.journal;
    const retained = journal.openIncidentControl(
      record,
      incident.id,
      action,
      attemptId,
    );
    if (retained.attemptId !== attemptId || retained.action !== action) return;
    const control = parse(jobControl, {
      operation_id: digest(["incident-control", record.id, incident.id]),
      job_id: jobId,
      submission_key: runner?.submissionKey ?? record.ownerKey,
      action,
      expected_attempt_id: attemptId,
    });
    const receipt = await this.ownerControl(record, control, false);
    if (receipt) return receipt.error ? undefined : "applied";

    const heartbeat = kind === "heartbeat_missing";
    const incidentOperation =
      kind === "run_usage_exceeded"
        ? "usage"
        : heartbeat
          ? "incident"
          : "deadline";
    const revalidate = Boolean(runner) || incidentGuard || !heartbeat;
    if (!retained.decisionId || revalidate) {
      const evidence = {
        incident_id: incident.id,
        incident_kind: incident.kind,
        run_decision_id: runDecisionId,
        ...(heartbeat
          ? {
              heartbeat_deadline: incident.deadline_at,
              last_heartbeat_sequence: incident.last_sequence,
            }
          : kind === "run_usage_exceeded" && incident.usage
            ? { usage: incident.usage, usage_detected_at: incident.deadline_at }
            : { wall_deadline_at: incident.deadline_at }),
        review_requested_at: incident.review_requested_at,
        expected_attempt_id: attemptId,
        ...(runner ? { budget_owner: "runner" } : {}),
        ...(runner?.budgetOperation
          ? { budget_operation: runner.budgetOperation }
          : {}),
      };
      const operation = {
        ...this.controlOperation(
          `${incidentOperation}_${action}`,
          control.operation_id,
          record.route,
          jobId,
          { control, evidence },
          evidence,
        ),
        parameters: evidence,
      };
      try {
        const decisionId = await policy.authorize(operation, {
          recoverApproval: {
            approvalId: journal.controlApproval(record, operation.intentDigest),
            ...(revalidate ? { revalidate: true } : {}),
          },
        });
        if (!decisionId) return;
        if (!retained.decisionId)
          journal.recordIncidentDecision(record, incident.id, decisionId);
      } catch (error) {
        if (!(error instanceof SentinelPolicyError)) throw error;
        if (error.code === "policy_denied") return;
        if (error.code !== "policy_approval_required") throw error;
        if (error.decision?.decision_id && error.decision.approval_id)
          journal.rememberControlApproval(
            record,
            operation.intentDigest,
            error.decision.approval_id,
          );
        return "pending";
      }
    }

    const current = await policy.checkRunIncident(runDecisionId, kind);
    if (
      current?.id !== incident.id ||
      (heartbeat && current.last_sequence !== incident.last_sequence)
    )
      return;
    const ownerIncident: RunnerIncident | undefined =
      runner || incidentGuard
        ? {
            id: incident.id,
            decision_id: runDecisionId,
            ...(kind === "heartbeat_missing"
              ? { last_sequence: incident.last_sequence }
              : { kind }),
          }
        : undefined;
    try {
      const applied = await this.ownerControl(
        record,
        control,
        true,
        ownerIncident,
      );
      if (!applied)
        throw new RunnerError(
          "Runner returned no incident control receipt.",
          "owner_conflict",
        );
      return applied.error ? undefined : "applied";
    } catch (error) {
      if (
        ownerIncident &&
        error instanceof RunnerError &&
        error.code === "stale_incident"
      )
        return;
      throw error;
    }
  }

  private async sealUnsubmitted(record: OperationRecord) {
    const { sealed } = unpack(
      z.object({ sealed: z.boolean() }),
      await this.route(record)({
        op: "seal_unsubmitted",
        key: record.ownerKey,
      }),
    );
    return sealed;
  }

  private async reportUnsubmitted(record: OperationRecord, sealed = false) {
    const budget = this.options.jobBudget;
    if (!budget) return false;
    const journal = this.options.journal;
    const admission = journal.runAdmission(record);
    if (
      !admission ||
      admission.closed ||
      record.externalId !== null ||
      (!sealed && !admission.rejected && !record.cancellationRequested)
    )
      return false;
    if (!sealed && !(await this.sealUnsubmitted(record))) return false;
    if (admission.runnerAuthority !== null) {
      if (admission.decisionId) return false;
      journal.observeRunnerRun(record, admission.runnerAuthority, null, true);
      return true;
    }
    journal.rejectRunAdmission(record);
    const receipt = await budget.policy.closeWorkflowAdmission(admission.key);
    if (!receipt) return false;
    const ticket = receipt.queue_ticket ?? admission.queueTicket;
    let decisionId = receipt.decision_id ?? admission.decisionId;
    if (!decisionId && ticket) {
      journal.rememberRunQueueTicket(record, admission.key, ticket);
      // An older Sentinel closes the evaluation key and delegates ticket withdrawal to the caller.
      const queue = await budget.policy.withdrawJobQueue(ticket);
      if (queue?.state === "admitted") decisionId = queue.decision_id;
    }
    if (!decisionId)
      return journal.closeUnreservedRunAdmission(record, admission.key);
    journal.bindRunDecision(record, admission.key, decisionId);
    const run = await budget.policy.inspectRun(decisionId);
    if (!run && !(await budget.policy.abandonRunAdmission(decisionId)))
      return false;
    if (
      run?.status === "running" &&
      !(await budget.policy.reportRun(
        decisionId,
        "failed",
        run.last_sequence + 1,
      ))
    )
      return false;
    this.options.journal.closeRunAdmission(record, decisionId);
    return true;
  }

  private currentOwner(key?: string) {
    return {
      owner,
      route: this.options.route.id,
      ownerKey: this.options.route.preserveSubmissionKeys ? key : undefined,
    };
  }

  private route(record: OperationRecord) {
    return this.selectedRoute(record).request;
  }

  private selectedRoute(record: OperationRecord) {
    const route =
      record.route === this.options.route.id
        ? this.options.route
        : this.options.retainedRoute?.(record.route);
    const incidentWatch =
      record.owner === runnerIncidentWatchKind &&
      record.kind === runnerIncidentWatchKind;
    if (
      (!incidentWatch && record.owner !== owner) ||
      route?.id !== record.route
    ) {
      throw new RunnerError(
        "The recorded Runner route is unavailable.",
        "runner_route_unavailable",
      );
    }
    return route;
  }

  private identity(key: string): OperationIdentity {
    return { scope: this.scope, kind, key: parse(operationKey, key) };
  }

  private async trackRetainedRunnerBudget(record: OperationRecord, job: Job) {
    if (
      !job.root_budget ||
      !this.options.jobBudget ||
      this.options.journal.runAdmission(record)
    )
      return;
    const handoff = await this.budgetHandoff(record);
    if (handoff?.owner !== "runner")
      throw new RunnerError(
        "The Runner route lost its root workflow budget contract.",
        "budget_owner_conflict",
      );
    this.options.journal.trackRunnerRun(record, handoff.contract.authority);
  }

  private bind(
    record: OperationRecord,
    job: JobControlResult,
    expectBudgetReceipt = true,
  ) {
    const binding =
      job.submission === null
        ? job.submission_binding
        : { key: job.submission.key, digest: submissionDigest(job.submission) };
    if (binding.key !== record.ownerKey || binding.digest !== record.digest) {
      throw new RunnerError(
        "Runner job does not match the recorded submission.",
        "owner_conflict",
      );
    }
    const journal = this.options.journal;
    const admission = journal.runAdmission(record);
    if (
      admission?.meteringBinding &&
      (expectBudgetReceipt || job.conductor_metering)
    ) {
      const binding = meteringBindingSchema.parse(
        JSON.parse(admission.meteringBinding),
      );
      const receipt = job.conductor_metering;
      if (
        !receipt ||
        receipt.home !== binding.home ||
        receipt.submission_digest !== binding.submission_digest ||
        receipt.decision_id !== admission.decisionId
      )
        throw new RunnerError(
          "Runner job does not match the retained Conductor metering decision.",
          "owner_conflict",
        );
    }
    const bound = this.options.journal.bind(
      record,
      { owner: record.owner, route: record.route },
      record.ownerKey,
      job.id,
    );
    if (admission?.runnerAuthority === null && job.root_budget)
      throw new RunnerError(
        "The workflow is bound to a Conductor budget and a Runner budget.",
        "budget_owner_conflict",
      );
    if (admission?.runnerAuthority && expectBudgetReceipt && !job.root_budget)
      throw new RunnerError(
        "Runner lost its workflow budget receipt.",
        "owner_conflict",
      );
    if (admission?.runnerAuthority && job.root_budget) {
      journal.observeRunnerRun(
        bound,
        admission.runnerAuthority,
        job.root_budget.decision_id,
        job.root_budget.state === "closed",
      );
    }
    let runDecisionId = job.root_budget?.decision_id ?? admission?.decisionId;
    if (!runDecisionId && admission?.runnerAuthority) {
      const watch = journal.lookupExternal(
        bound.scope,
        runnerIncidentWatchKind,
        { owner: runnerIncidentWatchKind, route: bound.route },
        job.id,
      );
      const retained = watch && journal.runAdmission(watch);
      if (retained?.runnerAuthority === admission.runnerAuthority)
        runDecisionId = retained.decisionId ?? undefined;
    }
    return { ...reference(bound), ...(runDecisionId ? { runDecisionId } : {}) };
  }

  private async observe(record: OperationRecord, requireBudgetReport = false) {
    const raw = await this.route(record)({
      op: "lookup",
      key: record.ownerKey,
    });
    const job = unpack(jobSchema.nullable(), raw);
    if (!job && record.externalId !== null) {
      throw new RunnerError(
        "The Runner route lost a bound job.",
        "owner_conflict",
      );
    }
    if (job) await this.trackRetainedRunnerBudget(record, job);
    const jobReference = job ? this.bind(record, job) : reference(record);
    if (job && this.options.jobBudget) {
      try {
        await this.reportBudgetObservation(record, job, requireBudgetReport);
      } catch (error) {
        if (requireBudgetReport) throw error;
      }
    }
    const current = this.options.journal.lookup(record);
    return {
      reference: jobReference,
      job,
      cancellationRequested: current?.cancellationRequested ?? false,
    };
  }

  private async accepted(key: string) {
    const record = this.options.journal.lookup(this.identity(key));
    if (!record)
      throw new RunnerError("No operation has that key.", "not_found");
    const id =
      record.externalId ?? (await this.observe(record)).reference.jobId;
    if (!id)
      throw new RunnerError(
        "Runner has not accepted that operation.",
        "not_found",
      );
    return { record: { ...record, externalId: id }, id };
  }
}
