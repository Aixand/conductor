import type { localWorkManager } from "@conductor/manager-suite/work-manager";
import { operationKey } from "@conductor/operations";
import { z } from "zod";
import { type WorkExecutionReference, workTargetSchema } from "./contracts.js";
import type { RunIncident, RunMandate } from "./supervision-commands.js";

const id = z.uuid();
const version = z.int().positive();
const profileId = z.string().regex(/^[a-zA-Z0-9][a-zA-Z0-9_.:-]{0,127}$/u);
const digest = z.string().regex(/^[a-f0-9]{64}$/u);
const timestamp = z.iso.datetime({ offset: true });
const cap = z.int().positive().safe();
const limitFields = {
  maxItems: version.max(5000).default(500),
  maxMinutes: version.max(43_200).default(120),
  maxRetries: z.int().min(0).max(20).default(0),
  maxTokens: cap.optional(),
  maxCostMicros: cap.optional(),
};
export const planLimitsSchema = z.strictObject({
  ...limitFields,
  maxMemberCostMicros: cap.optional(),
  maxMemberTokens: cap.optional(),
  concurrency: version.max(16).default(1),
  stopOnFailure: z.boolean().default(false),
});
const write = { operationKey, bindingRevision: version };
const ref = { runPlanId: id, planRevision: version, planDigest: digest };
export const planPreviewSchema = z
  .strictObject({
    ...write,
    runPlanId: id.optional(),
    planRevision: version.optional(),
    mode: z.enum([
      "manual",
      "assisted",
      "automatic",
      "supervised",
      "continuous",
    ]),
    source: z.strictObject({
      kind: z.enum([
        "task",
        "selection",
        "parent",
        "project",
        "backlog",
        "milestone",
        "recurring",
      ]),
      workItemIds: z.array(id).max(5000).optional(),
      rootId: id.optional(),
      collectionId: id.optional(),
      includeParent: z.boolean().default(false),
    }),
    targetId: profileId.optional(),
    targetIds: z.record(id, profileId).optional(),
    supervisorId: profileId.optional(),
    expiresAt: timestamp.optional(),
    limits: planLimitsSchema.prefault({}),
    schedule: z
      .strictObject({
        ...limitFields,
        cadenceMinutes: version.max(43_200),
        maxBatches: version.max(1000),
        maxFailures: version.max(1000),
        expiresAt: timestamp,
      })
      .optional(),
  })
  .refine(
    (x) =>
      !!x.runPlanId === !!x.planRevision &&
      (x.mode === "continuous") === !!x.schedule &&
      (x.mode === "supervised") === !!x.supervisorId,
    "Use a matching plan revision, schedule and supervision profile.",
  );
export const planApproveSchema = z.strictObject({ ...write, ...ref });
export const planStartSchema = planApproveSchema.extend({
  release: z.array(id).min(1).max(5000).optional(),
});
export const planGetSchema = z.strictObject({
  runPlanId: id,
  planRevision: version.optional(),
});
export const runControlSchema = z.strictObject({
  ...write,
  runId: id,
  expectedVersion: version,
  workItemId: id.optional(),
  release: z.array(id).min(1).max(5000).optional(),
  reason: z.string().trim().min(1).max(1000).optional(),
  ...{
    runPlanId: id.optional(),
    planRevision: version.optional(),
    planDigest: digest.optional(),
  },
});
export const pageFields = {
  cursor: z.string().max(512).optional(),
  limit: version.max(100).default(50),
};
export const runQuerySchema = z.strictObject({
  ...pageFields,
  workItemId: id.optional(),
});
export const runGetSchema = z.strictObject({
  runId: id,
  after: z.int().nonnegative().optional(),
});
export const attemptGetSchema = z.strictObject({ runId: id, attemptId: id });
export const planActions = {
  "plans.preview": planPreviewSchema,
  "plans.approve": planApproveSchema,
  "plans.start": planStartSchema,
  "plans.get": planGetSchema,
  "plans.query": runQuerySchema,
  "runs.get": runGetSchema,
  "runs.query": runQuerySchema,
  "runs.pause": runControlSchema,
  "runs.resume": runControlSchema,
  "runs.cancel": runControlSchema,
  "runs.retry": runControlSchema,
  "runs.reconcile": runControlSchema,
  "attempts.get": attemptGetSchema,
} as const;

export const repositoryProfileSchema = z.strictObject({
  repositoryId: profileId,
  directory: z.string().min(1),
  targetRef: z.string().regex(/^refs\/heads\/[a-zA-Z0-9][a-zA-Z0-9_./-]*$/u),
  profiles: z.record(
    profileId,
    z.strictObject({
      executable: z.string().min(1),
      args: z.array(z.string().max(4096)).max(128),
      timeoutMs: version.max(3_600_000),
      costMicros: cap.optional(),
    }),
  ),
  runtimeIsolation: z.boolean().optional(),
});
export const planTargetSchema = z.strictObject({
  target: workTargetSchema,
  worker: z
    .strictObject({
      principalId: id,
      revision: version,
      role: z.enum(["worker", "planner", "reviewer", "supervisor"]),
      isolated: z.literal(true),
      tools: z.array(profileId).min(1).max(20),
      relatedIds: z.array(id).max(100).optional(),
      references: z.array(z.string().max(1024)).max(50).optional(),
      exclusions: z.array(z.string().max(1024)).max(32).optional(),
      resultId: id.optional(),
      evidenceIds: z.array(id).max(100).optional(),
    })
    .refine((v) => v.role !== "reviewer" || !!v.resultId)
    .optional(),

  code: z.boolean().optional(),
  allowedPaths: z.array(z.string().min(1).max(1024)).min(1).max(200).optional(),
  testProfiles: z.array(profileId).max(20).optional(),
  integration: z.boolean().optional(),
  independentReview: z.boolean().optional(),
  workflowWorkspaceInput: profileId.optional(),
  provider: profileId.optional(),
  payer: profileId.optional(),
  maxConcurrency: version.max(16).optional(),
  basePolicy: z.enum(["pinned", "integrated"]).optional(),
  requiredTools: z.array(profileId).max(32).optional(),
  availableTools: z.array(profileId).max(32).optional(),
  forecastMicros: cap.optional(),
  forecastTokens: cap.optional(),
});
export const planTargetsSchema = z.record(profileId, planTargetSchema);
export type PlanTarget = z.output<typeof planTargetSchema>;
export type RepositoryProfile = z.output<typeof repositoryProfileSchema>;
export type PlanRequest = z.output<typeof planPreviewSchema>;
export type PlanItem = {
  workItemId: string;
  parentId: string | null;
  version: number;
  priorityRank: number;
  plannedStartAt?: string | null;
  disposition: string;
  maturity?: string;
  origin?: string;
  statusCategory?: string;
  restrictedPrerequisites?: boolean;
  assignments: {
    id: string;
    version: number;
    actorId: string;
    role: string;
    active: boolean;
  }[];
  collectionIds?: string[];
};
export type WorkBinding = {
  bindingId: string;
  bindingRevision: number;
  workspaceId: string;
  rootWorkItemId: string;
  conductorScope: string;
  sentinelProjectId: string;
  repositoryId: string | null;
};
export type DecisionFacts = Record<string, string | number | boolean>;
export type Authorize = (
  operation: string,
  facts: DecisionFacts,
) => Promise<string>;
export type RunBudget = {
  lane?: "monitor" | "test";
  testProfileId?: string;
  test?: {
    profileId: string;
    receiptId: string;
    decisionId: string;
    costMicros: number;
  };
  targetId: string;
  forecastMicros?: number;
  forecastTokens?: number;
  receiptId?: string;
  runId: string;
  runPlanId: string;
  planDigest: string;
  requestKey: string;
  workItemId: string;
  limits: PlanRequest["limits"];
  schedule?: PlanRequest["schedule"];
  generation: number;
};
export type CoordinatorOptions = {
  workspace?: string;
  directory: string;
  binding: WorkBinding;
  principal: string;
  owner: ReturnType<typeof localWorkManager>;
  authorize: Authorize;
  isActive: () => boolean;
  query: (input: {
    cursor?: string;
    limit: number;
  }) => Promise<{ items: PlanItem[]; nextCursor?: string | null }>;
  targets: Record<string, PlanTarget>;
  repository?: RepositoryProfile;
  recoverBudget?: (input: RunBudget) => Promise<{
    receiptId: string;
    state: "held" | "released" | "settled" | "absent";
  }>;
  budget?: (
    action: "reserve" | "check" | "release" | "settle",
    input: RunBudget & { reference?: WorkExecutionReference },
  ) => Promise<{ receiptId: string; costMicros?: number; tokens?: number }>;
  evidence?: (
    input: {
      operationKey: string;
      workItemId: string;
      resultId: string;
      attemptId: string;
      definitionRevision: number;
      criteria: { id: string; revision: number }[];
      artifacts: { id: string; digest: string; passed: boolean }[];
    },
    guard?: () => Promise<void>,
  ) => Promise<{ evidenceIds: string[] }>;
  onAttempt?: (input: {
    terminal: boolean;
    active: () => boolean;
    ownerOperationId?: string;
    targetDigest: string;
    toolManifest?: string;
    mode: PlanRequest["mode"];

    expectedVersion: number;
    runId: string;
    attemptId: string;
    requestKey: string;
    workItemId: string;
    definitionRevision: number;
    assignmentId?: string;
    assignmentVersion?: number;
    actorId?: string;
    expiresAt: string;
    targetId: string;
    reference?: WorkExecutionReference;
  }) => Promise<void>;
};
export type PlanMember = {
  workItemId: string;
  title: string;
  version: number;
  definitionRevision: number;
  priority: number;
  origin?: string;
  targetId: string;
  targetKind: PlanTarget["target"]["kind"];
  targetDigest: string;
  assignmentId?: string;
  assignmentVersion?: number;
  actorId?: string;
  prerequisites: string[];
  criteria: { id: string; revision: number; required: boolean }[];
  definition?: {
    title: string;
    version: number;
    definitionRevision: number;
    references: string[];
    prerequisites: string[];
    description: string;
    intent: string | null;
    expectedOutcome: string | null;
    exclusions: string[];
    criteria: {
      id: string;
      revision: number;
      title: string;
      description: string;
      required: boolean;
    }[];
  };
  contextDigest: string;
  ready: boolean;
  waitReason?: string;
  plannedStartAt?: string | null;
  repositoryId?: string;
  baseCommit?: string;
  targetRef?: string;
  repositoryDigest?: string;
  allowedPaths?: string[];
  testProfiles?: string[];
  integration?: boolean;
  independentReview?: boolean;
  provider?: string;
  payer?: string;
  forecastMicros?: number;
  forecastTokens?: number;
  availableTools?: string[];
  missingTools?: string[];
  reportOnly?: boolean;
  toolManifest?: string;
  workerRole?: string;
};
export type WorkRunPlan = WorkBinding &
  Omit<PlanRequest, "operationKey" | "planRevision" | "runPlanId"> & {
    schema: 1;
    runPlanId: string;
    planRevision: number;
    planDigest: string;
    requester: string;
    ownerRoute: string;
    state: "draft" | "awaiting_approval" | "ready";
    members: PlanMember[];
    supervisorDigest?: string;
    excluded: { workItemId?: string; reason: string }[];
    diagnostics: string[];
    expiresAt: string;
    decisionId?: string;
  };
export type CheckoutView = {
  leaseId: string;
  generation: number;
  branch: string;
  head: string;
  baseCommit: string;
  repositoryId: string;
  state: string;
  changeDigest?: string;
};
export type MemberExecution = PlanMember & {
  state:
    | "queued"
    | "admitting"
    | "executing"
    | "waiting"
    | "review"
    | "completed"
    | "failed"
    | "cancelled";
  generation: number;
  requestKey: string;
  released: boolean;
  attemptId?: string;
  executionState?: string;
  planPin?: { runPlanId: string; planRevision: number; planDigest: string };
  evidenceDigest?: string;
  testEvidence?: Record<string, string>;
  testCostMicros?: number;
  testHolds?: number;
  testReceiptIds?: string[];
  completionIntent?: {
    decisionKey: string;
    expectedVersion: number;
    acceptanceId: string;
  };
  changedPaths?: string[];
  nativeRoute?: string;
  verificationDigest?: string;
  controlGeneration?: number;
  dispatched?: boolean;
  resultId?: string;
  verification?: string;
  acceptanceId?: string;
  acceptanceState?: string;
  reviewerId?: string;
  reviewId?: string;
  integratedCommit?: string;
  checkout?: CheckoutView;
  reference?: WorkExecutionReference;
  decisionId?: string;
  budgetReceipt?: string;
  budgetState?: "reserving" | "held" | "released" | "settled";
  costMicros?: number;
  tokens?: number;
  control?: {
    action: "pause" | "resume" | "cancel";
    state: string;
    key: string;
  };
  progressId?: string;
  evidenceIds?: string[];
  completionId?: string;
  ownerSettled?: boolean;
  retryAfter?: number;
  meterPendingSince?: number;
  closed?: boolean;
  links?: {
    chat?: string;
    terminal?: string;
    workflow?: string;
    supervisor?: string;
  };
};
export type WorkRun = WorkBinding & {
  runId: string;
  runPlanId: string;
  planRevision: number;
  planDigest: string;
  requester: string;
  version: number;
  mode: PlanRequest["mode"];
  limits: PlanRequest["limits"];
  startedAt: string;
  expiresAt: string;
  state:
    | "running"
    | "waiting"
    | "paused"
    | "stopping"
    | "completed"
    | "partial"
    | "failed"
    | "cancelled"
    | "expired";
  stopReason?: "expired" | "cancelled" | "failed";
  members: MemberExecution[];
  history: MemberExecution[];
  startKey: string;
  decisionId: string;
  occurrence?: number;
  scheduleId?: string;
  mandates?: RunMandate[];
  incidents?: RunIncident[];
  monitorState?: string;
  reviewId?: string;
  monitorControl?: string;
  monitorStopped?: boolean;
  monitorId?: string;
  waitReason?: string;
  stopGeneration: number;
};
