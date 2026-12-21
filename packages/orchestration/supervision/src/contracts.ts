import { timerTiming } from "@conductor/automation";
import { startConversationSchema } from "@conductor/conversation";
import {
  workReassignmentSelection,
  workVerificationTargetSchema,
} from "@conductor/manager-suite/work-manager";
import { operationKey } from "@conductor/operations";
import { jobControlAction, runnerJsonObject } from "@conductor/runner";
import {
  definitionReferenceSchema,
  savedWorkflowReference,
  saveWorkflowTemplate,
} from "@conductor/workflow-definitions";
import { z } from "zod";

export const id = z.string().min(1).max(256);
const instruction = z.string().trim().min(1).max(32_000);
const limitFields = {
  maxEvaluations: z.int().min(1).max(10_000),
  maxActionsPerEvaluation: z.int().min(1).max(200),
  maxTimerWakesPerHour: z.int().min(0).max(10_000),
  maxOperatorWakesPerHour: z.int().min(1).max(10_000),
  deadline: z.int().nonnegative(),
};
export const limitsSchema = z.strictObject({
  maxEvaluations: limitFields.maxEvaluations.default(100),
  maxActionsPerEvaluation: limitFields.maxActionsPerEvaluation.default(30),
  maxTimerWakesPerHour: limitFields.maxTimerWakesPerHour.optional(),
  maxOperatorWakesPerHour: limitFields.maxOperatorWakesPerHour.optional(),
  deadline: limitFields.deadline.optional(),
});
export const exactTurn = z.strictObject({
  kind: z.literal("conversation_turn"),
  conversationId: id,
  turnId: id,
});
const queueMode = z.enum(["after_turn", "next_tool_completion"]);
export const delegationTarget = z.strictObject({
  assignmentId: id,
  attemptId: id,
  ownerConversationId: id.optional(),
  ownerRoute: id.optional(),
});
const workflowVerification = z.strictObject({
  key: operationKey,
  jobId: id,
});
export const workVerificationSelection = workVerificationTargetSchema.omit({
  owner: true,
});
export const watchSchema = z.discriminatedUnion("kind", [
  exactTurn,
  z.strictObject({
    kind: z.literal("conversation_history"),
    conversationId: id,
    includeExisting: z.boolean().default(false),
    replayLimit: z.int().positive().optional(),
  }),
  z.strictObject({ kind: z.literal("conversation_receipt"), operationId: id }),
  z.strictObject({
    kind: z.literal("conversation_queue"),
    conversationId: id,
    queueId: id,
    targetTurnId: id,
    mode: queueMode,
  }),
  workflowVerification.extend({
    kind: z.literal("workflow_job"),
    afterSequence: z.int().positive().optional(),
  }),
  workVerificationTargetSchema.extend({ kind: z.literal("work_verification") }),
  delegationTarget.extend({ kind: z.literal("delegated_report") }),
  z.strictObject({
    kind: z.literal("carrier_inbox"),
    mailbox: id.max(100),
    includeExisting: z.boolean().default(false),
    replayLimit: z.int().positive().optional(),
  }),
  timerTiming.safeExtend({ kind: z.literal("timer") }),
]);
const supervisorLaunch = startConversationSchema.omit({ operationId: true });
export const assignmentSchema = z.strictObject({
  kind: z.enum(["group", "project"]),
  id,
});
export const nestingSchema = z.strictObject({
  maxDepth: z.int().min(1).max(3),
  maxChildren: z.int().min(1).max(16),
});
export const humanEscalationTarget = z.strictObject({
  dataset: id,
  mailbox: id.max(100),
  recipient: id,
});
export const workAssignmentScope = workReassignmentSelection.extend({
  owner: id,
});
export { workReassignmentSelection };
export const workflowGrant = z.strictObject({
  reference: z.union([savedWorkflowReference, definitionReferenceSchema]),
  title: z.string().min(1).max(120),
  projectId: z.uuid().nullable(),
  runnerRoute: id,
  allowRevision: z.literal(true).optional(),
});
const savedWorkflowSelection = z.strictObject({
  workflowId: z.uuid(),
  revision: z.int().positive(),
});
const publishedWorkflowSelection = z.strictObject({
  reference: definitionReferenceSchema,
});
const workflowGrantSelection = z.union([
  savedWorkflowSelection,
  publishedWorkflowSelection,
]);
export type WorkflowGrantSelection = z.infer<typeof workflowGrantSelection>;
export const mandateSchema = z.strictObject({
  title: z.string().trim().min(1).max(120),
  instruction,
  completionCriteria: z.string().trim().max(4_000).default(""),
  supervisor: z.union([
    z.strictObject({ conversationId: id, launch: supervisorLaunch.optional() }),
    z.strictObject({
      launch: supervisorLaunch,
    }),
  ]),
  watches: z.array(watchSchema).max(64).default([]),
  workflowVerification: workflowVerification.optional(),
  workVerification: workVerificationTargetSchema.optional(),
  evaluateOnCreate: z.boolean().optional(),
  followUpTargets: z.array(id).max(64).default([]),
  assignment: assignmentSchema.optional(),
  nesting: nestingSchema.optional(),
  allowSteering: z.boolean().optional(),
  delegationActions: z
    .array(z.enum(["assign", "cancel", "reassign"]))
    .max(3)
    .optional(),
  workflowActions: z.array(jobControlAction).max(4).optional(),
  workflowGrants: z.array(workflowGrant).max(16).optional(),
  workAssignments: z.array(workAssignmentScope).max(64).optional(),
  humanEscalation: humanEscalationTarget.optional(),
  humanEscalationFallback: z
    .strictObject({
      target: humanEscalationTarget,
      acknowledgmentSeconds: z.int().min(1).max(86_400),
    })
    .optional(),
  limits: limitsSchema.default({
    maxEvaluations: 100,
    maxActionsPerEvaluation: 30,
  }),
});
export const createSchema = z.strictObject({
  key: operationKey,
  mandate: mandateSchema,
});
export const nestedMonitorSchema = createSchema.extend({
  mandate: mandateSchema
    .pick({
      title: true,
      instruction: true,
      completionCriteria: true,
      watches: true,
      evaluateOnCreate: true,
      followUpTargets: true,
      workAssignments: true,
      delegationActions: true,
    })
    .extend({
      limits: z.strictObject(limitFields).partial().optional(),
      workflowGrants: z.array(workflowGrantSelection).max(16).optional(),
    }),
});
export const revisionSchema = z.strictObject({
  expectedRevision: z.int().positive(),
  expectedGeneration: z.int().positive(),
  followUpTargets: mandateSchema.shape.followUpTargets.unwrap().optional(),
  allowSteering: mandateSchema.shape.allowSteering,
  delegationActions: mandateSchema.shape.delegationActions,
  workflowActions: mandateSchema.shape.workflowActions,
  humanEscalation: humanEscalationTarget.nullable().optional(),
  instruction: instruction.optional(),
  direction: instruction.optional(),
  completionCriteria: z.string().trim().max(4_000).optional(),
  limits: z.strictObject(limitFields).partial().optional(),
  freshSession: z.boolean().default(false),
});
export const actorSchema = z.strictObject({
  monitorId: z.uuid(),
  evaluationId: z.uuid(),
  conversationId: id,
  turnId: id,
});
export const checkpointSchema = z.strictObject({
  state: z.enum(["waiting", "needs_input", "completed"]),
  progress: z.string().trim().min(1).max(4_000),
  memory: z.string().max(16_000),
  evidence: z.array(z.uuid()).max(64).default([]),
});
export const providerCheckpointSchema = checkpointSchema.extend({
  watches: z.array(watchSchema).min(1).max(64).optional(),
});
export const followUpSchema = z.strictObject({
  key: operationKey,
  conversationId: id,
  text: z.string().min(1).max(32_000),
});
export const steerSchema = followUpSchema.extend({
  kind: z.literal("steer"),
  turnId: id,
});
export const queueFollowUpSchema = followUpSchema.extend({
  kind: z.literal("queue"),
  turnId: id,
  mode: queueMode,
});
export const escalationSchema = z.strictObject({
  kind: z.literal("escalation"),
  key: operationKey,
  reason: z.string().trim().min(1).max(4_000),
});
export const humanEscalationSchema = escalationSchema.extend({
  kind: z.literal("human_escalation"),
});
export const workflowInterventionSchema = z.strictObject({
  kind: z.literal("workflow_intervention"),
  key: operationKey,
  workflowKey: operationKey,
  jobId: id,
  action: jobControlAction,
  expectedAttemptId: id.optional(),
});
export type WorkflowIntervention = z.infer<typeof workflowInterventionSchema>;
const delegationObjective = z.strictObject({
  key: operationKey,
  objective: z.string().trim().min(1).max(30_000),
  title: z.string().trim().min(1).max(120).optional(),
});
const delegationAttempt = delegationTarget.pick({
  assignmentId: true,
  attemptId: true,
});
export const delegationActionSchema = z.discriminatedUnion("kind", [
  delegationObjective.extend({ kind: z.literal("delegate") }),
  delegationAttempt.extend({
    key: operationKey,
    kind: z.literal("cancel_delegation"),
  }),
  delegationObjective.extend({
    ...delegationAttempt.shape,
    kind: z.literal("reassign_delegation"),
  }),
]);
export type DelegationAction = z.infer<typeof delegationActionSchema>;
export const workflowRevisionSchema = saveWorkflowTemplate.required().extend({
  kind: z.literal("workflow_revision"),
  key: operationKey,
});
export type WorkflowRevision = z.infer<typeof workflowRevisionSchema>;
const workflowLaunchFields = {
  kind: z.literal("workflow_launch"),
  key: operationKey,
  inputs: runnerJsonObject.default({}),
};
export const savedWorkflowLaunchSchema =
  savedWorkflowSelection.extend(workflowLaunchFields);
export const publishedWorkflowLaunchSchema =
  publishedWorkflowSelection.extend(workflowLaunchFields);
export const workflowLaunchSchema = z.union([
  savedWorkflowLaunchSchema,
  publishedWorkflowLaunchSchema,
]);
export type WorkflowLaunch = z.infer<typeof workflowLaunchSchema>;
export const workReassignmentSchema = z.strictObject({
  kind: z.literal("work_reassignment"),
  key: operationKey,
  workspaceId: z.uuid(),
  workItemId: z.uuid(),
  assignmentId: z.uuid(),
  expectedVersion: z.int().positive(),
  expectedWorkVersion: z.int().positive().optional(),
  newActorId: z.uuid(),
  reason: z.string().trim().min(1).max(4000),
});
export type WorkReassignment = z.infer<typeof workReassignmentSchema>;
export const pageSchema = z.strictObject({
  after: z.int().nonnegative().default(0),
  limit: z.int().min(1).max(100).default(50),
});
export const activityPageSchema = z
  .strictObject({
    after: z.int().nonnegative().optional(),
    before: z.int().positive().optional(),
    limit: pageSchema.shape.limit,
  })
  .refine(
    ({ after, before }) => after === undefined || before === undefined,
    "Use one activity cursor per request.",
  );
const operator = z.strictObject({ key: operationKey, monitorId: z.uuid() });
export const controlVersion = {
  expectedRevision: z.int().positive().optional(),
  expectedGeneration: z.int().positive().optional(),
};
export const operatorControlSchema = z.discriminatedUnion("name", [
  operator.extend({
    name: z.literal(["pause", "resume", "cancel"]),
    ...controlVersion,
  }),
  operator.extend({
    name: z.literal("wake"),
    expectedRevision: z.int().positive(),
  }),
  operator.extend({ name: z.literal("revise"), revision: revisionSchema }),
]);

export type ExactTurn = z.infer<typeof exactTurn>;
export type Watch = z.infer<typeof watchSchema>;

export function validateReplayLimit(target: Watch) {
  if (
    "replayLimit" in target &&
    target.replayLimit !== undefined &&
    !target.includeExisting
  )
    throw new SupervisionError(
      "validation",
      "A replay limit requires an existing-history watch.",
    );
}

export type Mandate = z.infer<typeof mandateSchema>;
export type EvaluationActor = z.infer<typeof actorSchema>;
export type Checkpoint = z.infer<typeof providerCheckpointSchema>;
export type FollowUp = z.infer<typeof followUpSchema>;
export type ConversationAction =
  | FollowUp
  | z.infer<typeof steerSchema>
  | z.infer<typeof queueFollowUpSchema>;
export type SupervisorAction =
  | ConversationAction
  | z.infer<typeof escalationSchema>
  | z.infer<typeof humanEscalationSchema>
  | WorkflowIntervention
  | WorkflowLaunch
  | WorkflowRevision
  | DelegationAction
  | WorkReassignment;
export type MonitorState =
  | "waiting"
  | "running"
  | "needs_input"
  | "completed"
  | "paused"
  | "cancelled";

export class SupervisionError extends Error {
  constructor(
    readonly code: string,
    message: string,
  ) {
    super(message);
    this.name = "SupervisionError";
  }
}
