import { assignmentInput } from "@conductor/delegation";
import {
  type WorkAssignment,
  type WorkContext,
  workAcceptanceExceptionRequest,
  workAssignmentAction,
  workOverrideAction,
} from "@conductor/manager-suite/work-manager";
import { operationKey } from "@conductor/operations";
import { runnerJsonObject } from "@conductor/runner";
import { mandateSchema } from "@conductor/supervision";
import { definitionReferenceSchema } from "@conductor/workflow-definitions";
import type {
  WorkflowControl,
  WorkflowJobReference,
} from "@conductor/workflows";
import { z } from "zod";

const agentLaunch = assignmentInput.omit({
  operationId: true,
  parentConversationId: true,
  notifyParent: true,
  objective: true,
});
const supervisorTarget = z.strictObject({
  kind: z.literal("supervisor"),
  actorId: z.uuid(),
  mandate: mandateSchema,
});

export const workTargetSchema = z.discriminatedUnion("kind", [
  z.strictObject({
    kind: z.literal("workflow"),
    reference: definitionReferenceSchema,
    inputs: runnerJsonObject.default({}),
  }),
  z.strictObject({
    kind: z.literal("agent"),
    actorId: z.uuid(),
    launch: agentLaunch,
  }),
  supervisorTarget,
]);

export const runWorkSchema = z.strictObject({
  key: operationKey,
  workspaceId: z.uuid(),
  workItemId: z.uuid(),
  expectedVersion: z.int().positive(),
  assignment: z
    .strictObject({
      id: z.uuid(),
      expectedVersion: z.int().positive(),
    })
    .optional(),
  target: workTargetSchema,
});
export const syncWorkSchema = z.strictObject({
  key: operationKey,
  expectedVersion: z.int().positive().optional(),
});
export const workProgressKeySchema = z.strictObject({
  key: operationKey,
  reportKey: operationKey,
});
export const syncWorkProgressSchema = workProgressKeySchema.extend({
  expectedVersion: z.int().positive(),
  percent: z.int().min(0).max(100),
});
export const reviewWorkSchema = z.strictObject({
  key: operationKey,
  limit: z.int().min(1).max(100).default(20),
  offset: z.int().nonnegative().default(0),
});
export const completeWorkSchema = z.strictObject({
  key: operationKey,
  decisionKey: operationKey,
  expectedVersion: z.int().positive(),
  acceptanceId: z.uuid(),
  reason: z.string().trim().min(1).max(1000),
});
export const reopenWorkSchema = z.strictObject({
  key: operationKey,
  workItemId: z.uuid(),
  expectedVersion: z.int().positive(),
  acceptanceId: z.uuid(),
  reason: z.string().trim().min(1).max(1000),
});
export const reviewAcceptanceExceptionSchema = z.strictObject({
  workItemId: z.uuid(),
});
export const acceptWithExceptionSchema = workAcceptanceExceptionRequest.extend({
  key: operationKey,
});
export const overrideWorkSchema = workOverrideAction.extend({
  key: operationKey,
});
export const changeWorkAssignmentSchema = workAssignmentAction.extend({
  key: operationKey,
});
export const escalateBlockerSchema = z.strictObject({
  blockerId: z.uuid(),
  blockerVersion: z.int().positive(),
  workItemId: z.uuid(),
  assignment: runWorkSchema.shape.assignment.unwrap(),
  target: supervisorTarget,
});

export type RunWork = z.output<typeof runWorkSchema>;
export type WorkTarget = RunWork["target"];
export type ExecutionContext = WorkContext & { assignment?: WorkAssignment };
export type DelegatedWorkReference = {
  schema: "conductor.work-delegation-ref/v1";
  key: string;
  route: string;
  assignmentId: string;
  attemptId: string;
  conversationId: string;
  turnId: string;
};
export type SupervisedWorkReference = {
  schema: "conductor.work-monitor-ref/v1";
  key: string;
  route: string;
  monitorId: string;
};
export type WorkExecutionReference =
  | WorkflowJobReference
  | DelegatedWorkReference
  | SupervisedWorkReference;

type RunnerResult = Awaited<ReturnType<WorkflowControl["result"]>>;
export type WorkExecutionResult =
  | RunnerResult
  | {
      kind: "agent" | "supervisor";
      id: string;
      state: "completed" | "failed" | "cancelled" | "uncertain";
      result: unknown;
      error: unknown;
    };
export type ExecutionState =
  | WorkExecutionResult["state"]
  | "paused"
  | "waiting"
  | "needs_input"
  | "awaiting_report";

export class WorkError extends Error {
  constructor(
    readonly code: string,
    message: string,
  ) {
    super(message);
    this.name = "WorkError";
  }
}
