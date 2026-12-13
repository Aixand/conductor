import { z } from "zod";

export const id = z.string().min(1).max(256);
const cursor = z.number().int().nonnegative();
const outcome = z.enum(["completed", "failed"]);
const report = z.object({
  schema: z.literal("orchestration-mcp/task-result-1"),
  task_id: id,
  attempt_id: id,
  outcome,
  report: z.string().min(1).max(24000),
  artifacts: z
    .array(
      z.object({
        uri: z.string().min(1).max(4096),
        sha256: z
          .string()
          .regex(/^[a-f0-9]{64}$/)
          .optional(),
        description: z.string().max(1000).optional(),
      }),
    )
    .max(16)
    .default([]),
});
export const task = z.object({
  schema: z.literal("orchestration-mcp/delegated-task-2"),
  mode: z.literal("conversation"),
  report_transport: z.literal("carrier"),
  task_id: id,
  attempt_id: id,
  execution_id: id.nullable(),
  turn_id: id.nullable(),
  status: z.enum([
    "creating",
    "created",
    "running",
    "waiting",
    "awaiting_report",
    "uncertain",
    "needs_input",
    "completed",
    "failed",
    "cancelled",
  ]),
  execution_outcome: id.optional(),
  cancellation_requested: z.boolean().optional(),
});
export const taskWithResult = task.extend({
  result: report.nullable(),
  carrier_receipt: z
    .object({
      message_id: z.number().int().positive(),
      acknowledged: z.boolean(),
    })
    .optional(),
});
export const evidenceSchema = z.object({
  source: z.literal("recorded-task"),
  task,
});
export const eventsPage = z.object({
  task_id: id,
  next_after: cursor,
  events: z
    .array(
      z.object({
        type: z.literal("task.result.accepted"),
        task_id: id,
        attempt_id: id,
        sequence: z.number().int().positive(),
        outcome,
        carrier_message_id: z.number().int().positive(),
      }),
    )
    .max(100),
});

export const assignmentInput = z.strictObject({
  operationId: id,
  provider: z.enum(["codex", "opencode"]),
  environmentId: id,
  cwd: z.string().min(1).max(4096),
  objective: z.string().trim().min(1).max(30000),
  title: id.optional(),
  parentConversationId: id.optional(),
  notifyParent: z.boolean().optional(),
});
export const delegationIdInput = z.strictObject({ assignmentId: id });
export const delegationOperationInput = z.strictObject({ operationId: id });
export const delegationCancellationInput = delegationOperationInput.extend({
  assignmentId: id,
  attemptId: id,
});
export const delegationAdoptionInput = delegationCancellationInput.extend({
  sourceOperationId: id,
});
export const retainedDelegationBinding = z.object({
  schema: z.literal("orchestration-mcp/delegated-conversation-binding-1"),
  source_operation_id: id,
  task_id: id,
  attempt_id: id,
  conversation_id: id,
  turn_id: id,
  cwd: assignmentInput.shape.cwd,
});
export const delegationEventsInput = delegationIdInput.extend({
  afterSequence: cursor.optional(),
  limit: z.number().int().min(1).max(100).optional(),
});
const memberInput = assignmentInput.omit({
  operationId: true,
  parentConversationId: true,
  notifyParent: true,
});
export const delegationReassignmentInput = memberInput.extend({
  operationId: id,
  assignmentId: id,
  attemptId: id,
});
export const assignedTurnResult = z.object({
  schema: z.literal("conversation-manager/turn-result-1"),
  turn_id: id,
  status: z.enum(["completed", "failed", "cancelled"]),
});
const timeoutMs = z.number().int().min(1).max(30_000).default(10_000);
export const delegationGroupInput = z.strictObject({
  operationId: id,
  parentConversationId: id.optional(),
  notifyParent: z.boolean().optional(),
  peerMessaging: z.boolean().optional(),
  concurrency: z.number().int().min(1).max(8).default(2),
  assignments: z.array(memberInput).min(1).max(32),
});
export const delegationGroupIdInput = z.strictObject({ groupId: id });
export const delegationCollectionInput = delegationGroupIdInput.extend({
  offset: z.number().int().min(0).max(32).default(0),
  limit: z.number().int().min(1).max(8).default(8),
});
export const delegationGroupWaitInput = delegationGroupIdInput.extend({
  timeoutMs,
});
export const delegationWaitInput = delegationIdInput.extend({ timeoutMs });

export const peerMessageIdInput = z.strictObject({
  groupId: id,
  operationId: id,
});
export const peerMessageInput = peerMessageIdInput.extend({
  senderAssignmentId: id,
  senderAttemptId: id,
  recipientAssignmentId: id,
  recipientAttemptId: id,
  text: z.string().trim().min(1).max(24000),
  replyToOperationId: id.optional(),
});

export type AssignmentIntent = z.infer<typeof memberInput>;
