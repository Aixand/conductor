import type { JournalEntry } from "@conductor/conversation/journal";
import { ConversationError } from "@conductor/conversation/scope";
import type { DelegationOwner } from "@conductor/manager-suite";
import type { z } from "zod";
import { taskWithResult } from "./contracts.js";
import { readUntilAborted } from "./waiting.js";

export function verifyAssignmentTask(
  entry: JournalEntry,
  task: z.infer<typeof taskWithResult>,
) {
  if (
    task.task_id !== entry.assignmentId ||
    task.attempt_id !== entry.assignmentAttemptId ||
    (entry.conversationId && task.execution_id !== entry.conversationId) ||
    (entry.turnId && task.turn_id !== entry.turnId) ||
    (task.carrier_receipt?.acknowledged &&
      task.carrier_receipt.acknowledgment_review !== undefined) ||
    (task.report_refusal &&
      (task.report_refusal.attempt_id !== task.attempt_id ||
        task.result !== null ||
        task.carrier_receipt !== undefined)) ||
    (task.result &&
      (!task.carrier_receipt ||
        task.result.task_id !== task.task_id ||
        task.result.attempt_id !== task.attempt_id ||
        task.result.outcome !== task.status))
  ) {
    throw new ConversationError(
      "receipt_mismatch",
      "The owner returned a different assignment, attempt, or report.",
    );
  }
}

export async function readAssignmentTask(
  owner: DelegationOwner,
  entry: JournalEntry,
  signal?: AbortSignal,
) {
  if (!entry.assignmentId)
    throw new ConversationError(
      "not_found",
      "The operation has no recorded assignment.",
    );
  const assignmentId = entry.assignmentId;
  const task = taskWithResult.parse(
    await readUntilAborted(
      () => owner.inspectDelegation(assignmentId, signal),
      signal,
    ),
  );
  verifyAssignmentTask(entry, task);
  return task;
}
