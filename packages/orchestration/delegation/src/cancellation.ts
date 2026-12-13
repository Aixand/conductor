import type {
  ConversationJournal,
  JournalEntry,
} from "@conductor/conversation/journal";
import { ConversationError, hash } from "@conductor/conversation/scope";
import {
  type DelegationOwner,
  ManagerHostError,
  type OwnerReceipt,
} from "@conductor/manager-suite";
import type { z } from "zod";
import {
  readAssignmentTask,
  verifyAssignmentTask,
} from "./assignment-observation.js";
import { evidenceSchema, taskWithResult } from "./contracts.js";

function terminalTask(status: z.infer<typeof taskWithResult>["status"]) {
  return (
    status === "completed" || status === "failed" || status === "cancelled"
  );
}

function pending(entry: JournalEntry) {
  return (
    entry.status === "pending" ||
    entry.status === "uncertain" ||
    entry.status === "accepted"
  );
}

export class AssignmentCancellation {
  constructor(
    private readonly owner: DelegationOwner,
    private readonly journal: ConversationJournal,
  ) {}

  async cancel(assignment: JournalEntry, operationId: string) {
    const {
      assignmentId,
      assignmentAttemptId: attemptId,
      conversationId,
      turnId,
    } = assignment;
    if (
      assignment.status !== "completed" ||
      !assignmentId ||
      !attemptId ||
      !conversationId ||
      !turnId
    ) {
      throw new ConversationError(
        "assignment_not_ready",
        "Wait for the exact assigned conversation and turn before cancelling.",
      );
    }
    const stop = this.owner.cancelDelegation?.bind(this.owner);
    if (!stop)
      throw new ConversationError(
        "unsupported",
        "This owner does not support assignment cancellation.",
      );
    const digest = hash([
      "delegate-cancel",
      assignmentId,
      attemptId,
      conversationId,
      turnId,
    ]);
    const { entry, created } = this.journal.claim({
      scope: assignment.scope,
      routeId: assignment.routeId,
      kind: "delegate-cancel",
      operationId,
      ownerOperationId: `delegate-cancel-${hash([assignment.scope, assignment.routeId, operationId])}`,
      digest,
      status: "pending",
      assignmentId,
      assignmentAttemptId: attemptId,
      conversationId,
      turnId,
      parentConversationId: assignment.parentConversationId,
    });
    if (
      entry.kind !== "delegate-cancel" ||
      entry.routeId !== this.owner.routeId ||
      entry.digest !== digest
    )
      throw new ConversationError(
        "conflict",
        "The operation key already names a different request.",
      );
    if (!pending(entry)) return this.observe(entry);
    let current = entry;
    if (!created) {
      const recovered = await this.recover(entry);
      if (!recovered.retry) return this.observe(recovered.entry);
      current = recovered.entry;
    }
    let receipt: OwnerReceipt;
    try {
      receipt = await stop({
        operationId: current.ownerOperationId,
        assignmentId,
        attemptId,
        conversationId,
        turnId,
      });
    } catch (error) {
      const confirmed =
        error instanceof ManagerHostError &&
        !error.uncertain &&
        error.code !== "host_unavailable";
      return this.observe(
        this.journal.finish(current, {
          status: confirmed
            ? error.code === "unsupported"
              ? "unsupported"
              : "failed"
            : "uncertain",
          error: confirmed
            ? { code: error.code, message: error.message }
            : {
                code: "uncertain",
                message:
                  "The owner has not confirmed the cancellation request.",
              },
        }),
      );
    }
    return this.observe(this.recordReceipt(current, receipt));
  }

  async inspect(entry: JournalEntry) {
    return this.observe(
      pending(entry) ? (await this.recover(entry)).entry : entry,
    );
  }

  private async recover(entry: JournalEntry) {
    try {
      const { operation, sdk_evidence } = await this.owner.lookupDelegation(
        entry.ownerOperationId,
      );
      const updated = this.recordReceipt(entry, operation, sdk_evidence);
      return {
        entry: updated,
        retry: operation.status === "uncertain" && pending(updated),
      };
    } catch (error) {
      if (!(error instanceof ManagerHostError)) throw error;
      if (error.code === "not_found")
        return { entry, retry: entry.ownerAttemptId === null };
      if (error.code !== "host_unavailable") throw error;
      return {
        entry: this.journal.finish(entry, {
          status: "uncertain",
          error: { code: error.code, message: error.message },
        }),
        retry: false,
      };
    }
  }

  private recordReceipt(
    entry: JournalEntry,
    receipt: OwnerReceipt,
    evidence?: unknown,
  ) {
    if (
      receipt.operation_id !== entry.ownerOperationId ||
      receipt.tool !== "cancel_delegated_task" ||
      receipt.target_id !== entry.assignmentId ||
      (entry.ownerAttemptId &&
        entry.ownerAttemptId !== receipt.child_operation_id)
    )
      throw new ConversationError(
        "receipt_mismatch",
        "The receipt does not match the recorded cancellation.",
      );
    const ownerAttemptId = receipt.child_operation_id;
    if (receipt.status === "completed") {
      const task = taskWithResult.parse(receipt.result);
      verifyAssignmentTask(entry, task);
      if (!terminalTask(task.status) && !task.cancellation_requested)
        throw new ConversationError(
          "receipt_mismatch",
          "The owner did not confirm an exact cancellation intent.",
        );
      return this.journal.finish(entry, {
        ownerAttemptId,
        status: terminalTask(task.status) ? "completed" : "accepted",
        error: null,
      });
    }
    if (receipt.status === "uncertain") {
      const recorded = evidenceSchema.safeParse(evidence).data?.task;
      if (
        recorded?.cancellation_requested &&
        recorded.task_id === entry.assignmentId &&
        recorded.attempt_id === entry.assignmentAttemptId &&
        recorded.execution_id === entry.conversationId &&
        recorded.turn_id === entry.turnId
      ) {
        return this.journal.finish(entry, {
          ownerAttemptId,
          status: recorded.status === "cancelled" ? "completed" : "accepted",
          error: null,
        });
      }
    }
    return this.journal.finish(entry, {
      ownerAttemptId,
      status:
        receipt.error?.code === "unsupported" ? "unsupported" : receipt.status,
      error: receipt.error ?? null,
    });
  }

  private async observe(entry: JournalEntry) {
    let task: z.infer<typeof taskWithResult> | undefined;
    try {
      task = await readAssignmentTask(this.owner, entry);
    } catch (error) {
      if (
        !(error instanceof ManagerHostError) ||
        error.code !== "host_unavailable"
      )
        throw error;
    }
    if (entry.status === "accepted" && task && terminalTask(task.status)) {
      entry = this.journal.finish(entry, { status: "completed", error: null });
    }
    return {
      operationId: entry.operationId,
      assignmentId: entry.assignmentId,
      attemptId: entry.assignmentAttemptId,
      childConversationId: entry.conversationId,
      turnId: entry.turnId,
      status: entry.status,
      assignmentStatus: task?.status ?? null,
      cancellationRequested: task
        ? (task.cancellation_requested ?? false)
        : null,
      executionOutcome: task?.execution_outcome ?? null,
      carrierMessageId: task?.carrier_receipt?.message_id ?? null,
      error: entry.error,
    };
  }
}
