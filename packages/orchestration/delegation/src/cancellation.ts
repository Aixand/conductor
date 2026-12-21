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
import type { AutomationOrigin } from "@conductor/operations";
import type { z } from "zod";
import {
  readAssignmentTask,
  verifyAssignmentTask,
} from "./assignment-observation.js";
import { evidenceSchema, taskWithResult } from "./contracts.js";
import {
  type DelegationPolicy,
  delegationActionReview,
  verifyDelegationReplay,
} from "./policy.js";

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
    private readonly policy?: DelegationPolicy,
  ) {}

  async cancel(
    assignment: JournalEntry,
    operationId: string,
    canDispatch?: () => boolean,
    automationOrigin?: AutomationOrigin,
  ) {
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
    const { entry: retained, created } = this.journal.claim({
      scope: assignment.scope,
      routeId: assignment.routeId,
      kind: "delegate-cancel",
      delegationPolicyAuthority: this.policy?.enforcementIdentity,
      operationId,
      ownerOperationId: `delegate-cancel-${hash([assignment.scope, assignment.routeId, operationId])}`,
      digest,
      status: "pending",
      ...(canDispatch && { delegationHandoff: "pending" }),
      assignmentId,
      assignmentAttemptId: attemptId,
      conversationId,
      turnId,
      parentConversationId: assignment.parentConversationId,
      automationOrigin,
    });
    if (
      retained.kind !== "delegate-cancel" ||
      retained.routeId !== this.owner.routeId ||
      retained.digest !== digest
    )
      throw new ConversationError(
        "conflict",
        "The operation key already names a different request.",
      );
    if (!created) await verifyDelegationReplay(this.policy, retained, "cancel");
    const entry =
      automationOrigin && !created
        ? this.journal.retainAutomationOrigin(retained, automationOrigin)
        : retained;
    if (!pending(entry)) return this.observe(entry);
    let current = entry;
    if (!created) {
      const recovered = await this.recover(entry);
      if (!recovered.retry) return this.observe(recovered.entry);
      current = recovered.entry;
    }
    if (
      canDispatch?.() === false ||
      (current.delegationHandoff !== null && !canDispatch)
    )
      throw new ConversationError(
        "authority_revoked",
        "The cancellation's dispatch authority has elapsed.",
      );
    if (canDispatch && current.delegationHandoff === null)
      current = this.journal.requireCancellationHandoff(current);
    if (!this.policy) delegationActionReview(this.journal, current, undefined);
    if (this.policy && current.status !== "accepted") {
      // Preserve passive recovery for older owner operations without a recorded gate.
      if (
        current.ownerAttemptId !== null &&
        !current.cancellationControlRevision
      )
        return this.observe(current);
      const task = await readAssignmentTask(this.owner, assignment);
      const revision = task.control_revision;
      if (!revision)
        throw new ConversationError(
          "unsupported",
          "The owner cannot verify delegation cancellation state.",
        );
      if (
        current.cancellationControlRevision &&
        current.cancellationControlRevision !== revision
      )
        throw new ConversationError(
          "state_changed",
          "The assignment changed after cancellation was authorized.",
        );
      const decision = await this.policy.evaluateAction(
        current,
        "cancel",
        assignmentId,
        current.digest,
        {
          assignment_id: assignmentId,
          attempt_id: attemptId,
          conversation_id: conversationId,
          turn_id: turnId,
          parent_conversation_id: assignment.parentConversationId,
          assignment_state: task.status,
          assignment_control_revision: revision,
          assignment_cancellation_requested:
            task.cancellation_requested ?? false,
        },
        { recoverApproval: { revalidate: true } },
        canDispatch,
      );
      current = this.journal.recordCancellationRevision(
        current,
        revision,
        decision,
      );
      if (!pending(current)) return this.observe(current);
      if (current.cancellationControlRevision !== revision)
        throw new ConversationError(
          "state_changed",
          "A different assignment state was already authorized for this action.",
        );
    }
    if (
      (canDispatch || current.delegationHandoff !== null) &&
      !this.journal.beginDelegationHandoff(current, canDispatch)
    )
      throw new ConversationError(
        "authority_revoked",
        "The cancellation's dispatch authority has elapsed.",
      );
    let receipt: OwnerReceipt;
    try {
      receipt = await stop({
        operationId: current.ownerOperationId,
        assignmentId,
        attemptId,
        conversationId,
        turnId,
        ...(current.cancellationControlRevision
          ? { expectedControlRevision: current.cancellationControlRevision }
          : {}),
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

  async originForCancelledTask(
    assignment: JournalEntry,
    task: z.infer<typeof taskWithResult>,
  ): Promise<AutomationOrigin | null | undefined> {
    const prefix = "task-cancel:";
    if (
      task.status !== "cancelled" ||
      !task.cancellation_requested ||
      !task.cancellation_operation?.startsWith(prefix)
    )
      return;
    const childOperationId = task.cancellation_operation.slice(prefix.length);
    const candidates = this.journal.cancellationOrigins(
      assignment,
      childOperationId,
    );
    const recorded = candidates.find(
      (entry) => entry.ownerAttemptId === childOperationId,
    );
    if (recorded) return recorded.automationOrigin;
    for (const candidate of candidates) {
      // The owner can have accepted cancellation before the receipt reached our journal.
      // Reconcile the saved key without authorizing or repeating the mutation.
      const { entry } = await this.recover(candidate, { requireOwner: true });
      if (entry.ownerAttemptId === childOperationId)
        return entry.automationOrigin;
    }
  }

  private async recover(
    entry: JournalEntry,
    options?: { requireOwner: boolean },
  ) {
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
      if (error.code !== "host_unavailable" || options?.requireOwner)
        throw error;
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
        recorded.cancellation_operation === `task-cancel:${ownerAttemptId}` &&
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
      ...(entry.automationOrigin && {
        automationOrigin: entry.automationOrigin,
      }),
    };
  }
}
