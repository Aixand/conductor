import {
  bindConversationData,
  requiresDataRoute,
} from "@conductor/conversation/data-route";
import type {
  ConversationJournal,
  JournalEntry,
  QueueRelease,
} from "@conductor/conversation/journal";
import {
  ConversationError,
  hash,
  workerQueueScope,
} from "@conductor/conversation/scope";
import {
  type DelegationOwner,
  type GuardedFollowupBinding,
  ManagerHostError,
  type OwnerReceipt,
} from "@conductor/manager-suite";
import type {
  GovernedOperation,
  OperationPolicy,
} from "@conductor/operations/sentinel";
import { z } from "zod";
import { id } from "./contracts.js";
import { readUntilAborted } from "./waiting.js";

const queueItem = z.object({
  queue_id: id,
  mode: z.literal("after_turn"),
  text: z.string(),
  status: z.enum([
    "queued",
    "dispatching",
    "delivered",
    "removed",
    "expired",
    "failed",
    "uncertain",
  ]),
  turn_id: id.nullish(),
});
const queuedReceipt = z.object({
  operation_id: id,
  status: z.literal("completed"),
  result: z.object({ items: z.array(queueItem) }),
});
const delivery = z.object({
  schema: z.literal("conversation-manager/queued-delivery-1"),
  item: queueItem,
});

type Destination = { conversationId: string; textDigest: string };

export type QueueObservation = {
  entry: JournalEntry;
  queueState: z.infer<typeof queueItem>["status"] | null;
  queueRelease?: Pick<
    QueueRelease,
    "state" | "detail" | "approvalId" | "dispatchKey" | "nextCheckAt"
  >;
};

export class QueuedDelivery {
  constructor(
    private readonly owner: DelegationOwner,
    private readonly journal: ConversationJournal,
    private readonly queueAdmission?: {
      scope?: string;
      meter?: string;
      quota: boolean;
      policy?: OperationPolicy;
    },
    private readonly parentTarget?: (
      id: string,
    ) => Promise<JournalEntry["launch"] | undefined>,
  ) {}

  get queueMeterAuthority() {
    return this.queueAdmission?.meter;
  }

  authority() {
    return requiresDataRoute("conversation.queue")
      ? (this.queueAdmission?.policy?.enforcementIdentity ?? null)
      : null;
  }

  private async routeFacts(entry: JournalEntry) {
    const peer = entry.peerMessage;
    const assignment = (id: string | null) =>
      id ? this.journal.assignment(entry.scope, entry.routeId, id) : undefined;
    const sender = assignment(peer?.senderAssignmentId ?? entry.assignmentId);
    const recipient = peer ? assignment(peer.recipientAssignmentId) : undefined;
    const authority = this.authority();
    if (
      entry.delegationRouteAuthority !== authority ||
      (sender?.delegationRouteAuthority &&
        sender.delegationRouteAuthority !== authority) ||
      (recipient?.delegationRouteAuthority &&
        recipient.delegationRouteAuthority !== authority)
    )
      throw new ConversationError(
        "authority_changed",
        "Recover this follow-up with its original Sentinel authority.",
      );
    if (!requiresDataRoute("conversation.queue")) return;
    if (!authority)
      throw new ConversationError(
        "policy_unavailable",
        "Classified follow-ups require enforcing Sentinel.",
      );
    const target = peer
      ? recipient?.launch
      : entry.parentConversationId
        ? await this.parentTarget?.(entry.parentConversationId)
        : undefined;
    if (
      !sender?.launch ||
      !target ||
      sender.assignmentAttemptId !==
        (peer?.senderAttemptId ?? entry.assignmentAttemptId) ||
      (peer &&
        (sender.conversationId !== peer.senderConversationId ||
          recipient?.assignmentAttemptId !== peer.recipientAttemptId ||
          recipient.conversationId !== peer.recipientConversationId))
    )
      throw new ConversationError(
        "data_classification_denied",
        "The follow-up has no confirmed source and destination.",
      );
    return {
      provider: target.provider,
      environment_id: target.environmentId,
      working_directory: hash(target.cwd),
      followup_sender_directory: hash(sender.launch.cwd),
    };
  }

  async send(
    entry: JournalEntry,
    created: boolean,
    destination: Destination,
    text: string,
    binding: GuardedFollowupBinding,
    signal?: AbortSignal,
    authorize?: (
      entry: JournalEntry,
      context: GovernedOperation["context"],
      intent: string,
    ) => Promise<JournalEntry>,
    requireGuard?: () => boolean,
  ): Promise<QueueObservation> {
    if (!this.pending(entry)) return this.observe(entry, destination, signal);
    if (!created) {
      const recovered = await this.recover(entry, destination, signal);
      if (recovered) return this.observe(recovered, destination, signal);
    }

    if (entry.queueMeterAuthority !== (this.queueMeterAuthority ?? null))
      throw new ConversationError(
        "turn_budget_unavailable",
        "Retry the pending follow-up with the original turn meter and estimates.",
      );
    const facts = await this.routeFacts(entry);
    const request: Pick<
      GovernedOperation,
      "operation" | "route" | "context" | "intentDigest"
    > = {
      operation:
        entry.kind === "peer-message"
          ? "delegation.peer_message"
          : "delegation.notify_parent",
      route: entry.routeId,
      context: facts,
      intentDigest: entry.digest,
    };
    const verify =
      facts && this.queueAdmission?.policy
        ? await bindConversationData(request, this.queueAdmission.policy)
        : undefined;
    if (facts && (!verify || !authorize))
      throw new ConversationError(
        "policy_unavailable",
        "Classified follow-ups require enforcing Sentinel.",
      );
    if (authorize) {
      entry = await authorize(entry, request.context, request.intentDigest);
      if (!this.pending(entry)) return this.observe(entry, destination, signal);
    }
    const queuePolicy = entry.policyDecisionId
      ? await this.queueAdmission?.policy?.inspectConversationQueueGrant?.(
          entry.policyDecisionId,
        )
      : undefined;
    const guarded =
      Boolean(verify) ||
      requireGuard?.() ||
      (entry.policyDecisionId && (this.queueAdmission?.quota || queuePolicy));
    if (entry.queueMeterAuthority && !guarded)
      throw new ConversationError(
        "unsupported",
        "Metered follow-ups require a guarded queue with a policy decision.",
      );
    const scope = this.queueAdmission?.scope;
    const guardedSubmit = this.owner.enqueueGuardedFollowup?.bind(this.owner);
    const submit = (
      this.owner.enqueueConversationFollowup ??
      (entry.kind === "parent-notification"
        ? this.owner.enqueueParentNotification
        : undefined)
    )?.bind(this.owner);
    const { conversationId } = destination;
    const { ownerOperationId } = entry;
    const enqueue = guarded
      ? entry.policyDecisionId &&
        scope &&
        guardedSubmit &&
        (() =>
          guardedSubmit(
            conversationId,
            text,
            ownerOperationId,
            workerQueueScope(scope, entry.queueMeterAuthority),
            hash(binding),
            signal,
            queuePolicy
              ? {
                  ...queuePolicy,
                  require_quota: this.queueAdmission?.quota === true,
                }
              : undefined,
            verify && !queuePolicy && !this.queueAdmission?.quota
              ? "data_route"
              : undefined,
          ))
      : submit &&
        (() => submit(conversationId, text, ownerOperationId, signal));
    if (typeof enqueue !== "function")
      return this.snapshot(
        this.journal.finish(entry, {
          status: "unsupported",
          error: {
            code: "unsupported",
            message: guarded
              ? "The owner or policy cannot bind guarded follow-up authority."
              : "This owner does not support queued messages.",
          },
        }),
      );
    if (entry.delegationRouteAuthority !== this.authority())
      throw new ConversationError(
        "authority_changed",
        "The follow-up authority changed during admission.",
      );
    if (verify) await verify(entry.policyDecisionId ?? undefined);
    let receipt: OwnerReceipt;
    try {
      receipt = await readUntilAborted(enqueue, signal);
    } catch (error) {
      if (signal?.aborted) throw error;
      const confirmed =
        error instanceof ManagerHostError &&
        !error.uncertain &&
        error.code !== "host_unavailable";
      return this.snapshot(
        this.journal.finish(entry, {
          status: confirmed
            ? error.code === "unsupported"
              ? "unsupported"
              : "failed"
            : "uncertain",
          error: confirmed
            ? { code: error.code, message: error.message }
            : {
                code: "uncertain",
                message: "The destination queue has not confirmed the message.",
              },
        }),
      );
    }
    return this.observe(
      this.recordReceipt(entry, destination, receipt),
      destination,
      signal,
    );
  }

  async inspect(
    entry: JournalEntry,
    destination: Destination,
    signal?: AbortSignal,
  ) {
    const current = this.pending(entry)
      ? ((await this.recover(entry, destination, signal)) ?? entry)
      : entry;
    return this.observe(current, destination, signal);
  }

  private snapshot(
    entry: JournalEntry,
    queueState: QueueObservation["queueState"] = null,
  ): QueueObservation {
    const scope = this.queueAdmission?.scope;
    const release = scope
      ? this.journal.queueRelease(
          entry.scope,
          entry.routeId,
          scope,
          entry.operationId,
        )
      : undefined;
    return {
      entry,
      queueState: entry.status === "completed" ? "delivered" : queueState,
      ...(release
        ? {
            queueRelease: {
              state: release.state,
              detail: release.detail,
              approvalId: release.approvalId,
              dispatchKey: release.dispatchKey,
              nextCheckAt: release.nextCheckAt,
            },
          }
        : {}),
    };
  }

  async releaseAuthority(entry: JournalEntry, destination: Destination) {
    const observed = (await this.inspect(entry, destination)).entry;
    if (this.pending(observed))
      throw new ConversationError(
        "queue_enqueue_unconfirmed",
        "The follow-up queue has no confirmed receipt yet.",
      );
    if (observed.status !== "accepted" || !observed.ownerAttemptId)
      throw new ConversationError(
        "queue_settled",
        "The follow-up queue item is already settled.",
      );
    return {
      routeFacts: await this.routeFacts(observed),
      queueId: observed.ownerAttemptId,
      textDigest: destination.textDigest,
    };
  }

  private pending(entry: JournalEntry) {
    return entry.status === "pending" || entry.status === "uncertain";
  }

  private async recover(
    entry: JournalEntry,
    destination: Destination,
    signal?: AbortSignal,
  ) {
    try {
      const { operation, sdk_evidence } = await readUntilAborted(
        () => this.owner.lookupDelegation(entry.ownerOperationId, signal),
        signal,
      );
      return this.recordReceipt(entry, destination, operation, sdk_evidence);
    } catch (error) {
      if (signal?.aborted || !(error instanceof ManagerHostError)) throw error;
      if (error.code === "not_found") return null;
      if (error.code !== "host_unavailable") throw error;
      return this.journal.finish(entry, {
        status: "uncertain",
        error: { code: error.code, message: error.message },
      });
    }
  }

  private recordReceipt(
    entry: JournalEntry,
    destination: Destination,
    receipt: OwnerReceipt,
    evidence?: unknown,
  ) {
    if (
      receipt.operation_id !== entry.ownerOperationId ||
      receipt.tool !== "queue_conversation_followup" ||
      ((entry.kind === "peer-message" || receipt.target_id !== undefined) &&
        receipt.target_id !== destination.conversationId) ||
      (entry.ownerAttemptId &&
        entry.ownerAttemptId !== receipt.child_operation_id)
    ) {
      throw new ConversationError(
        "receipt_mismatch",
        "The receipt does not match the recorded queue operation.",
      );
    }
    const ownerAttemptId = receipt.child_operation_id;
    if (receipt.status === "failed" || receipt.status === "unsupported") {
      return this.journal.finish(entry, {
        ownerAttemptId,
        status: receipt.status,
        error: receipt.error ?? {
          code: receipt.status,
          message: "The destination queue declined the message.",
        },
      });
    }
    const queued = queuedReceipt.safeParse(
      receipt.status === "completed" ? receipt.result : evidence,
    );
    if (
      queued.success &&
      queued.data.operation_id === ownerAttemptId &&
      queued.data.result.items.some(
        (item) =>
          item.queue_id === ownerAttemptId &&
          hash(item.text) === destination.textDigest,
      )
    ) {
      return this.journal.finish(entry, {
        ownerAttemptId,
        status: "accepted",
        error: null,
      });
    }
    return this.journal.finish(entry, {
      ownerAttemptId,
      status: "uncertain",
      error: {
        code: "uncertain",
        message:
          "Queue admission is unconfirmed. Inspect the original operation.",
      },
    });
  }

  private async observe(
    entry: JournalEntry,
    destination: Destination,
    signal?: AbortSignal,
  ) {
    const { ownerAttemptId, status } = entry;
    const read = this.owner.delivery?.bind(this.owner);
    if (!read || !ownerAttemptId || !["accepted", "uncertain"].includes(status))
      return this.snapshot(entry);
    let row: z.infer<typeof delivery>;
    try {
      row = delivery.parse(
        await readUntilAborted(
          () => read(destination.conversationId, ownerAttemptId, signal),
          signal,
        ),
      );
    } catch (error) {
      if (
        signal?.aborted ||
        !(error instanceof ManagerHostError) ||
        !["not_found", "host_unavailable"].includes(error.code)
      )
        throw error;
      return this.snapshot(entry);
    }
    const item = row.item;
    if (
      item.queue_id !== ownerAttemptId ||
      hash(item.text) !== destination.textDigest
    ) {
      throw new ConversationError(
        "receipt_mismatch",
        "The owner returned a different queue item.",
      );
    }
    if (item.status === "delivered" && item.turn_id) {
      return this.snapshot(
        this.journal.finish(entry, {
          status: "completed",
          turnId: item.turn_id,
          error: null,
        }),
      );
    }
    if (item.status === "removed" || item.status === "expired") {
      return this.snapshot(
        this.journal.finish(entry, {
          status: "failed",
          error: {
            code: item.status === "expired" ? "queue_expired" : "queue_removed",
            message:
              item.status === "expired"
                ? "The message expired in the destination queue."
                : "The message was removed from the destination queue.",
          },
        }),
        item.status,
      );
    }
    return this.snapshot(
      this.journal.finish(entry, { status: "accepted", error: null }),
      item.status,
    );
  }
}
