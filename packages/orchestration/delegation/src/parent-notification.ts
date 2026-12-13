import { setTimeout as delay } from "node:timers/promises";
import type {
  ConversationJournal,
  JournalEntry,
} from "@conductor/conversation/journal";
import { ConversationError, hash } from "@conductor/conversation/scope";
import type { DelegationOwner } from "@conductor/manager-suite";
import { QueuedDelivery, type QueueObservation } from "./queued-delivery.js";

export type AcceptedReportSource = {
  assignmentId: string;
  attemptId: string;
  parentConversationId: string;
  carrierMessageId: number;
  outcome: "completed" | "failed";
};

function notificationView({ entry, queueState }: QueueObservation) {
  return {
    notificationId: entry.operationId,
    assignmentId: entry.assignmentId,
    attemptId: entry.assignmentAttemptId,
    parentConversationId: entry.parentConversationId,
    carrierMessageId: entry.carrierMessageId,
    status: entry.status,
    queueId: entry.ownerAttemptId,
    queueState,
    parentTurnId: entry.turnId,
    error: entry.error,
  };
}

function matchesParent(entry: JournalEntry, source: AcceptedReportSource) {
  return (
    entry.parentConversationId === source.parentConversationId &&
    entry.carrierMessageId === source.carrierMessageId
  );
}

export class ParentNotifications {
  private readonly delivery: QueuedDelivery;

  constructor(
    private readonly owner: DelegationOwner,
    private readonly journal: ConversationJournal,
    private readonly scope: string,
    private readonly ownsParent: (conversationId: string) => boolean,
    private readonly reportReader = "get_delegated_task_result",
  ) {
    this.delivery = new QueuedDelivery(owner, journal);
  }

  async notify(source: AcceptedReportSource, signal?: AbortSignal) {
    const { assignmentId, attemptId, parentConversationId, carrierMessageId } =
      source;
    if (!this.ownsParent(parentConversationId)) {
      throw new ConversationError(
        "not_found",
        "The recorded parent does not belong to this scope and host.",
      );
    }
    if (
      !this.owner.enqueueConversationFollowup &&
      !this.owner.enqueueParentNotification
    )
      throw new ConversationError(
        "unsupported",
        "This owner does not support parent notifications.",
      );

    const operationId = `parent-notification-${hash([assignmentId, attemptId, parentConversationId])}`;
    const digest = hash(source);
    const { created, entry } = this.journal.claim({
      scope: this.scope,
      routeId: this.owner.routeId,
      kind: "parent-notification",
      operationId,
      ownerOperationId: operationId,
      digest,
      status: "pending",
      assignmentId,
      assignmentAttemptId: attemptId,
      parentConversationId,
      carrierMessageId,
    });
    if (
      entry.kind !== "parent-notification" ||
      entry.digest !== digest ||
      entry.routeId !== this.owner.routeId ||
      !matchesParent(entry, source)
    ) {
      throw new ConversationError(
        "receipt_mismatch",
        "The notification does not match the recorded report and parent.",
      );
    }
    const text = this.notificationText(entry);
    return notificationView(
      await this.delivery.send(
        entry,
        created,
        {
          conversationId: parentConversationId,
          textDigest: hash(text),
        },
        text,
        signal,
      ),
    );
  }

  async inspect(assignmentId: string, attemptId: string, signal?: AbortSignal) {
    const entry = this.journal.parentNotification(
      this.scope,
      this.owner.routeId,
      assignmentId,
      attemptId,
    );
    if (!entry?.parentConversationId) return null;
    return notificationView(
      await this.delivery.inspect(
        entry,
        {
          conversationId: entry.parentConversationId,
          textDigest: hash(this.notificationText(entry)),
        },
        signal,
      ),
    );
  }

  async watch(
    signal: AbortSignal,
    notify: (entry: JournalEntry, signal: AbortSignal) => Promise<unknown>,
    onFailure: (assignmentId: string, error: unknown) => void,
  ) {
    let after = "";
    while (!signal.aborted) {
      const page = await this.sweep(after, notify, onFailure, signal);
      after = page.nextAfter ?? "";
      try {
        await delay(500, undefined, { signal });
      } catch (error) {
        if (!signal.aborted) throw error;
      }
    }
  }

  async sweep(
    after: string,
    notify: (entry: JournalEntry, signal: AbortSignal) => Promise<unknown>,
    onFailure: (id: string, error: unknown) => void,
    signal?: AbortSignal,
  ) {
    const limit = 8;
    const page = this.journal.parentNotificationCandidates(
      this.scope,
      this.owner.routeId,
      after,
      limit,
    );
    const timeout = AbortSignal.timeout(5000);
    const budget = signal ? AbortSignal.any([signal, timeout]) : timeout;
    await Promise.all(
      page.map(async (entry) => {
        try {
          await notify(entry, budget);
        } catch (error) {
          if (
            !budget.aborted &&
            !(
              error instanceof ConversationError &&
              error.code === "report_not_ready"
            )
          ) {
            onFailure(entry.assignmentId ?? entry.operationId, error);
          }
        }
      }),
    );
    return {
      nextAfter:
        page.length === limit ? (page.at(-1)?.operationId ?? null) : null,
      pending:
        this.journal.parentNotificationCandidates(
          this.scope,
          this.owner.routeId,
          "",
          1,
        ).length > 0,
    };
  }

  private notificationText(entry: JournalEntry) {
    return `Delegation report ready. Assignment ${JSON.stringify(entry.assignmentId)}, attempt ${JSON.stringify(entry.assignmentAttemptId)}, Carrier message ${entry.carrierMessageId}. Read the accepted report with ${this.reportReader}.`;
  }
}
