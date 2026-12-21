import { setTimeout as delay } from "node:timers/promises";
import type {
  ConversationJournal,
  JournalEntry,
} from "@conductor/conversation/journal";
import { ConversationError, hash } from "@conductor/conversation/scope";
import type { DelegationOwner } from "@conductor/manager-suite";
import { type DelegationPolicy, verifyDelegationReplay } from "./policy.js";
import type { QueuedDelivery, QueueObservation } from "./queued-delivery.js";

export type AcceptedReportSource = {
  assignmentId: string;
  attemptId: string;
  parentConversationId: string;
  carrierMessageId: number;
  outcome: "completed" | "failed";
};

function notificationView({
  entry,
  queueState,
  queueRelease,
}: QueueObservation) {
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
    ...(queueRelease ? { queueRelease } : {}),
    ...(entry.policyDecisionId
      ? { policyDecisionId: entry.policyDecisionId }
      : {}),
  };
}

function matchesParent(entry: JournalEntry, source: AcceptedReportSource) {
  return (
    entry.parentConversationId === source.parentConversationId &&
    entry.carrierMessageId === source.carrierMessageId
  );
}

function followupBinding(source: AcceptedReportSource) {
  return {
    kind: "parent_notification" as const,
    assignment_id: source.assignmentId,
    attempt_id: source.attemptId,
    carrier_message_id: source.carrierMessageId,
    outcome: source.outcome,
  };
}

export class ParentNotifications {
  constructor(
    private readonly owner: DelegationOwner,
    private readonly journal: ConversationJournal,
    private readonly scope: string,
    private readonly ownsParent: (conversationId: string) => boolean,
    private readonly delivery: QueuedDelivery,
    private readonly reportReader = "get_delegated_task_result",
    private readonly policy?: DelegationPolicy,
    private readonly admissionScope?: string,
  ) {}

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
      !this.owner.enqueueParentNotification &&
      !this.owner.enqueueGuardedFollowup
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
      delegationPolicyAuthority: this.policy?.enforcementIdentity,
      queueMeterAuthority: this.delivery.queueMeterAuthority,
      delegationRouteAuthority:
        this.journal.assignment(this.scope, this.owner.routeId, assignmentId)
          ?.delegationRouteAuthority ?? this.delivery.authority(),
      operationId,
      ownerOperationId: operationId,
      digest,
      status: "pending",
      conversationId: parentConversationId,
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
    const policy = this.policy;
    if (!created) await verifyDelegationReplay(policy, entry, "notify_parent");
    return notificationView(
      await this.delivery.send(
        entry,
        created,
        {
          conversationId: parentConversationId,
          textDigest: hash(text),
        },
        text,
        followupBinding(source),
        signal,
        policy
          ? (current, extra, intent) =>
              policy.dispatch(
                current,
                "notify_parent",
                parentConversationId,
                {
                  ...extra,
                  assignment_id: assignmentId,
                  attempt_id: attemptId,
                  parent_conversation_id: parentConversationId,
                  carrier_message_id: carrierMessageId,
                  report_outcome: source.outcome,
                },
                intent,
              )
          : undefined,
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

  async releaseAuthority(entry: JournalEntry, source: AcceptedReportSource) {
    if (
      !matchesParent(entry, source) ||
      entry.conversationId !== source.parentConversationId ||
      entry.digest !== hash(source) ||
      !this.ownsParent(source.parentConversationId)
    )
      throw new ConversationError(
        "authority_revoked",
        "The notification no longer matches its accepted report and parent.",
      );
    const receipt = await this.delivery.releaseAuthority(entry, {
      conversationId: source.parentConversationId,
      textDigest: hash(this.notificationText(entry)),
    });
    return {
      ...receipt,
      binding: followupBinding(source),
      context: {
        ...receipt.routeFacts,
        followup_kind: "parent_notification",
        assignment_id: source.assignmentId,
        attempt_id: source.attemptId,
        parent_conversation_id: source.parentConversationId,
        carrier_message_id: source.carrierMessageId,
        report_outcome: source.outcome,
      },
    };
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
      this.admissionScope,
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
          this.admissionScope,
        ).length > 0,
    };
  }

  private notificationText(entry: JournalEntry) {
    return `Delegation report ready. Assignment ${JSON.stringify(entry.assignmentId)}, attempt ${JSON.stringify(entry.assignmentAttemptId)}, Carrier message ${entry.carrierMessageId}. Read the accepted report with ${this.reportReader}.`;
  }
}
