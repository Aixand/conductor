import type {
  ConversationJournal,
  JournalEntry,
  PeerMessageBinding,
} from "@conductor/conversation/journal";
import { ConversationError, hash } from "@conductor/conversation/scope";
import type { DelegationOwner } from "@conductor/manager-suite";
import type { z } from "zod";
import { readAssignmentTask } from "./assignment-observation.js";
import type { peerMessageInput } from "./contracts.js";
import { type DelegationPolicy, verifyDelegationReplay } from "./policy.js";
import type { QueuedDelivery, QueueObservation } from "./queued-delivery.js";

function peerView(
  { entry, queueState, queueRelease }: QueueObservation,
  binding: PeerMessageBinding,
) {
  const { textDigest: _, ...identities } = binding;
  return {
    ...identities,
    operationId: entry.operationId,
    status: entry.status,
    queueId: entry.ownerAttemptId,
    queueState,
    recipientTurnId: entry.turnId,
    error: entry.error,
    ...(queueRelease ? { queueRelease } : {}),
    ...(entry.policyDecisionId
      ? { policyDecisionId: entry.policyDecisionId }
      : {}),
  };
}

function messageMember(
  members: JournalEntry[],
  assignmentId: string,
  attemptId: string,
) {
  const member = members.find((entry) => entry.assignmentId === assignmentId);
  if (!member) {
    throw new ConversationError(
      "not_found",
      "The assignment is not in this delegation group.",
    );
  }
  if (member.assignmentAttemptId !== attemptId) {
    throw new ConversationError(
      "conflict",
      "The attempt does not match the recorded group member.",
    );
  }
  if (
    member.status !== "completed" ||
    !member.conversationId ||
    !member.turnId
  ) {
    throw new ConversationError(
      "assignment_not_ready",
      "The group's assignment has no confirmed conversation and turn.",
    );
  }
  return member;
}

function followupBinding(binding: PeerMessageBinding) {
  return {
    kind: "peer_message" as const,
    sender_assignment_id: binding.senderAssignmentId,
    sender_attempt_id: binding.senderAttemptId,
    sender_conversation_id: binding.senderConversationId,
    recipient_assignment_id: binding.recipientAssignmentId,
    recipient_attempt_id: binding.recipientAttemptId,
  };
}

export class PeerMessaging {
  constructor(
    private readonly owner: DelegationOwner,
    private readonly journal: ConversationJournal,
    private readonly delivery: QueuedDelivery,
    private readonly policy?: DelegationPolicy,
  ) {}

  async send(group: JournalEntry, input: z.infer<typeof peerMessageInput>) {
    const {
      operationId,
      groupId,
      senderAssignmentId,
      senderAttemptId,
      recipientAssignmentId,
      recipientAttemptId,
      replyToOperationId,
    } = input;
    if (
      senderAssignmentId === recipientAssignmentId ||
      replyToOperationId === operationId
    ) {
      throw new ConversationError(
        "validation",
        "Choose a different peer and an earlier message for a reply.",
      );
    }
    const members = this.journal.groupMembers(group);
    const sender = messageMember(members, senderAssignmentId, senderAttemptId);
    const recipient = messageMember(
      members,
      recipientAssignmentId,
      recipientAttemptId,
    );
    const senderConversationId = sender.conversationId;
    const recipientConversationId = recipient.conversationId;
    if (
      !senderConversationId ||
      !recipientConversationId ||
      recipientConversationId === senderConversationId
    ) {
      throw new ConversationError(
        "conflict",
        "Both assignments resolve to the same conversation.",
      );
    }
    const text =
      `Peer message ${JSON.stringify(operationId)} in group ${JSON.stringify(groupId)} from assignment ${JSON.stringify(senderAssignmentId)}, attempt ${JSON.stringify(senderAttemptId)}.` +
      (replyToOperationId
        ? ` Reply to ${JSON.stringify(replyToOperationId)}.`
        : "") +
      `\n\n${input.text}`;
    const binding: PeerMessageBinding = {
      groupId,
      senderAssignmentId,
      senderAttemptId,
      senderConversationId,
      recipientAssignmentId,
      recipientAttemptId,
      recipientConversationId,
      replyToOperationId: replyToOperationId ?? null,
      textDigest: hash(text),
    };
    const digest = hash(binding);
    if (replyToOperationId) {
      const original = this.requireMessage(group, replyToOperationId);
      const previous = original.peerMessage;
      if (
        previous.senderAssignmentId !== recipientAssignmentId ||
        previous.senderAttemptId !== recipientAttemptId ||
        previous.senderConversationId !== recipientConversationId ||
        previous.recipientAssignmentId !== senderAssignmentId ||
        previous.recipientAttemptId !== senderAttemptId ||
        previous.recipientConversationId !== senderConversationId
      ) {
        throw new ConversationError(
          "conflict",
          "A reply must reverse the original message's assignment attempts.",
        );
      }
      const observed = await this.observe(original);
      if (observed.status !== "completed") {
        throw new ConversationError(
          "delivery_not_ready",
          "Wait for the original message's exact receiving turn before replying.",
        );
      }
    }
    const { entry, created } = this.journal.claim({
      scope: group.scope,
      routeId: group.routeId,
      kind: "peer-message",
      delegationPolicyAuthority: this.policy?.enforcementIdentity,
      queueMeterAuthority: this.delivery.queueMeterAuthority,
      delegationRouteAuthority:
        sender.delegationRouteAuthority ??
        recipient.delegationRouteAuthority ??
        this.delivery.authority(),
      operationId,
      ownerOperationId: `peer-message-${hash([group.scope, group.routeId, operationId])}`,
      digest,
      status: "pending",
      conversationId: recipientConversationId,
      peerMessage: binding,
    });
    if (
      entry.kind !== "peer-message" ||
      entry.routeId !== group.routeId ||
      entry.digest !== digest
    ) {
      throw new ConversationError(
        "conflict",
        "The operation key already names a different request.",
      );
    }
    const policy = this.policy;
    if (!created) await verifyDelegationReplay(policy, entry, "peer_message");
    let funded = false;
    return peerView(
      await this.delivery.send(
        entry,
        created,
        {
          conversationId: recipientConversationId,
          textDigest: binding.textDigest,
        },
        text,
        followupBinding(binding),
        undefined,
        policy
          ? async (current, extra, intent) => {
              const [senderTask, recipientTask] = await Promise.all([
                this.active(sender),
                this.active(recipient),
              ]);
              const senderState = senderTask.status;
              const recipientState = recipientTask.status;
              funded = recipientTask.spend_reservation_id !== undefined;
              const authorized = await policy.dispatch(
                current,
                "peer_message",
                recipientAssignmentId,
                {
                  ...extra,
                  group_id: groupId,
                  peer_group_id: group.ownerOperationId,
                  sender_assignment_id: senderAssignmentId,
                  sender_attempt_id: senderAttemptId,
                  recipient_assignment_id: recipientAssignmentId,
                  recipient_attempt_id: recipientAttemptId,
                  recipient_conversation_id: recipientConversationId,
                  sender_state: senderState,
                  recipient_state: recipientState,
                  reply_to_operation_id: binding.replyToOperationId,
                  message_bytes: Buffer.byteLength(input.text),
                },
                intent,
              );
              if (
                authorized.status !== "pending" &&
                authorized.status !== "uncertain"
              )
                return authorized;
              const [liveSender, liveRecipient] = await Promise.all([
                this.active(sender),
                this.active(recipient),
              ]);
              if (
                senderState !== liveSender.status ||
                recipientState !== liveRecipient.status
              ) {
                throw new ConversationError(
                  "state_changed",
                  "The delegation peers changed state during authorization.",
                );
              }
              return authorized;
            }
          : undefined,
        () => funded,
      ),
      binding,
    );
  }

  private async active(member: JournalEntry, afterTurn = false) {
    const task = await readAssignmentTask(this.owner, member);
    const live =
      ["running", "waiting", "needs_input"].includes(task.status) ||
      (afterTurn && task.status === "awaiting_report");
    if (
      task.cancellation_requested ||
      !live ||
      this.journal.replacementOf(member)
    ) {
      throw new ConversationError(
        "assignment_not_ready",
        "Peer messages require current active assignment attempts.",
      );
    }
    return task;
  }

  inspect(group: JournalEntry, operationId: string) {
    return this.observe(this.requireMessage(group, operationId));
  }

  async releaseAuthority(group: JournalEntry, operationId: string) {
    const entry = this.requireMessage(group, operationId);
    const binding = entry.peerMessage;
    if (entry.conversationId !== binding.recipientConversationId)
      throw new ConversationError(
        "authority_revoked",
        "The peer message no longer matches its receiving conversation.",
      );
    const receipt = await this.delivery.releaseAuthority(entry, {
      conversationId: binding.recipientConversationId,
      textDigest: binding.textDigest,
    });
    const members = this.journal.groupMembers(group);
    const sender = messageMember(
      members,
      binding.senderAssignmentId,
      binding.senderAttemptId,
    );
    const recipient = messageMember(
      members,
      binding.recipientAssignmentId,
      binding.recipientAttemptId,
    );
    if (
      sender.conversationId !== binding.senderConversationId ||
      recipient.conversationId !== binding.recipientConversationId
    )
      throw new ConversationError(
        "unauthorized",
        "The peer message no longer matches its bound conversations.",
      );
    let parties: [
      Awaited<ReturnType<PeerMessaging["active"]>>,
      Awaited<ReturnType<PeerMessaging["active"]>>,
    ];
    try {
      parties = await Promise.all([
        this.active(sender, true),
        this.active(recipient, true),
      ]);
    } catch (error) {
      if (
        error instanceof ConversationError &&
        error.code === "assignment_not_ready"
      )
        throw new ConversationError(
          "authority_revoked",
          "The message no longer has two active assignment attempts.",
        );
      throw error;
    }
    const [sending, receiving] = parties;
    return {
      ...receipt,
      binding: {
        ...followupBinding(binding),
        sender_state: sending.status,
        recipient_state: receiving.status,
      },
      context: {
        ...receipt.routeFacts,
        followup_kind: "peer_message",
        group_id: binding.groupId,
        sender_assignment_id: binding.senderAssignmentId,
        sender_attempt_id: binding.senderAttemptId,
        sender_state: sending.status,
        recipient_assignment_id: binding.recipientAssignmentId,
        recipient_attempt_id: binding.recipientAttemptId,
        recipient_state: receiving.status,
        ...(receiving.spend_reservation_id ? { delegation_funded: true } : {}),
        recipient_conversation_id: binding.recipientConversationId,
        reply_to_operation_id: binding.replyToOperationId,
      },
    };
  }

  private requireMessage(group: JournalEntry, operationId: string) {
    const entry = this.journal.get(group.scope, operationId);
    if (
      entry?.kind !== "peer-message" ||
      entry.routeId !== group.routeId ||
      entry.peerMessage?.groupId !== group.operationId
    ) {
      throw new ConversationError(
        "not_found",
        "The peer message does not belong to this delegation group.",
      );
    }
    return { ...entry, peerMessage: entry.peerMessage };
  }

  private async observe(
    entry: JournalEntry & { peerMessage: PeerMessageBinding },
  ) {
    const binding = entry.peerMessage;
    return peerView(
      await this.delivery.inspect(entry, {
        conversationId: binding.recipientConversationId,
        textDigest: binding.textDigest,
      }),
      binding,
    );
  }
}
