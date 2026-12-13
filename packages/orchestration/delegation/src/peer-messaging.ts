import type {
  ConversationJournal,
  JournalEntry,
  PeerMessageBinding,
} from "@conductor/conversation/journal";
import { ConversationError, hash } from "@conductor/conversation/scope";
import type { DelegationOwner } from "@conductor/manager-suite";
import type { z } from "zod";
import type { peerMessageInput } from "./contracts.js";
import { QueuedDelivery, type QueueObservation } from "./queued-delivery.js";

function peerView(
  { entry, queueState }: QueueObservation,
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
  return member.conversationId;
}

export class PeerMessaging {
  private readonly delivery: QueuedDelivery;

  constructor(
    owner: DelegationOwner,
    private readonly journal: ConversationJournal,
  ) {
    this.delivery = new QueuedDelivery(owner, journal);
  }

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
    const senderConversationId = messageMember(
      members,
      senderAssignmentId,
      senderAttemptId,
    );
    const recipientConversationId = messageMember(
      members,
      recipientAssignmentId,
      recipientAttemptId,
    );
    if (recipientConversationId === senderConversationId) {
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
      operationId,
      ownerOperationId: `peer-message-${hash([group.scope, group.routeId, operationId])}`,
      digest,
      status: "pending",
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
    return peerView(
      await this.delivery.send(
        entry,
        created,
        {
          conversationId: recipientConversationId,
          textDigest: binding.textDigest,
        },
        text,
      ),
      binding,
    );
  }

  inspect(group: JournalEntry, operationId: string) {
    return this.observe(this.requireMessage(group, operationId));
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
