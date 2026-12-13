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
};

export class QueuedDelivery {
  constructor(
    private readonly owner: DelegationOwner,
    private readonly journal: ConversationJournal,
  ) {}

  async send(
    entry: JournalEntry,
    created: boolean,
    destination: Destination,
    text: string,
    signal?: AbortSignal,
  ): Promise<QueueObservation> {
    if (!this.pending(entry)) return this.observe(entry, destination, signal);
    if (!created) {
      const recovered = await this.recover(entry, destination, signal);
      if (recovered) return this.observe(recovered, destination, signal);
    }

    const submit =
      this.owner.enqueueConversationFollowup ??
      (entry.kind === "parent-notification"
        ? this.owner.enqueueParentNotification
        : undefined);
    if (!submit)
      return this.snapshot(
        this.journal.finish(entry, {
          status: "unsupported",
          error: {
            code: "unsupported",
            message: "This owner does not support queued messages.",
          },
        }),
      );
    let receipt: OwnerReceipt;
    try {
      receipt = await readUntilAborted(
        () =>
          submit.call(
            this.owner,
            destination.conversationId,
            text,
            entry.ownerOperationId,
            signal,
          ),
        signal,
      );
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
    return {
      entry,
      queueState: entry.status === "completed" ? "delivered" : queueState,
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
    if (item.status === "removed") {
      return this.snapshot(
        this.journal.finish(entry, {
          status: "failed",
          error: {
            code: "queue_removed",
            message: "The message was removed from the destination queue.",
          },
        }),
        "removed",
      );
    }
    return this.snapshot(
      this.journal.finish(entry, { status: "accepted", error: null }),
      item.status,
    );
  }
}
