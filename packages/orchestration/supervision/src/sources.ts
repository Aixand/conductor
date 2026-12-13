import type {
  ConversationOperation,
  ConversationService,
} from "@conductor/conversation";
import type { DelegationService } from "@conductor/delegation";
import { jobControlReceipt } from "@conductor/runner";
import { z } from "zod";
import { SupervisionError, type Watch } from "./contracts.js";

type Conversations = Pick<
  ConversationService,
  "inspect" | "inspectOperation" | "result"
> &
  Partial<Pick<ConversationService, "history" | "delivery">>;
export type CarrierObservationOwner = {
  observations(input: {
    mailbox: string;
    after: number;
    instance?: string;
    tail?: boolean;
  }): Promise<unknown>;
};
export type ObservationOwners = {
  workflows?: {
    status(
      key: string,
    ): Promise<{ reference: { jobId: string | null } } | null>;
    result(
      key: string,
    ): Promise<{ id: string; state: string; status_sequence?: number }>;
  };
  conversationReceipts?: {
    inspect(
      operationId: string,
    ): Promise<
      Pick<
        ConversationOperation,
        "operationId" | "kind" | "status" | "conversationId" | "turnId"
      >
    >;
  };
  delegations?: {
    inspect(
      assignmentId: string,
      parent?: { ownerConversationId?: string; ownerRoute?: string },
    ): ReturnType<DelegationService["inspect"]>;
    result(
      assignmentId: string,
      parent?: { ownerConversationId?: string; ownerRoute?: string },
    ): ReturnType<DelegationService["result"]>;
  };
  carrier?: CarrierObservationOwner;
};

export type SourceCursor = { dataset: string; position: number };
type Observation = { status: string; data: unknown };
type ReadResult = {
  cursor: SourceCursor | null;
  items: (Observation & { sourceKey: string })[];
};

const position = z.int().nonnegative();
const workflowResult = z.looseObject({
  id: z.string().min(1),
  state: jobControlReceipt.shape.state,
  status_sequence: position.optional(),
});
const attention = z.object({ request_id: z.string().min(1), kind: z.string() });
const historyPage = z.object({
  schema: z.literal("conversation-manager/history-1"),
  history_id: z.string().min(1),
  head_cursor: position,
  cursor: position,
  has_more: z.boolean(),
  entries: z.array(
    z.object({
      history_cursor: position,
      kind: z.string(),
      turn_id: z.string().min(1).nullish(),
      payload: z.unknown(),
    }),
  ),
});
const inboxPage = z.object({
  instance: z.string().min(1),
  cursor: position,
  messages: z
    .array(
      z.object({
        id: z.int().positive(),
        sender: z.string().min(1),
        content: z.string(),
      }),
    )
    .max(50),
});

const terminal = z.looseObject({
  turn_id: z.string().min(1),
  status: z.enum([
    "completed",
    "failed",
    "interrupted",
    "cancelled",
    "canceled",
    "uncertain",
  ]),
});
const queueDelivery = z.object({
  schema: z.literal("conversation-manager/queued-delivery-1"),
  item: z.looseObject({
    queue_id: z.string().min(1),
    target_turn_id: z.string().min(1),
    mode: z.enum(["after_turn", "next_tool_completion"]),
    status: z.enum([
      "queued",
      "dispatching",
      "delivered",
      "removed",
      "failed",
      "uncertain",
    ]),
    turn_id: z.string().min(1).nullish(),
  }),
  outcome: z.string(),
  receipt: z
    .object({
      status: z.string(),
      result: z.object({ turn_id: z.string().min(1).optional() }).nullish(),
    })
    .nullish(),
});

export function missing(error: unknown) {
  return (
    error instanceof Error && "code" in error && error.code === "not_found"
  );
}

export async function readTurn(
  owner: Pick<Conversations, "result">,
  conversationId: string,
  turnId: string,
) {
  try {
    const result = terminal.parse(await owner.result(conversationId, turnId));
    if (result.turn_id !== turnId)
      throw new SupervisionError(
        "owner_receipt",
        "The conversation owner returned another turn.",
      );
    return result;
  } catch (error) {
    if (!missing(error)) throw error;
    return null;
  }
}

function requireOwner<T>(owner: T | undefined) {
  if (!owner)
    throw new SupervisionError(
      "unsupported_watch",
      "This host has no owner route for the requested watch.",
    );
  return owner;
}

function exact(matches: boolean): asserts matches {
  if (!matches)
    throw new SupervisionError(
      "watch_identity",
      "The owner did not return the exact watched identity.",
    );
}

function pagePosition(
  cursor: SourceCursor,
  dataset: string,
  end: number,
  positions: number[],
  head?: number,
) {
  if (cursor.dataset !== dataset)
    throw new SupervisionError(
      "stale_reference",
      "The watched source dataset changed.",
    );
  let prior = cursor.position;
  for (const next of positions) {
    exact(next > prior);
    prior = next;
  }
  exact(end === prior || (end === head && end >= prior));
  return { dataset, position: end };
}

export class Sources {
  constructor(
    private readonly conversations: Conversations,
    private readonly owners: ObservationOwners,
  ) {}

  private async message(operationId: string) {
    const receipt = await this.conversations
      .inspectOperation(operationId)
      .catch((error: unknown) => {
        if (!missing(error) || !this.owners.conversationReceipts) throw error;
        return this.owners.conversationReceipts.inspect(operationId);
      });
    exact(receipt.operationId === operationId && receipt.kind === "send");
    return receipt;
  }

  async prepare(target: Watch): Promise<{
    target: Watch;
    conversation: string | null;
    cursor: SourceCursor | null;
  }> {
    const conversation = await this.authorize(target);
    let cursor: SourceCursor | null = null;
    if (target.kind === "conversation_history") {
      const page = await this.history(
        target.conversationId,
        Number.MAX_SAFE_INTEGER,
        1,
      );
      cursor = {
        dataset: page.history_id,
        position: target.includeExisting ? 0 : page.head_cursor,
      };
    } else if (target.kind === "carrier_inbox") {
      const page = await this.inbox(target.mailbox, {
        after: 0,
        ...(!target.includeExisting && { tail: true }),
      });
      if (!target.includeExisting) exact(page.messages.length === 0);
      cursor = {
        dataset: page.instance,
        position: target.includeExisting ? 0 : page.cursor,
      };
    }
    return { target, conversation, cursor };
  }

  private async authorize(target: Watch): Promise<string | null> {
    switch (target.kind) {
      case "conversation_history":
        return target.conversationId;
      case "conversation_turn":
        await this.conversations.inspect(target.conversationId);
        return target.conversationId;
      case "conversation_receipt":
        return (await this.message(target.operationId)).conversationId;
      case "conversation_queue":
        await this.conversations.inspect(target.conversationId);
        return target.conversationId;
      case "workflow_job": {
        const status = await requireOwner(this.owners.workflows).status(
          target.key,
        );
        exact(status?.reference.jobId === target.jobId);
        return null;
      }
      case "delegated_report": {
        const task = await requireOwner(this.owners.delegations).inspect(
          target.assignmentId,
          target,
        );
        exact(
          task.assignmentId === target.assignmentId &&
            task.attemptId === target.attemptId &&
            (target.ownerConversationId === undefined ||
              task.parentConversationId === target.ownerConversationId),
        );
        return null;
      }
      case "carrier_inbox":
      case "timer":
        return null;
    }
  }

  private async history(
    conversationId: string,
    cursor: number,
    limit = 12,
  ): Promise<z.infer<typeof historyPage>> {
    const owner = this.conversations;
    const history = requireOwner(owner.history);
    return historyPage.parse(
      await history.call(owner, conversationId, cursor, limit, true),
    );
  }

  private async inbox(
    mailbox: string,
    input: Omit<
      Parameters<CarrierObservationOwner["observations"]>[0],
      "mailbox"
    >,
  ) {
    return inboxPage.parse(
      await requireOwner(this.owners.carrier).observations({
        mailbox,
        ...input,
      }),
    );
  }

  async read(
    target: Watch,
    cursor: SourceCursor | null,
  ): Promise<ReadResult | null> {
    if (target.kind === "timer") return null;
    if (target.kind === "workflow_job")
      return this.readWorkflow(target, cursor);
    if (target.kind === "conversation_history") {
      exact(cursor !== null);
      const page = await this.history(target.conversationId, cursor.position);
      const next = pagePosition(
        cursor,
        page.history_id,
        page.cursor,
        page.entries.map((entry) => entry.history_cursor),
        page.has_more ? undefined : page.head_cursor,
      );
      if (page.head_cursor < next.position)
        throw new SupervisionError(
          "stale_reference",
          "The retained conversation history moved behind the watch cursor.",
        );
      const items = [];
      for (const entry of page.entries) {
        if (!entry.turn_id) continue;
        const identity = {
          conversationId: target.conversationId,
          turnId: entry.turn_id,
          historyCursor: entry.history_cursor,
        };
        if (entry.kind === "request.pending") {
          const request = attention.parse(entry.payload);
          items.push({
            sourceKey: JSON.stringify([
              next.dataset,
              entry.turn_id,
              request.request_id,
            ]),
            status: "needs_input",
            data: {
              ...identity,
              requestId: request.request_id,
              requestKind: request.kind,
            },
          });
          continue;
        }
        if (entry.kind !== "turn.completed") continue;
        const result = await readTurn(
          this.conversations,
          target.conversationId,
          entry.turn_id,
        ).catch((error: unknown) => {
          if (
            error instanceof Error &&
            "code" in error &&
            error.code === "response_limit"
          )
            return null;
          throw error;
        });
        const settlement = terminal
          .pick({ status: true })
          .parse(result ?? entry.payload);
        items.push({
          sourceKey: JSON.stringify([next.dataset, entry.turn_id]),
          status: result?.status ?? settlement.status,
          data: {
            ...identity,
            result,
            settlement,
          },
        });
      }
      return { cursor: next, items };
    }
    if (target.kind === "carrier_inbox") {
      exact(cursor !== null);
      const page = await this.inbox(target.mailbox, {
        after: cursor.position,
        instance: cursor.dataset,
      });
      const next = pagePosition(
        cursor,
        page.instance,
        page.cursor,
        page.messages.map((message) => message.id),
      );
      return {
        cursor: next,
        items: page.messages.map((message) => ({
          sourceKey: JSON.stringify([next.dataset, message.id]),
          status: "received",
          data: { mailbox: target.mailbox, instance: page.instance, message },
        })),
      };
    }
    const result = await this.readExact(target);
    return result
      ? { cursor: null, items: [{ ...result, sourceKey: "once" }] }
      : null;
  }

  private async readWorkflow(
    target: Extract<Watch, { kind: "workflow_job" }>,
    cursor: SourceCursor | null,
  ): Promise<ReadResult | null> {
    const data = workflowResult.parse(
      await requireOwner(this.owners.workflows).result(target.key),
    );
    exact(data.id === target.jobId);
    const sequence = data.status_sequence || undefined;
    if (
      cursor &&
      (cursor.dataset !== data.id ||
        sequence === undefined ||
        sequence < cursor.position)
    )
      throw new SupervisionError(
        "stale_reference",
        "Runner moved behind the retained workflow status sequence.",
      );
    const after = Math.max(target.afterSequence ?? 0, cursor?.position ?? 0);
    if (
      data.state === "queued" ||
      data.state === "running" ||
      (after && (sequence ?? 0) <= after)
    )
      return null;
    return {
      cursor:
        data.state === "uncertain" && sequence !== undefined
          ? { dataset: data.id, position: sequence }
          : null,
      items: [
        {
          sourceKey:
            sequence === undefined
              ? "once"
              : JSON.stringify(["workflow_job", target.key, data.id, sequence]),
          status: data.state,
          data,
        },
      ],
    };
  }

  private async readExact(
    target: Exclude<
      Watch,
      {
        kind:
          | "carrier_inbox"
          | "conversation_history"
          | "timer"
          | "workflow_job";
      }
    >,
  ): Promise<Observation | null> {
    switch (target.kind) {
      case "conversation_turn": {
        const data = await readTurn(
          this.conversations,
          target.conversationId,
          target.turnId,
        );
        return data ? { status: data.status, data } : null;
      }
      case "conversation_receipt": {
        const receipt = await this.message(target.operationId);
        if (["failed", "unsupported"].includes(receipt.status))
          return { status: receipt.status, data: { receipt } };
        if (
          !receipt.conversationId ||
          !receipt.turnId ||
          !["accepted", "completed"].includes(receipt.status)
        )
          return null;
        const result = await readTurn(
          this.conversations,
          receipt.conversationId,
          receipt.turnId,
        );
        return result
          ? { status: result.status, data: { receipt, result } }
          : null;
      }
      case "conversation_queue": {
        const owner = this.conversations;
        const delivery = requireOwner(owner.delivery);
        let data: z.infer<typeof queueDelivery>;
        try {
          data = queueDelivery.parse(
            await delivery.call(owner, target.conversationId, target.queueId),
          );
        } catch (error) {
          if (!missing(error)) throw error;
          return {
            status: "uncertain",
            data: { target, reason: "queue_evidence_unavailable" },
          };
        }
        exact(
          data.item.queue_id === target.queueId &&
            data.item.target_turn_id === target.targetTurnId &&
            data.item.mode === target.mode,
        );
        const { item, outcome, receipt } = data;
        if (outcome === "intent_conflict") return { status: "uncertain", data };
        if (item.status === "removed") return { status: "removed", data };
        if (outcome === "failed") return { status: "failed", data };
        const accepted =
          receipt && ["accepted", "completed"].includes(receipt.status);
        const turnId = accepted
          ? receipt.result?.turn_id
          : item.status === "delivered"
            ? item.turn_id
            : null;
        if (!turnId) {
          if (
            accepted ||
            item.status === "uncertain" ||
            item.status === "delivered"
          )
            return { status: "uncertain", data };
          return item.status === "failed" ? { status: "failed", data } : null;
        }
        exact(
          (turnId === target.targetTurnId) ===
            (target.mode === "next_tool_completion"),
        );
        const result = await readTurn(owner, target.conversationId, turnId);
        return result
          ? { status: result.status, data: { ...data, result } }
          : null;
      }
      case "delegated_report": {
        const data = await requireOwner(this.owners.delegations).result(
          target.assignmentId,
          target,
        );
        exact(
          data.assignmentId === target.assignmentId &&
            data.attemptId === target.attemptId,
        );
        return data.result ||
          [
            "completed",
            "failed",
            "cancelled",
            "uncertain",
            "needs_input",
          ].includes(data.status)
          ? { status: data.status, data }
          : null;
      }
    }
  }
}
