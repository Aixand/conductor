import type {
  ConversationOperation,
  ConversationService,
} from "@conductor/conversation";
import type { DelegationService } from "@conductor/delegation";
import {
  type WorkVerificationProof,
  type WorkVerificationTarget,
  workVerificationProofSchema,
} from "@conductor/manager-suite/work-manager";
import {
  type AutomationOrigin,
  combineAutomationOrigins,
} from "@conductor/operations";
import { jobControlReceipt } from "@conductor/runner";
import { z } from "zod";
import {
  SupervisionError,
  validateReplayLimit,
  type Watch,
} from "./contracts.js";

type Conversations = Pick<
  ConversationService,
  "inspect" | "inspectOperation" | "result"
> &
  Partial<
    Pick<
      ConversationService,
      "history" | "delivery" | "queueDeliveryOrigin" | "turnAutomationOrigin"
    >
  >;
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
    automationOrigin?(key: string): AutomationOrigin | undefined;
    workflowObservationOrigin?(
      key: string,
      snapshot: { id: string; control_sequence?: number },
    ): Promise<AutomationOrigin | undefined>;
  };
  conversationReceipts?: {
    inspect(
      operationId: string,
    ): Promise<
      Pick<
        ConversationOperation,
        | "operationId"
        | "kind"
        | "status"
        | "conversationId"
        | "turnId"
        | "automationOrigin"
      >
    >;
  };
  delegations?: {
    inspect(
      assignmentId: string,
      parent?: {
        attemptId: string;
        ownerConversationId?: string;
        ownerRoute?: string;
      },
    ): ReturnType<DelegationService["inspect"]>;
    result(
      assignmentId: string,
      parent?: {
        attemptId: string;
        ownerConversationId?: string;
        ownerRoute?: string;
      },
    ): ReturnType<DelegationService["result"]>;
  };
  carrier?: CarrierObservationOwner;
  workVerification?(
    target: WorkVerificationTarget,
  ): Promise<WorkVerificationProof | null>;
};

export function matchesWorkVerification(
  proof: WorkVerificationTarget,
  target: WorkVerificationTarget,
) {
  return (
    proof.owner === target.owner &&
    proof.workspaceId === target.workspaceId &&
    proof.workItemId === target.workItemId &&
    proof.definitionRevision === target.definitionRevision &&
    proof.reviewerId === target.reviewerId
  );
}

export type SourceCursor = {
  dataset: string;
  position: number;
  historyProof?: {
    sessionKey: string;
    origin: string | null;
    anchor: string | null;
  };
  /** Highest history head seen while draining a multi-page snapshot. */
  pendingHead?: number;
  replay?: { after: number; through: number; enforced: boolean };
};
export type CarrierReceipt = {
  instance: string;
  messageId: number;
  pending?: {
    operationId: string;
    mailbox: string;
    recipient: string;
    content: string;
  };
};
type AuthorizeTurn = (conversationId: string, turnId: string) => Promise<void>;
type Observation = {
  carrierReceipt?: CarrierReceipt;
  status: string;
  data: unknown;
  automationOrigin?: AutomationOrigin;
};
type ReadResult = {
  cursor: SourceCursor | null;
  items: (Observation & { sourceKey: string })[];
};

const position = z.int().nonnegative();
const workflowResult = z.looseObject({
  id: z.string().min(1),
  state: jobControlReceipt.shape.state,
  status_sequence: position.optional(),
  control_sequence: z.int().positive().optional(),
});
const attention = z.object({ request_id: z.string().min(1), kind: z.string() });
const historyDigest = z.string().regex(/^sha256:[a-f0-9]{64}$/u);
const historyPage = z.object({
  history_proof: z.strictObject({
    session_key: historyDigest,
    origin: historyDigest.nullable(),
    after: historyDigest.nullable(),
    through: historyDigest.nullable(),
  }),
  schema: z.literal("conversation-manager/history-1"),
  history_id: z.string().min(1),
  head_cursor: position,
  cursor: position,
  has_more: z.boolean(),
  entries: z.array(
    z.object({
      history_cursor: position,
      history_event_ref: historyDigest.nullish(),
      kind: z.enum(["request.pending", "turn.completed"]),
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
        supervisionOperationId: z
          .string()
          .regex(/^supervision:[0-9a-f]{64}$/)
          .optional(),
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
      "expired",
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
  exact(head === undefined ? end === prior : end === head && end >= prior);
  return { ...cursor, position: end };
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

  async prepare(
    target: Watch,
    enforced = false,
  ): Promise<{
    target: Watch;
    conversation: string | null;
    cursor: SourceCursor | null;
  }> {
    validateReplayLimit(target);
    const conversation = await this.authorize(target);
    let cursor: SourceCursor | null = null;
    if (target.kind === "conversation_history") {
      const page = await this.history(
        target.conversationId,
        Number.MAX_SAFE_INTEGER,
        1,
      );
      exact(page.entries.length === 0);
      cursor = {
        dataset: page.history_id,
        position: page.head_cursor,
        historyProof: {
          sessionKey: page.history_proof.session_key,
          origin: page.history_proof.origin,
          anchor: page.history_proof.through,
        },
      };
    } else if (target.kind === "carrier_inbox") {
      // A governed replay needs a complete high-water mark without fetching a message page.
      const tail =
        enforced || !target.includeExisting || target.replayLimit !== undefined;
      const page = await this.inbox(target.mailbox, {
        after: 0,
        ...(tail && { tail: true }),
      });
      if (tail) exact(page.messages.length === 0);
      cursor = { dataset: page.instance, position: page.cursor };
    }
    if (cursor && "includeExisting" in target && target.includeExisting) {
      const through = cursor.position;
      const after = Math.max(0, through - (target.replayLimit ?? through));
      cursor.position = after;
      if (target.kind === "conversation_history" && after < through) {
        cursor.pendingHead = through;
        // A bounded replay can seek to a global row belonging to another session.
        if (cursor.historyProof) cursor.historyProof.anchor = null;
      }
      if (enforced) cursor.replay = { after, through, enforced };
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
      case "work_verification":
        await this.verifyWork(target);
        return null;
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
    const page = historyPage.parse(
      await history.call(owner, conversationId, cursor, limit, true),
    );
    // Supervision projects only requests and settlements. The final page
    // advances over filtered rows, while intermediate pages must make progress.
    const proof = page.history_proof;
    const end = Math.min(page.cursor, page.head_cursor);
    exact((proof.origin !== null) === page.head_cursor > 0);
    exact((proof.through !== null) === end > 0);
    if (!cursor || cursor > page.head_cursor) exact(proof.after === null);
    if (end === cursor) exact(proof.after === proof.through);
    exact(page.entries.length <= limit);
    if (page.has_more)
      exact(page.entries.length > 0 && page.cursor < page.head_cursor);
    else exact(page.cursor === Math.max(cursor, page.head_cursor));
    return page;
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
    authorizeTurn?: AuthorizeTurn,
  ): Promise<ReadResult | null> {
    if (target.kind === "timer") return null;
    if (target.kind === "workflow_job")
      return this.readWorkflow(target, cursor);
    if (target.kind === "work_verification") {
      const proof = await this.verifyWork(target);
      if (!proof) return null;
      if (
        cursor &&
        (cursor.dataset !== proof.workItemId ||
          proof.sequence < cursor.position)
      )
        throw new SupervisionError(
          "stale_reference",
          "Work Manager moved behind the retained acceptance sequence.",
        );
      if (proof.sequence === cursor?.position) return null;
      return {
        cursor: { dataset: target.workItemId, position: proof.sequence },
        items: [
          {
            sourceKey: proof.acceptanceId,
            status: "completed",
            data: proof,
          },
        ],
      };
    }
    if (target.kind === "conversation_history") {
      exact(cursor !== null);
      const page = await this.history(target.conversationId, cursor.position);
      if (
        page.head_cursor <
        Math.max(
          cursor.position,
          cursor.pendingHead ?? 0,
          cursor.replay?.through ?? 0,
        )
      )
        throw new SupervisionError(
          "stale_reference",
          "The retained conversation history moved behind its last observed head.",
        );
      const proof = page.history_proof;
      const previous = cursor.historyProof;
      if (
        (previous && previous.sessionKey !== proof.session_key) ||
        (previous?.origin && previous.origin !== proof.origin) ||
        (previous?.anchor && previous.anchor !== proof.after) ||
        (!previous && cursor.position > 0 && !proof.after && !cursor.replay)
      )
        throw new SupervisionError(
          "stale_reference",
          "The retained conversation history no longer matches its saved boundary.",
        );
      const next = pagePosition(
        cursor,
        page.history_id,
        page.cursor,
        page.entries.map((entry) => entry.history_cursor),
        page.has_more ? undefined : page.head_cursor,
      );
      next.historyProof = {
        sessionKey: proof.session_key,
        origin: proof.origin,
        anchor: proof.through,
      };
      if (page.has_more) next.pendingHead = page.head_cursor;
      else delete next.pendingHead;
      const items = [];
      for (const entry of page.entries) {
        if (!entry.turn_id) continue;
        await authorizeTurn?.(target.conversationId, entry.turn_id);
        const source = [
          next.dataset,
          proof.session_key,
          proof.origin,
          entry.turn_id,
        ];
        const identity = {
          conversationId: target.conversationId,
          turnId: entry.turn_id,
          historyCursor: entry.history_cursor,
        };
        if (entry.kind === "request.pending") {
          const request = attention.parse(entry.payload);
          items.push({
            sourceKey: JSON.stringify([...source, request.request_id]),
            status: "needs_input",
            automationOrigin: await this.conversations.turnAutomationOrigin?.(
              target.conversationId,
              entry.turn_id,
            ),
            data: {
              ...identity,
              requestId: request.request_id,
              requestKind: request.kind,
            },
          });
          continue;
        }
        const settlement = z
          .object({ status: terminal.shape.status })
          .parse(entry.payload);
        const artifact = await readTurn(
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
        if (
          artifact &&
          (artifact.status !== settlement.status ||
            (artifact.session_key !== undefined &&
              artifact.session_key !== proof.session_key) ||
            (artifact.history_event_ref ?? null) !==
              (entry.history_event_ref ?? null) ||
            (entry.history_event_ref &&
              artifact.session_key !== proof.session_key))
        )
          throw new SupervisionError(
            "stale_reference",
            "The retained turn result does not match its completion event.",
          );
        // Older and externally observed settlements can establish status only.
        // Never attach text by turn ID alone.
        const result =
          entry.history_event_ref && artifact ? { ...artifact } : null;
        if (result) delete result.history_event_ref;
        items.push({
          sourceKey: JSON.stringify(source),
          status: settlement.status,
          automationOrigin: await this.conversations.turnAutomationOrigin?.(
            target.conversationId,
            entry.turn_id,
          ),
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
        items: page.messages.map(({ supervisionOperationId, ...message }) => ({
          sourceKey: JSON.stringify([next.dataset, message.id]),
          status: "received",
          data: { mailbox: target.mailbox, instance: page.instance, message },
          carrierReceipt: {
            instance: page.instance,
            messageId: message.id,
            ...(supervisionOperationId && {
              pending: {
                operationId: supervisionOperationId,
                mailbox: target.mailbox,
                recipient: message.sender,
                content: message.content,
              },
            }),
          },
        })),
      };
    }
    const result = await this.readExact(target, authorizeTurn);
    return result
      ? { cursor: null, items: [{ ...result, sourceKey: "once" }] }
      : null;
  }

  async verifyWork(target: WorkVerificationTarget) {
    const selection = {
      owner: target.owner,
      workspaceId: target.workspaceId,
      workItemId: target.workItemId,
      definitionRevision: target.definitionRevision,
      reviewerId: target.reviewerId,
    };
    const result = workVerificationProofSchema
      .nullable()
      .parse(await requireOwner(this.owners.workVerification)(selection));
    if (result) exact(matchesWorkVerification(result, target));
    return result;
  }

  private async readWorkflow(
    target: Extract<Watch, { kind: "workflow_job" }>,
    cursor: SourceCursor | null,
  ): Promise<ReadResult | null> {
    const owner = requireOwner(this.owners.workflows);
    const data = workflowResult.parse(await owner.result(target.key));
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
          automationOrigin: owner.workflowObservationOrigin
            ? await owner.workflowObservationOrigin(target.key, data)
            : owner.automationOrigin?.(target.key),
        },
      ],
    };
  }

  private async readExact(
    target: Exclude<
      Watch,
      {
        kind:
          | "work_verification"
          | "carrier_inbox"
          | "conversation_history"
          | "timer"
          | "workflow_job";
      }
    >,
    authorizeTurn?: AuthorizeTurn,
  ): Promise<Observation | null> {
    switch (target.kind) {
      case "conversation_turn": {
        const data = await readTurn(
          this.conversations,
          target.conversationId,
          target.turnId,
        );
        return data
          ? {
              status: data.status,
              data,
              automationOrigin: await this.conversations.turnAutomationOrigin?.(
                target.conversationId,
                target.turnId,
              ),
            }
          : null;
      }
      case "conversation_receipt": {
        const { automationOrigin, ...receipt } = await this.message(
          target.operationId,
        );
        if (["failed", "unsupported"].includes(receipt.status))
          return {
            status: receipt.status,
            data: { receipt },
            automationOrigin,
          };
        if (
          !receipt.conversationId ||
          !receipt.turnId ||
          !["accepted", "completed"].includes(receipt.status)
        )
          return null;
        await authorizeTurn?.(receipt.conversationId, receipt.turnId);
        const result = await readTurn(
          this.conversations,
          receipt.conversationId,
          receipt.turnId,
        );
        return result
          ? {
              status: result.status,
              data: { receipt, result },
              automationOrigin:
                combineAutomationOrigins(
                  automationOrigin,
                  await this.conversations.turnAutomationOrigin?.(
                    receipt.conversationId,
                    receipt.turnId,
                  ),
                ) ?? undefined,
            }
          : null;
      }
      case "conversation_queue": {
        const owner = this.conversations;
        const delivery = requireOwner(owner.delivery);
        const automationOrigin = owner.queueDeliveryOrigin?.(
          target.conversationId,
          target.queueId,
        );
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
            automationOrigin,
          };
        }
        exact(
          data.item.queue_id === target.queueId &&
            data.item.target_turn_id === target.targetTurnId &&
            data.item.mode === target.mode,
        );
        const { item, outcome, receipt } = data;
        if (outcome === "intent_conflict")
          return { status: "uncertain", data, automationOrigin };
        if (item.status === "removed")
          return { status: "removed", data, automationOrigin };
        if (
          item.status === "expired" ||
          outcome === "failed" ||
          outcome === "target_ended"
        )
          return { status: "failed", data, automationOrigin };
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
            return { status: "uncertain", data, automationOrigin };
          return item.status === "failed"
            ? { status: "failed", data, automationOrigin }
            : null;
        }
        exact(
          (turnId === target.targetTurnId) ===
            (target.mode === "next_tool_completion"),
        );
        await authorizeTurn?.(target.conversationId, turnId);
        const result = await readTurn(owner, target.conversationId, turnId);
        return result
          ? {
              status: result.status,
              data: { ...data, result },
              automationOrigin:
                combineAutomationOrigins(
                  automationOrigin,
                  await owner.turnAutomationOrigin?.(
                    target.conversationId,
                    turnId,
                  ),
                ) ?? undefined,
            }
          : null;
      }
      case "delegated_report": {
        const { automationOrigin, ...data } = await requireOwner(
          this.owners.delegations,
        ).result(target.assignmentId, target);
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
          ? { status: data.status, data, automationOrigin }
          : null;
      }
    }
  }
}
