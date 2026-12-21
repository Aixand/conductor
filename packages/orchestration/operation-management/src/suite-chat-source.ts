import { join } from "node:path";
import { ConversationJournal } from "@conductor/conversation/journal";
import { ManagerHost } from "@conductor/manager-suite";
import {
  canonicalDigest,
  type OperationLink,
  type OperationSnapshot,
  OperationViewError,
  operationKey,
} from "@conductor/operations";
import Database from "better-sqlite3";
import { z } from "zod";
import type { OperationSource } from "./index.js";
import { adaptChanges, finalPhase, link, phase } from "./sources.js";

const optional = operationKey.nullish();
const journalEvidence = z.object({
  key: operationKey,
  kind: operationKey.optional(),
  status: operationKey,
  ownerOperationId: operationKey,
  ownerAttemptId: optional,
  detail: optional,
});
const details = z.object({
  conversation_id: optional,
  turn_id: optional,
  queue_id: optional,
  queue_status: optional,
  status: optional,
  turn_result_ref: optional,
  items: z.array(z.object({ queue_id: operationKey })).optional(),
});
const sdkResult = z.object({
  schema: z.literal("conversation-manager/operation-1"),
  result: details,
});
const receipt = z.object({
  schema: z.literal("orchestration-mcp/execution-operation-1"),
  operation_id: operationKey,
  child_operation_id: operationKey,
  target_id: operationKey,
  tool: operationKey,
  status: operationKey,
  result: z.unknown(),
  error: z.object({ code: operationKey }).nullish(),
});
const ownerEvidence = z.object({
  operation: receipt,
  sdk_evidence: z
    .object({
      schema: z.literal("conversation-manager/operation-1"),
      operation_id: operationKey,
      status: operationKey,
      result: z.unknown(),
    })
    .nullish()
    .catch(null),
});
const turnResult = z.object({ turn_id: operationKey, status: operationKey });
const historyPage = z.looseObject({
  cursor: z.int().nonnegative(),
  entries: z.array(z.looseObject({ history_cursor: z.int().positive() })),
});
type Receipt = z.infer<typeof receipt>;
const sendsTurn = (tool: string, turnId?: string | null) =>
  tool === "send_conversation_message" ||
  tool === "dispatch_conversation_queue" ||
  (tool === "run_conversation_command" && Boolean(turnId));

function receiptDetails(value: unknown) {
  return (
    sdkResult.safeParse(value).data?.result ?? details.safeParse(value).data
  );
}

function queueId(
  value: Receipt | undefined,
  data: ReturnType<typeof receiptDetails>,
) {
  if (value?.tool !== "queue_conversation_message") return undefined;
  const key = value.child_operation_id;
  return data?.queue_id === key ||
    data?.items?.some((item) => item.queue_id === key)
    ? key
    : undefined;
}

export function openSuiteChatSource(config: {
  chat: string;
  owner: string;
  ownerHome: string;
  startup: string;
  conversation?: string;
  journal?: { scope: string; directory: string };
  controls: boolean;
  descriptor: number;
}) {
  const owner = ManagerHost.embedded(config.owner, config.descriptor);
  const journalRoute = `suite-embedded:${config.owner}`;
  const binding = `suite-chat:${canonicalDigest([config.chat, journalRoute])}`;
  const journalScope = config.journal && `suite-chat:${config.journal.scope}`;
  let journal: ConversationJournal | undefined;
  const ownerDatabase = join(
    config.ownerHome,
    "execution-associations.sqlite3",
  );
  const close = () => {
    journal?.close();
    owner.close();
  };
  try {
    if (config.journal)
      journal = new ConversationJournal(config.journal.directory);
  } catch (error) {
    close();
    throw error;
  }

  function legacyRows(after: number, limit: number) {
    const database = new Database(ownerDatabase, {
      readonly: true,
      fileMustExist: true,
      timeout: 1000,
    });
    try {
      if (
        !database
          .prepare(
            "SELECT 1 FROM sqlite_schema WHERE name = 'execution_operations' AND type = 'table'",
          )
          .get()
      )
        return [];
      return database
        .prepare<
          [number, string, string | null, number],
          { sequence: number; body: string }
        >(`
        SELECT rowid AS sequence, body FROM execution_operations
        WHERE rowid > ? AND (id = ? OR
          (json_extract(body, '$.target_id') = ? AND json_extract(body, '$.tool') LIKE '%conversation%'))
        ORDER BY rowid LIMIT ?
      `)
        .all(after, config.startup, config.conversation ?? null, limit);
    } finally {
      database.close();
    }
  }

  function authorize(value: Receipt, key: string) {
    if (
      value.operation_id !== key ||
      (key === config.startup
        ? value.tool !== "start_conversation"
        : value.target_id !== config.conversation ||
          !value.tool.includes("conversation"))
    )
      throw new OperationViewError(
        "owner_conflict",
        "The receipt belongs to another Suite Chat.",
      );
  }

  function project(
    entry: z.output<typeof journalEvidence>,
    value?: Receipt,
    turn?: z.output<typeof turnResult>,
  ): OperationSnapshot {
    const data = receiptDetails(value?.result);
    const links: OperationLink[] = [];
    const conversation =
      entry.key === config.startup
        ? (data?.conversation_id ?? config.conversation)
        : config.conversation;
    link(links, "target", "conversation", binding, conversation);
    link(links, "target", "suite_chat", binding, config.chat);
    link(
      links,
      "attempt",
      "execution_operation",
      journalRoute,
      entry.ownerAttemptId,
    );
    const queue =
      queueId(value, data) ??
      (entry.kind === "queue" ? entry.ownerAttemptId : undefined);
    link(links, "delivery", "delivery", binding, queue);
    const admission = value?.status ?? entry.status;
    const admitted = ["accepted", "completed"].includes(admission);
    const executing = value
      ? sendsTurn(value.tool, data?.turn_id) ||
        value.tool === "queue_conversation_message"
      : entry.key !== config.startup && entry.kind !== "steer";
    if (executing)
      link(links, "turn", "turn", binding, turn?.turn_id ?? data?.turn_id);
    const current = turn
      ? phase(turn.status)
      : executing && admitted
        ? queue
          ? "waiting"
          : "accepted"
        : phase(admission);
    return {
      key: entry.key,
      owner: {
        kind: "suite_chat_operation",
        route: binding,
        id: entry.ownerOperationId,
      },
      externalId: entry.ownerAttemptId ?? undefined,
      phase: current,
      ownerState: turn?.status ?? admission,
      admitted,
      settled: finalPhase(current),
      result:
        (turn && finalPhase(current)) ||
        (!executing && admitted && value?.result != null)
          ? "available"
          : "pending",
      links,
      detail: value?.error?.code ?? entry.detail ?? undefined,
    };
  }

  function fromOwner(value: Receipt, key = value.operation_id) {
    return {
      key,
      ownerOperationId: value.operation_id,
      ownerAttemptId: value.child_operation_id,
      status: value.status,
    };
  }

  async function lookup(view: OperationSnapshot) {
    const evidence = ownerEvidence.parse(
      await owner.request("lookup", { key: view.owner.id }),
    );
    let value = evidence.operation;
    authorize(value, view.owner.id);
    if (view.externalId && value.child_operation_id !== view.externalId)
      throw new OperationViewError(
        "owner_conflict",
        "Suite returned another execution attempt.",
      );
    const sdk = evidence.sdk_evidence;
    const turn = receiptDetails(sdk?.result);
    const terminalSend =
      sendsTurn(value.tool, turn?.turn_id) &&
      sdk?.status === "failed" &&
      turn?.turn_id &&
      turn.turn_result_ref &&
      ["cancelled", "failed"].includes(turn.status ?? "");
    if (
      value.status === "uncertain" &&
      view.key !== config.startup &&
      sdk?.operation_id === value.child_operation_id &&
      (["accepted", "completed"].includes(sdk.status) || terminalSend)
    )
      value = {
        ...value,
        status: "completed",
        result: sdk.result,
        error: null,
      };
    return value;
  }

  async function readTurn(key: string, turnId: string) {
    const raw = await owner.request("turn-result", { key, turnId });
    const evidence = turnResult.parse(raw);
    if (evidence.turn_id !== turnId)
      throw new OperationViewError(
        "owner_conflict",
        "Suite returned another turn's result.",
      );
    return { evidence, raw };
  }

  const source: OperationSource = {
    kind: "conversation",
    binding,
    changes(after, limit) {
      if (journal && journalScope)
        return adaptChanges(
          journal.changes(
            journalScope,
            journalRoute,
            ["suite-chat", "queue", "queue-dispatch", "steer"],
            after,
            limit,
          ),
          journalEvidence,
          (entry) => project(entry),
        );
      return legacyRows(after, limit).map(({ sequence, body }) => {
        const value = receipt.parse(JSON.parse(body));
        authorize(value, value.operation_id);
        return { cursor: sequence, snapshot: project(fromOwner(value), value) };
      });
    },
    async observe(view) {
      const value = await lookup(view);
      const entry = fromOwner(value, view.key);
      const data = receiptDetails(value.result);
      if (
        !sendsTurn(value.tool, data?.turn_id) &&
        value.tool !== "queue_conversation_message"
      )
        return project(entry, value);
      let turn = data?.turn_id;
      const queue = queueId(value, data);
      if (!turn && queue) {
        const delivery = details.parse(
          await owner.request("delivery", {
            key: view.owner.id,
            queueId: queue,
          }),
        );
        if (delivery.queue_status === "expired")
          return {
            ...project(entry, value),
            ownerState: "expired",
            phase: "failed",
            settled: true,
            result: "unsupported",
            detail: "queue_expired",
          };
        turn = delivery.turn_id;
      }
      if (!turn) return project(entry, value);
      try {
        return project(
          entry,
          value,
          (await readTurn(view.owner.id, turn)).evidence,
        );
      } catch (error) {
        if (
          error instanceof Error &&
          "code" in error &&
          ["not_found", "turn_not_completed", "result_unavailable"].includes(
            String(error.code),
          )
        )
          return project(entry, {
            ...value,
            result: { ...data, turn_id: turn },
          });
        throw error;
      }
    },
    async result(view) {
      const turn = view.links.find(({ target }) => target.kind === "turn")
        ?.target.id;
      if (turn) return (await readTurn(view.owner.id, turn)).raw;
      return (await lookup(view)).result;
    },
    async events(view, after, limit) {
      return historyPage.parse(
        await owner.request("events", { key: view.owner.id, after, limit }),
      );
    },
    ...(config.controls && {
      canCancel: (snapshot: OperationSnapshot) =>
        snapshot.links.some(({ relation }) => relation === "turn"),
      async cancel(view: OperationSnapshot, ownerKey: string) {
        const turn = view.links.find(({ relation }) => relation === "turn")
          ?.target.id;
        if (!turn)
          throw new OperationViewError("unsupported", "No turn is bound.");
        const evidence = ownerEvidence.shape.operation.parse(
          await owner.request("cancel-turn", {
            key: view.owner.id,
            turnId: turn,
            ownerKey,
          }),
        );
        const sdk = ownerEvidence.shape.sdk_evidence.parse(evidence.result);
        if (
          evidence.operation_id !== ownerKey ||
          !["accepted", "completed"].includes(evidence.status) ||
          (sdk && !["accepted", "completed"].includes(sdk.status))
        )
          throw new OperationViewError(
            evidence.error?.code ?? sdk?.status ?? evidence.status,
            "Suite did not confirm cancellation for the recorded turn.",
          );
      },
    }),
  };
  return { source, close };
}
