import {
  ManagerHostError,
  openSuiteRelay,
  type SuiteRelayDescriptor,
  suiteRelayDescriptor,
} from "@conductor/manager-suite";
import { z } from "zod";
import { id } from "./contracts.js";
import { ConversationError } from "./index.js";
import { ConversationJournal } from "./journal.js";

const digest = z.string().regex(/^[0-9a-f]{64}$/);
const requestSchema = z.strictObject({
  operationId: id,
  intent: digest.optional(),
});
const failure = z.object({
  code: z.string(),
  message: z.string(),
});
const receipt = z.object({
  operation_id: id,
  child_operation_id: id,
  status: z.enum(["completed", "uncertain", "failed", "unsupported"]),
  error: failure.nullish(),
});
const reply = z.union([
  z.strictObject({ result: receipt }),
  z.strictObject({ error: failure.extend({ uncertain: z.boolean() }) }),
]);
const environment = z.strictObject({
  descriptor: suiteRelayDescriptor,
  scope: z.uuid(),
  route: digest,
  stateDirectory: z.string().min(1),
});

function receiveReceipt(
  descriptor: SuiteRelayDescriptor,
  method: string,
  operationId: string,
) {
  return new Promise<z.infer<typeof receipt>>((resolve, reject) => {
    const socket = openSuiteRelay(descriptor);
    const unavailable = () => {
      socket.destroy();
      reject(
        new ManagerHostError(
          "host_unavailable",
          "The embedded Suite execution owner could not confirm the operation.",
          method === "dispatch",
        ),
      );
    };
    socket.setTimeout(65_000, unavailable);
    socket.once("error", unavailable);
    socket.once("end", unavailable);
    const chunks: Buffer[] = [];
    let size = 0;
    socket.on("data", (chunk: Buffer) => {
      size += chunk.length;
      if (size > 65536) return unavailable();
      chunks.push(chunk);
      if (!chunk.includes(10)) return;
      try {
        const response = reply.parse(
          JSON.parse(Buffer.concat(chunks, size).toString("utf8")),
        );
        socket.destroy();
        if ("error" in response) {
          const { code, message, uncertain } = response.error;
          reject(new ManagerHostError(code, message, uncertain));
        } else {
          resolve(response.result);
        }
      } catch {
        unavailable();
      }
    });
    socket.end(`${JSON.stringify({ method, operationId })}\n`);
  });
}

export async function coordinateSuiteOperation(input: unknown) {
  const request = requestSchema.parse(input);
  const config = environment.parse({
    descriptor: process.env.CONDUCTOR_SUITE_FD,
    scope: process.env.CONDUCTOR_SUITE_CHAT,
    route: process.env.CONDUCTOR_SUITE_OWNER,
    stateDirectory: process.env.CONDUCTOR_STATE_DIR,
  });
  const journal = new ConversationJournal(config.stateDirectory);
  const scope = `suite-chat:${config.scope}`;
  const routeId = `suite-embedded:${config.route}`;
  try {
    const existing = journal.get(scope, request.operationId);
    if (!existing && !request.intent)
      throw new ConversationError(
        "not_found",
        "No Conductor operation has been admitted with that key.",
      );
    const { entry, created } = existing
      ? { entry: existing, created: false }
      : journal.claim({
          operationId: request.operationId,
          ownerOperationId: request.operationId,
          kind: "suite-chat",
          digest: request.intent ?? "",
          status: "pending",
          scope,
          routeId,
        });
    if (entry.routeId !== routeId)
      throw new ConversationError(
        "owner_changed",
        "Use the original Suite execution owner for this chat.",
      );
    if (request.intent && request.intent !== entry.digest)
      throw new ConversationError(
        "conflict",
        "The operation key already names a different request.",
      );

    let outcome: z.infer<typeof receipt>;
    try {
      outcome = await receiveReceipt(
        config.descriptor,
        created ? "dispatch" : "lookup",
        entry.ownerOperationId,
      );
    } catch (error) {
      if (!(error instanceof ManagerHostError)) throw error;
      if (!created && !["not_found", "host_unavailable"].includes(error.code))
        throw error;
      const confirmedFailure = created && !error.uncertain;
      return journal.finish(entry, {
        status: confirmedFailure ? "failed" : "uncertain",
        error: { code: error.code, message: error.message },
      });
    }
    if (
      outcome.operation_id !== entry.ownerOperationId ||
      (entry.ownerAttemptId &&
        entry.ownerAttemptId !== outcome.child_operation_id)
    )
      throw new ConversationError(
        "receipt_mismatch",
        "The owner receipt does not match this operation.",
      );
    return journal.finish(entry, {
      status: outcome.status,
      ownerAttemptId: outcome.child_operation_id,
      error: outcome.error ?? null,
    });
  } finally {
    journal.close();
  }
}
