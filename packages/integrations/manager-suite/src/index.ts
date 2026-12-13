import { createHash, randomUUID } from "node:crypto";
import { constants } from "node:fs";
import { open, realpath, stat } from "node:fs/promises";
import { createConnection } from "node:net";
import { basename, dirname, isAbsolute, join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { z } from "zod";
import { openSuiteRelay, type SuiteRelayDescriptor } from "./suite-relay.js";

export {
  openSuiteRelay,
  type SuiteRelayDescriptor,
  suiteRelayDescriptor,
} from "./suite-relay.js";

const protocol = "orchestration-mcp/host-1";
const maxFrame = 1024 * 1024;
const descriptorSchema = z.object({
  protocol: z.literal(protocol),
  socket: z.string().min(1),
  token: z.string().min(1),
});
const replySchema = z.union([
  z.strictObject({ result: z.json() }),
  z.strictObject({
    error: z.object({
      code: z.string(),
      message: z.string(),
      uncertain: z.boolean().optional(),
    }),
  }),
]);
const receiptSchema = z.object({
  operation_id: z.string(),
  child_operation_id: z.string(),
  target_id: z.string().optional(),
  tool: z.string().optional(),
  status: z.enum(["completed", "uncertain", "failed", "unsupported"]),
  result: z.json().optional(),
  error: z.object({ code: z.string(), message: z.string() }).optional(),
});
const inspectionSchema = z.object({
  operation: receiptSchema,
  sdk_evidence: z.json().optional(),
});

export type Provider = "codex" | "opencode";
export type OwnerReceipt = z.infer<typeof receiptSchema>;
export type OwnerInspection = z.infer<typeof inspectionSchema>;
export type JsonValue = z.infer<ReturnType<typeof z.json>>;
export type ConversationControl =
  | { action: "resume" | "close" | "fork" }
  | { action: "interrupt"; turnId: string }
  | { action: "steer"; turnId: string; text: string }
  | {
      action: "queue";
      turnId: string;
      text: string;
      mode: "after_turn" | "next_tool_completion";
    }
  | {
      action: "answer";
      requestId: string;
      response: { [key: string]: JsonValue };
    };

export interface ConversationOwner {
  readonly routeId: string;
  listTargets(provider: Provider): Promise<JsonValue>;
  start(input: {
    operationId: string;
    provider: Provider;
    environmentId: string;
    cwd: string;
    title?: string;
    model?: string;
    resources?: JsonValue;
    concurrent?: boolean;
    ownerContext?: string;
  }): Promise<OwnerReceipt>;
  send(input: {
    operationId: string;
    conversationId: string;
    text: string;
  }): Promise<OwnerReceipt>;
  lookup(
    operationId: string,
    operation?: { kind: string; conversationId: string | null },
  ): Promise<OwnerInspection>;
  capabilities(conversationId: string): Promise<JsonValue>;
  delivery(conversationId: string, queueId: string): Promise<JsonValue>;
  control(
    conversationId: string,
    operationId: string,
    command: ConversationControl,
  ): Promise<OwnerReceipt>;
  startNative(input: {
    operationId: string;
    provider: string;
    profile: string;
    environmentId: string;
    cwd: string;
    model?: string;
    args?: string[];
    concurrent?: boolean;
  }): Promise<OwnerReceipt>;
  inspectNative(executionId: string): Promise<JsonValue>;
  nativeOutput(executionId: string, fromOffset: number): Promise<JsonValue>;
  stopNative(executionId: string, operationId: string): Promise<OwnerReceipt>;
  inspect(conversationId: string): Promise<JsonValue>;
  events(conversationId: string, afterSequence: number): Promise<JsonValue>;
  history?(
    conversationId: string,
    cursor: number,
    limit: number,
    supervisionEvents?: boolean,
  ): Promise<JsonValue>;
  result(conversationId: string, turnId: string): Promise<JsonValue>;
}

export interface DelegationOwner {
  readonly routeId: string;
  delegateConversation(input: {
    operationId: string;
    provider: Provider;
    environmentId: string;
    cwd: string;
    objective: string;
    title?: string;
    concurrent?: boolean;
    peerGroupId?: string;
  }): Promise<OwnerReceipt>;
  lookupDelegation(
    operationId: string,
    signal?: AbortSignal,
  ): Promise<OwnerInspection>;
  inspectDelegation(
    assignmentId: string,
    signal?: AbortSignal,
  ): Promise<JsonValue>;
  inspectDelegationBinding?(input: {
    sourceOperationId: string;
    assignmentId: string;
    attemptId: string;
  }): Promise<JsonValue>;
  result?(conversationId: string, turnId: string): Promise<JsonValue>;
  cancelDelegation?(input: {
    operationId: string;
    assignmentId: string;
    attemptId: string;
    conversationId: string;
    turnId: string;
  }): Promise<OwnerReceipt>;
  enqueueParentNotification?(
    conversationId: string,
    text: string,
    operationId: string,
    signal?: AbortSignal,
  ): Promise<OwnerReceipt>;
  enqueueConversationFollowup?(
    conversationId: string,
    text: string,
    operationId: string,
    signal?: AbortSignal,
  ): Promise<OwnerReceipt>;
  delivery?(
    conversationId: string,
    queueId: string,
    signal?: AbortSignal,
  ): Promise<JsonValue>;
  delegationEvents(
    assignmentId: string,
    afterSequence: number,
    limit: number,
  ): Promise<JsonValue>;
}

export class ManagerHostError extends Error {
  constructor(
    readonly code: string,
    message: string,
    readonly uncertain = false,
  ) {
    super(message);
    this.name = "ManagerHostError";
  }
}

async function readDescriptor(path: string) {
  const uid = process.getuid?.();
  if (uid === undefined) {
    throw new ManagerHostError(
      "unsupported_platform",
      "This adapter requires POSIX local IPC.",
    );
  }
  try {
    const directory = await realpath(dirname(resolve(path)));
    const home = await stat(directory);
    if (!home.isDirectory() || home.uid !== uid || home.mode & 0o077) {
      throw new Error("Host directory is not private.");
    }
    const file = await open(
      join(directory, basename(path)),
      constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK,
    );
    try {
      const info = await file.stat();
      if (!info.isFile() || info.uid !== uid || info.mode & 0o077) {
        throw new Error("Host descriptor is not private.");
      }
      const bytes = Buffer.alloc(4097);
      const { bytesRead } = await file.read(bytes, 0, bytes.length, 0);
      if (bytesRead === bytes.length)
        throw new Error("Host descriptor is too large.");
      const descriptor = descriptorSchema.parse(
        JSON.parse(bytes.subarray(0, bytesRead).toString("utf8")),
      );
      const socket = join(directory, "orchestration.sock");
      if (
        !isAbsolute(descriptor.socket) ||
        basename(descriptor.socket) !== "orchestration.sock" ||
        (await realpath(dirname(descriptor.socket))) !== directory
      ) {
        throw new Error("Socket is outside the host directory.");
      }
      return { ...descriptor, socket };
    } finally {
      await file.close();
    }
  } catch {
    throw new ManagerHostError(
      "host_descriptor",
      "Provide a private orchestration host connection.json in its state directory.",
    );
  }
}

type OwnerCall = (
  name: string,
  args: Record<string, unknown>,
  mutation?: boolean,
  signal?: AbortSignal,
) => Promise<JsonValue>;

export class ManagerHost implements ConversationOwner, DelegationOwner {
  private constructor(
    readonly routeId: string,
    private readonly call: OwnerCall,
  ) {}

  static async connect(
    path: string,
    timeoutMs = 175_000,
  ): Promise<ManagerHost> {
    z.number().int().positive().max(180_000).parse(timeoutMs);
    const descriptor = await readDescriptor(path);
    const routeId = createHash("sha256")
      .update(JSON.stringify([descriptor.socket, descriptor.token]))
      .digest("hex");
    return new ManagerHost(routeId, socketCall(descriptor, timeoutMs));
  }

  static async toolNames(path: string, timeoutMs = 2_000) {
    const descriptor = await readDescriptor(path);
    const list = socketCall(descriptor, timeoutMs, "tools/list");
    return z
      .array(z.object({ name: z.string() }))
      .max(1024)
      .parse(await list("", {}))
      .map(({ name }) => name);
  }

  static embedded(owner: string, descriptor: SuiteRelayDescriptor) {
    const relay = openSuiteRelay(descriptor);
    const reader = createInterface({ input: relay });
    const replies = reader[Symbol.asyncIterator]();
    relay.on("error", () => reader.close());
    let previous: Promise<void> = Promise.resolve();
    const send: OwnerCall = async (name, args, mutation = false) => {
      try {
        relay.write(`${JSON.stringify({ name, args })}\n`);
        const { done, value } = await replies.next();
        if (!done && Buffer.byteLength(value) <= maxFrame) {
          const reply = replySchema.parse(JSON.parse(value));
          if ("result" in reply) return reply.result;
          throw new ManagerHostError(
            reply.error.code,
            reply.error.message,
            reply.error.uncertain,
          );
        }
      } catch (error) {
        if (error instanceof ManagerHostError) throw error;
      }
      throw new ManagerHostError(
        "host_unavailable",
        "The embedded Suite owner did not confirm the reply.",
        mutation,
      );
    };
    const call: OwnerCall = (name, args, mutation) => {
      const reply = previous.then(() => send(name, args, mutation));
      previous = reply.then(
        () => undefined,
        () => undefined,
      );
      return reply;
    };
    return {
      owner: new ManagerHost(`suite-embedded:${owner}`, call),
      request: call,
      close() {
        reader.close();
        relay.destroy();
      },
    };
  }

  static embeddedDelegation(owner: string, descriptor: SuiteRelayDescriptor) {
    return ManagerHost.embedded(owner, descriptor);
  }

  listTargets(provider: Provider) {
    return this.call("list_execution_agents", { provider });
  }

  start(input: Parameters<ConversationOwner["start"]>[0]) {
    return this.mutate("start_conversation", {
      operation_id: input.operationId,
      provider: input.provider,
      environment_id: input.environmentId,
      cwd: input.cwd,
      title: input.title,
      settings: input.model ? { model: input.model } : undefined,
      resources: input.resources,
      concurrent: input.concurrent,
      owner_context: input.ownerContext,
    });
  }

  send(input: Parameters<ConversationOwner["send"]>[0]) {
    return this.mutate("send_conversation_message", {
      operation_id: input.operationId,
      conversation_id: input.conversationId,
      text: input.text,
    });
  }

  delegateConversation(
    input: Parameters<DelegationOwner["delegateConversation"]>[0],
  ) {
    return this.mutate("delegate_conversation_task", {
      operation_id: input.operationId,
      provider: input.provider,
      environment_id: input.environmentId,
      cwd: input.cwd,
      instruction: input.objective,
      title: input.title,
      concurrent: input.concurrent,
      peer_group_id: input.peerGroupId,
    });
  }

  inspectDelegation(assignmentId: string, signal?: AbortSignal) {
    return this.call(
      "get_delegated_task",
      { task_id: assignmentId },
      false,
      signal,
    );
  }

  inspectDelegationBinding(
    input: Parameters<
      NonNullable<DelegationOwner["inspectDelegationBinding"]>
    >[0],
  ) {
    return this.call("inspect_delegated_task_binding", {
      source_operation_id: input.sourceOperationId,
      task_id: input.assignmentId,
      attempt_id: input.attemptId,
    });
  }

  cancelDelegation(
    input: Parameters<NonNullable<DelegationOwner["cancelDelegation"]>>[0],
  ) {
    return this.mutate("cancel_delegated_task", {
      operation_id: input.operationId,
      task_id: input.assignmentId,
      attempt_id: input.attemptId,
      execution_id: input.conversationId,
      turn_id: input.turnId,
    });
  }

  delegationEvents(assignmentId: string, afterSequence: number, limit: number) {
    return this.call("read_delegated_task_events", {
      task_id: assignmentId,
      after_sequence: afterSequence,
      limit,
    });
  }

  async lookup(operationId: string): Promise<OwnerInspection> {
    return this.lookupDelegation(operationId);
  }

  async lookupDelegation(
    operationId: string,
    signal?: AbortSignal,
  ): Promise<OwnerInspection> {
    return inspectionSchema.parse(
      await this.call(
        "inspect_execution_operation",
        {
          operation_id: operationId,
        },
        false,
        signal,
      ),
    );
  }

  capabilities(conversationId: string) {
    return this.call("get_conversation_capabilities", {
      conversation_id: conversationId,
    });
  }

  delivery(conversationId: string, queueId: string, signal?: AbortSignal) {
    return this.call(
      "inspect_conversation_delivery",
      {
        conversation_id: conversationId,
        queue_id: queueId,
      },
      false,
      signal,
    );
  }

  enqueueParentNotification(
    conversationId: string,
    text: string,
    operationId: string,
    signal?: AbortSignal,
  ) {
    return this.enqueueConversationFollowup(
      conversationId,
      text,
      operationId,
      signal,
    );
  }

  enqueueConversationFollowup(
    conversationId: string,
    text: string,
    operationId: string,
    signal?: AbortSignal,
  ) {
    return this.mutate(
      "queue_conversation_followup",
      { conversation_id: conversationId, text, operation_id: operationId },
      signal,
    );
  }
  control(
    conversationId: string,
    operationId: string,
    command: ConversationControl,
  ) {
    const base = { conversation_id: conversationId, operation_id: operationId };
    switch (command.action) {
      case "resume":
        return this.mutate("resume_conversation", base);
      case "fork":
        return this.mutate("fork_conversation", base);
      case "close":
        return this.mutate("close_conversation", base);
      case "interrupt":
        return this.mutate("cancel_conversation_turn", {
          ...base,
          turn_id: command.turnId,
        });
      case "steer":
        return this.mutate("steer_conversation", {
          ...base,
          expected_turn_id: command.turnId,
          text: command.text,
        });
      case "queue":
        return this.mutate("queue_conversation_message", {
          ...base,
          expected_turn_id: command.turnId,
          text: command.text,
          mode: command.mode,
        });
      case "answer":
        return this.mutate("answer_conversation_request", {
          ...base,
          request_id: command.requestId,
          response: command.response,
        });
    }
  }

  startNative(input: Parameters<ConversationOwner["startNative"]>[0]) {
    return this.mutate("start_terminal_execution", {
      operation_id: input.operationId,
      provider: input.provider,
      profile: input.profile,
      environment_id: input.environmentId,
      cwd: input.cwd,
      model: input.model,
      args: input.args,
      concurrent: input.concurrent,
    });
  }

  inspectNative(executionId: string) {
    return this.call("inspect_terminal_execution", {
      execution_id: executionId,
    });
  }

  nativeOutput(executionId: string, fromOffset: number) {
    return this.call("read_terminal_output", {
      execution_id: executionId,
      from_offset: fromOffset,
    });
  }

  stopNative(executionId: string, operationId: string) {
    return this.mutate("stop_terminal_execution", {
      execution_id: executionId,
      operation_id: operationId,
    });
  }

  inspect(conversationId: string) {
    return this.call("inspect_conversation", {
      conversation_id: conversationId,
    });
  }

  events(conversationId: string, afterSequence: number) {
    return this.call("read_conversation_events", {
      conversation_id: conversationId,
      after_sequence: afterSequence,
    });
  }

  history(
    conversationId: string,
    cursor: number,
    limit: number,
    supervisionEvents = false,
  ) {
    return this.call("read_conversation_history", {
      conversation_id: conversationId,
      cursor,
      limit,
      include_transcript: false,
      ...(supervisionEvents ? { supervision_events: true } : {}),
    });
  }

  result(conversationId: string, turnId: string) {
    return this.call("get_conversation_result", {
      conversation_id: conversationId,
      turn_id: turnId,
    });
  }

  private async mutate(
    name: string,
    args: Record<string, unknown>,
    signal?: AbortSignal,
  ) {
    const raw = await this.call(name, args, true, signal);
    const parsed = receiptSchema.safeParse(raw);
    if (!parsed.success) {
      throw new ManagerHostError(
        "invalid_receipt",
        "The host returned an invalid receipt.",
        true,
      );
    }
    return parsed.data;
  }
}

function socketCall(
  descriptor: z.infer<typeof descriptorSchema>,
  timeoutMs: number,
  method = "tools/call",
): OwnerCall {
  return (name, args, mutation = false, signal) => {
    if (signal?.aborted) return Promise.reject(signal.reason);
    const request = {
      protocol,
      token: descriptor.token,
      method,
      name,
      arguments: args,
      request_id: randomUUID(),
    };
    const frame = Buffer.from(`${JSON.stringify(request)}\n`);
    if (frame.length > maxFrame) {
      throw new ManagerHostError(
        "validation",
        "The request exceeds the host frame limit.",
      );
    }

    return new Promise((resolve, reject) => {
      const socket = createConnection(descriptor.socket);
      const response: Buffer[] = [];
      let size = 0;
      let sent = false;
      const interrupted = () => {
        const uncertain = mutation && sent;
        fail(
          new ManagerHostError(
            uncertain ? "uncertain" : "host_unavailable",
            uncertain
              ? "The host reply is unconfirmed."
              : "The selected host is unavailable.",
            uncertain,
          ),
        );
      };
      const finish = () => {
        clearTimeout(timer);
        signal?.removeEventListener("abort", abort);
        socket.destroy();
      };
      const fail = (error: Error) => {
        finish();
        reject(error);
      };
      const timer = setTimeout(interrupted, timeoutMs);
      const abort = () => fail(signal?.reason);
      signal?.addEventListener("abort", abort, { once: true });
      socket.once("connect", () => {
        sent = true;
        socket.write(frame);
      });
      socket.once("error", interrupted);
      socket.once("end", interrupted);
      socket.on("data", (chunk: Buffer) => {
        size += chunk.length;
        if (size > maxFrame) return interrupted();
        response.push(chunk);
        const end = chunk.indexOf(10);
        if (end < 0) return;
        if (end !== chunk.length - 1) return interrupted();

        try {
          const bytes = Buffer.concat(response, size);
          const reply = replySchema.parse(
            JSON.parse(bytes.subarray(0, -1).toString("utf8")),
          );
          if ("error" in reply) {
            const { code, message, uncertain } = reply.error;
            return fail(
              new ManagerHostError(
                code,
                message,
                uncertain || (mutation && code === "response_limit"),
              ),
            );
          }
          finish();
          resolve(reply.result);
        } catch {
          interrupted();
        }
      });
    });
  };
}
