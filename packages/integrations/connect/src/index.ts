import { createHash } from "node:crypto";
import {
  type ConversationControl,
  type ConversationOwner,
  type JsonValue,
  ManagerHostError,
  type OwnerReceipt,
  openSuiteRelay,
  type Provider,
  type SuiteRelayDescriptor,
} from "@conductor/manager-suite";
import { z } from "zod";

const routeSchema = z.strictObject({
  deviceId: z.uuid(),
  deviceInstanceId: z.uuid(),
  profile: z.string().regex(/^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$/),
  environmentId: z.string().min(1).max(256),
  cwd: z.string().min(1).max(4096),
});
const replySchema = z.union([
  z.strictObject({ result: z.json() }),
  z.strictObject({
    error: z.object({
      code: z.string(),
      message: z.string(),
      uncertain: z.boolean(),
    }),
  }),
]);
const stateSchema = z.object({
  id: z.uuid(),
  status: z.string(),
  environmentId: z.string(),
  sessionRef: z
    .object({ session_id: z.string().min(1) })
    .nullable()
    .optional(),
});
const sdkReceipt = z.object({
  operation_id: z.string(),
  status: z.enum([
    "accepted",
    "completed",
    "failed",
    "unsupported",
    "uncertain",
  ]),
  result: z.json().optional(),
  error: z
    .object({ code: z.string(), message: z.string() })
    .nullable()
    .optional(),
});
const maxReply = 1024 * 1024;
const remotePrefixes = {
  send: "suite-send",
  interrupt: "suite-cancel",
  answer: "suite-answer",
};

type Rpc = (
  session: string,
  method: string,
  args: Record<string, unknown>,
  mutation?: boolean,
) => Promise<JsonValue>;

// The descriptor belongs to Suite's scoped Connect relay. Only
// Connect sees the pairing credentials, peer address, and HTTP transport.
export function connectRelay(descriptor: SuiteRelayDescriptor): Rpc {
  let used = false;
  return (session, method, args, mutation = false) => {
    if (used)
      throw new ManagerHostError(
        "unavailable",
        "Open a fresh Suite Connect request.",
      );
    used = true;
    return new Promise((resolve, reject) => {
      const socket = openSuiteRelay(descriptor);
      let size = 0;
      const chunks: Buffer[] = [];
      const interrupted = () => {
        socket.destroy();
        reject(
          new ManagerHostError(
            "host_unavailable",
            "The paired route could not confirm the reply.",
            mutation,
          ),
        );
      };
      socket.setTimeout(65_000, interrupted);
      socket.once("error", interrupted);
      socket.once("end", interrupted);
      socket.on("data", (buffer: Buffer) => {
        size += buffer.length;
        if (size > maxReply) return interrupted();
        chunks.push(buffer);
        if (!buffer.includes(10)) return;
        try {
          const reply = replySchema.parse(
            JSON.parse(Buffer.concat(chunks, size).toString("utf8")),
          );
          socket.destroy();
          if ("error" in reply) {
            reject(
              new ManagerHostError(
                reply.error.code === "connection_lost"
                  ? "host_unavailable"
                  : reply.error.code,
                reply.error.message,
                reply.error.uncertain,
              ),
            );
          } else {
            resolve(reply.result);
          }
        } catch {
          interrupted();
        }
      });
      socket.end(`${JSON.stringify({ session, method, args })}\n`);
    });
  };
}

export class ConnectConversationOwner implements ConversationOwner {
  readonly routeId: string;
  private readonly route: z.infer<typeof routeSchema>;

  constructor(
    route: unknown,
    private readonly rpc: Rpc,
  ) {
    this.route = routeSchema.parse(route);
    this.routeId = `connect:${createHash("sha256").update(JSON.stringify(this.route)).digest("hex")}`;
  }

  async listTargets(provider: Provider) {
    return {
      agents:
        provider === "codex"
          ? [
              {
                provider,
                environment_id: this.route.environmentId,
                profile: this.route.profile,
                device_id: this.route.deviceId,
                instance_id: this.route.deviceInstanceId,
              },
            ]
          : [],
    };
  }

  async start(input: Parameters<ConversationOwner["start"]>[0]) {
    if (
      input.provider !== "codex" ||
      input.environmentId !== this.route.environmentId
    ) {
      throw new ManagerHostError(
        "unsupported",
        "Select the configured remote Codex environment.",
      );
    }
    if (input.model || input.resources) {
      return this.unsupported();
    }
    return this.readStart(
      input.operationId,
      await this.rpc(
        input.operationId,
        "create",
        {
          cwd: this.route.cwd,
          profile: this.route.profile,
          expectedEnvironmentId: this.route.environmentId,
          permissionMode: "read-only",
        },
        true,
      ),
    );
  }

  async send(input: Parameters<ConversationOwner["send"]>[0]) {
    return this.change(
      input.conversationId,
      "send",
      "send",
      input.operationId,
      { text: input.text },
    );
  }

  async lookup(
    operationId: string,
    operation?: { kind: string; conversationId: string | null },
  ) {
    if (operation?.kind === "start") {
      return {
        operation: this.readStart(
          operationId,
          await this.rpc(operationId, "state", {}),
        ),
      };
    }
    const prefix =
      remotePrefixes[operation?.kind as keyof typeof remotePrefixes];
    if (!operation?.conversationId || !prefix)
      throw new ManagerHostError("not_found", "No paired operation binding.");
    const evidence = await this.rpc(operation.conversationId, "operation", {
      operationId: `${prefix}:${operationId}`,
    });
    return {
      operation: this.readMutation(
        operationId,
        `${prefix}:${operationId}`,
        evidence,
      ),
    };
  }

  inspect(conversationId: string) {
    return this.rpc(conversationId, "chat_state", {});
  }

  events(conversationId: string, afterSequence: number) {
    return this.rpc(conversationId, "events", { after: afterSequence });
  }

  history(
    conversationId: string,
    cursor: number,
    limit: number,
    supervisionEvents = false,
  ) {
    return this.rpc(conversationId, "history_page", {
      cursor,
      limit: Math.min(limit, 64),
      ...(supervisionEvents ? { supervisionEvents: true } : {}),
    });
  }

  result(conversationId: string, turnId: string) {
    return this.rpc(conversationId, "turn_result", { turnId });
  }

  async capabilities(conversationId: string) {
    const raw = await this.rpc(conversationId, "capabilities", {});
    const { operations, ...other } = z
      .object({ operations: z.record(z.string(), z.json()) })
      .passthrough()
      .parse(raw);
    const unavailable = {
      supported: false,
      reason: "The paired Connect route does not expose this action.",
    };
    return z.json().parse({
      ...other,
      operations: {
        ...operations,
        restore_session: unavailable,
        steer: unavailable,
        close_session: unavailable,
        fork: unavailable,
        queue_update: unavailable,
      },
    });
  }

  async delivery() {
    return this.unsupported();
  }

  async control(
    conversationId: string,
    operationId: string,
    command: ConversationControl,
  ) {
    if (command.action === "interrupt") {
      return this.change(
        conversationId,
        "cancel",
        command.action,
        operationId,
        { turnId: command.turnId },
      );
    }
    if (command.action === "answer") {
      return this.change(
        conversationId,
        "respond",
        command.action,
        operationId,
        {
          requestId: command.requestId,
          response: command.response,
        },
      );
    }
    return this.unsupported();
  }

  async startNative() {
    return this.unsupported();
  }
  async inspectNative() {
    return this.unsupported();
  }
  async nativeOutput() {
    return this.unsupported();
  }
  async stopNative() {
    return this.unsupported();
  }

  private unsupported(): never {
    throw new ManagerHostError(
      "unsupported",
      "The paired Connect route does not expose this action.",
    );
  }

  private readStart(operationId: string, raw: JsonValue): OwnerReceipt {
    const state = stateSchema.safeParse(raw);
    if (
      !state.success ||
      state.data.id !== operationId ||
      state.data.environmentId !== this.route.environmentId
    ) {
      throw new ManagerHostError(
        "receipt_mismatch",
        "The companion returned a different launch identity.",
        true,
      );
    }
    const ready = state.data.status === "ready" && !!state.data.sessionRef;
    return {
      operation_id: operationId,
      child_operation_id: `connect-create:${operationId}`,
      status: ready ? "completed" : "uncertain",
      result: ready ? { conversation_id: state.data.id } : null,
    };
  }

  private async change(
    conversationId: string,
    method: string,
    kind: keyof typeof remotePrefixes,
    operationId: string,
    args: Record<string, unknown>,
  ) {
    const child = `${remotePrefixes[kind]}:${operationId}`;
    return this.readMutation(
      operationId,
      child,
      await this.rpc(
        conversationId,
        method,
        { ...args, operationId: child },
        true,
      ),
    );
  }

  private readMutation(
    operationId: string,
    child: string,
    raw: JsonValue,
  ): OwnerReceipt {
    const receipt = sdkReceipt.safeParse(raw);
    if (!receipt.success || receipt.data.operation_id !== child) {
      throw new ManagerHostError(
        "receipt_mismatch",
        "The companion did not confirm the exact operation.",
        true,
      );
    }
    return {
      operation_id: operationId,
      child_operation_id: child,
      status:
        receipt.data.status === "accepted" ? "completed" : receipt.data.status,
      result: raw,
      error: receipt.data.error ?? undefined,
    };
  }
}
