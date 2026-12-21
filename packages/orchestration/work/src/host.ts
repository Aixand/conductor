import { SentinelPolicyError } from "@conductor/operations/sentinel";
import { z } from "zod";
import { WorkError } from "./contracts.js";
import {
  bindingSchema,
  HostError,
  maxFrame,
  OwnerChannel,
  profileSchema,
  protocol,
  unavailable,
} from "./host-owner.js";
import { handle } from "./host-routes.js";
import { Runtime } from "./host-runtime.js";

const envelope = { protocol: z.literal(protocol), id: z.uuid() };
const cancel = z.strictObject({ ...envelope, operation: z.literal("cancel") });
const command = z.strictObject({
  ...envelope,
  operation: z.string().regex(/^[a-z][a-z.-]{1,89}$/u),
  binding: bindingSchema.nullable(),
  input: z.record(z.string(), z.unknown()),
});
const tasks = new Map<string, AbortController>();
const queues = new Map<string, Promise<void>>();
let runtime: Runtime | undefined;
let closed = false;
function stop() {
  if (closed) return;
  closed = true;
  for (const controller of tasks.values()) controller.abort();
  tasks.clear();
  runtime?.close();
  process.stdin.destroy();
}
function errorView(error: unknown) {
  if (error instanceof HostError)
    return { code: error.code, message: error.message, status: error.status };
  if (error instanceof z.ZodError)
    return {
      code: "invalid_request",
      status: 422,
      message: "Check the Work command and required fields.",
    };
  if (error instanceof SentinelPolicyError) {
    return {
      code: error.code,
      status: error.code === "policy_unavailable" ? 503 : 403,
      message:
        error.code === "policy_approval_required"
          ? "An independent review is required."
          : "Sentinel could not authorize this operation.",
      reviewId: error.decision?.approval_id,
    };
  }
  if (error instanceof WorkError) {
    const code = error.code;
    const status =
      code === "not_found"
        ? 404
        : code === "invalid"
          ? 422
          : ["denied", "revoked", "access_denied"].includes(code)
            ? 403
            : ["conflict", "stale", "version_conflict"].includes(code)
              ? 409
              : 503;
    return {
      status,
      code: /^[a-z][a-z0-9_]{0,100}$/u.test(code) ? code : "work_error",
      message:
        status === 409
          ? "Refresh the current plan or resource before retrying."
          : "The Work operation could not proceed. Review the current run and its prerequisites.",
    };
  }
  return {
    code: "unavailable",
    status: 503,
    message:
      "Work is unavailable. Recover the original operation before retrying.",
  };
}
function write(id: string, reply: object) {
  if (closed) return;
  const line = `${JSON.stringify({ protocol, id, ...reply })}\n`;
  const data =
    Buffer.byteLength(line) <= maxFrame
      ? line
      : `${JSON.stringify({ protocol, id, error: { status: 422, code: "payload_limit", message: "Reduce the page size or select fewer records." } })}\n`;
  if (process.stdout.writableLength > maxFrame * 2) return stop();
  process.stdout.write(data);
}
async function run(frame: z.output<typeof command>, signal: AbortSignal) {
  const { id, operation, binding, input } = frame;
  try {
    signal.throwIfAborted();
    if (operation === "hello") {
      if (runtime || binding) unavailable();
      const owner = new OwnerChannel(profileSchema.parse(input));
      runtime = new Runtime(owner);
      delete process.env.CONDUCTOR_WORK_REVIEW_TOKEN;
      await owner.connect();
      write(id, {
        result: {
          protocol,
          workspaceId: owner.workspaceId,
          mode: owner.profile.mode,
        },
      });
      return;
    }
    if (!runtime) unavailable();
    const result = await handle(runtime, binding, operation, input, signal);
    if (!signal.aborted) write(id, { result });
  } catch (error) {
    if (!signal.aborted) write(id, { error: errorView(error) });
    if (operation === "hello") stop();
  } finally {
    tasks.delete(id);
  }
}
function accept(line: Buffer) {
  const value = JSON.parse(line.toString("utf8"));
  const cancellation = cancel.safeParse(value);
  if (cancellation.success) {
    tasks.get(cancellation.data.id)?.abort();
    return;
  }
  const frame = command.parse(value);
  if (tasks.size >= 32 || tasks.has(frame.id)) return stop();
  const controller = new AbortController();
  tasks.set(frame.id, controller);
  // Serialize link replacement, event acknowledgement and user commands per binding.
  const scope =
    frame.binding?.bindingId ??
    (frame.operation === "bindings.detach"
      ? z.uuid().parse(frame.input.bindingId)
      : "setup");
  const task = (queues.get(scope) ?? Promise.resolve()).then(() =>
    run(frame, controller.signal),
  );
  queues.set(scope, task);
  void task.then(() => {
    if (queues.get(scope) === task) queues.delete(scope);
  }, stop);
}
let chunks: Buffer[] = [];
let size = 0;
process.stdin.on("data", (buffer: Buffer) => {
  try {
    let start = 0;
    while (start < buffer.length && !closed) {
      const end = buffer.indexOf(10, start);
      const part = buffer.subarray(start, end === -1 ? undefined : end);
      size += part.length;
      if (size >= maxFrame) return stop();
      chunks.push(part);
      if (end === -1) return;
      accept(Buffer.concat(chunks, size));
      size = 0;
      chunks = [];
      start = end + 1;
    }
  } catch {
    stop();
  }
});
process.stdin.once("end", stop);
process.stdin.once("error", stop);
process.stdout.once("error", stop);
process.once("SIGTERM", stop);
process.once("SIGINT", stop);
