import { open } from "node:fs/promises";
import { createConnection } from "node:net";
import { isAbsolute } from "node:path";
import { z } from "zod";
import { runnerJson } from "./json.js";

export {
  type JobControlAction,
  type JobControlReceipt,
  type JobControlTarget,
  jobControl,
  jobControlAction,
  jobControlReceipt,
  jobControlTarget,
} from "./controls.js";
export {
  type Json,
  type JsonObject,
  runnerJson,
  runnerJsonObject,
} from "./json.js";

export class RunnerError extends Error {
  constructor(
    message: string,
    readonly code: string,
    readonly details?: unknown,
  ) {
    super(message);
    this.name = "RunnerError";
  }
}

/** No authoritative reply was received. The owner may have already applied the request. */
export class RunnerTransportError extends RunnerError {}

export type RunnerTransport = (
  request: { op: string } & Record<string, unknown>,
) => Promise<unknown>;

const replySchema = z.discriminatedUnion("ok", [
  z.object({ ok: z.literal(true), data: runnerJson }),
  z.object({
    ok: z.literal(false),
    error: z.object({
      code: z.string(),
      message: z.string(),
      details: runnerJson.optional(),
    }),
  }),
]);
const endpointSchema = z.object({
  schema: z.literal("aixand.local/1"),
  port: z.int().min(1024).max(65535),
  token: z.string().regex(/^[0-9a-f]{64}$/),
});
const maxRequest = 4 * 1024 * 1024;
const maxResponse = 16 * 1024 * 1024;
const connectionError = () =>
  new RunnerTransportError(
    "The local Runner connection ended without a response.",
    "runner_connection",
  );
const protocolError = () =>
  new RunnerTransportError(
    "The local Runner returned an invalid response.",
    "runner_protocol",
  );

async function readEndpoint(path: string) {
  const file = await open(path, "r");
  try {
    const stat = await file.stat();
    if (!stat.isFile() || stat.size > 4096) throw connectionError();
    const buffer = Buffer.alloc(4097);
    const { bytesRead } = await file.read(buffer, 0, buffer.length, 0);
    if (bytesRead > 4096) throw connectionError();
    return endpointSchema.parse(
      JSON.parse(buffer.toString("utf8", 0, bytesRead)),
    );
  } finally {
    await file.close();
  }
}

/** The host selects an absolute endpoint inside the Runner owner's state home. */
export function localRunnerTransport(
  path: string,
  timeoutMs = 20_000,
): RunnerTransport {
  if (!isAbsolute(path))
    throw new Error("Use an absolute Runner endpoint path.");
  if (
    !Number.isSafeInteger(timeoutMs) ||
    timeoutMs < 1 ||
    timeoutMs > 2_147_483_647
  ) {
    throw new Error("Use a positive Runner request timeout in milliseconds.");
  }
  return async (request) => {
    const frame = `${JSON.stringify(request)}\n`;
    if (Buffer.byteLength(frame) > maxRequest) {
      throw new RunnerError("Runner request exceeds 4 MiB.", "request_limit");
    }
    const endpoint =
      process.platform === "win32"
        ? await readEndpoint(path).catch(() => {
            throw connectionError();
          })
        : undefined;

    return new Promise((resolve, reject) => {
      const socket = endpoint
        ? createConnection({ host: "127.0.0.1", port: endpoint.port })
        : createConnection(path);
      const timeout = setTimeout(() => {
        reject(
          new RunnerTransportError(
            "Runner request timed out.",
            "runner_timeout",
          ),
        );
        socket.destroy();
      }, timeoutMs);
      timeout.unref();
      socket.once("connect", () => {
        if (endpoint)
          socket.write(`${JSON.stringify({ token: endpoint.token })}\n`);
        socket.end(frame);
      });
      socket.once("error", () => reject(connectionError()));
      socket.once("close", () => {
        clearTimeout(timeout);
        reject(connectionError());
      });

      const chunks: Buffer[] = [];
      let size = 0;
      socket.on("data", (chunk: Buffer) => {
        const newline = chunk.indexOf(10);
        const bytes = newline < 0 ? chunk : chunk.subarray(0, newline);
        size += bytes.length;
        if (size > maxResponse) {
          reject(
            new RunnerTransportError(
              "Runner response exceeds 16 MiB.",
              "response_limit",
            ),
          );
          socket.destroy();
          return;
        }
        chunks.push(bytes);
        if (newline < 0) return;
        try {
          const reply = replySchema.parse(
            JSON.parse(Buffer.concat(chunks, size).toString("utf8")),
          );
          if (reply.ok) resolve(reply.data);
          else
            reject(
              new RunnerError(
                reply.error.message,
                reply.error.code,
                reply.error.details,
              ),
            );
        } catch {
          reject(protocolError());
        } finally {
          socket.destroy();
        }
      });
    });
  };
}
