import type { Readable, Writable } from "node:stream";
import { type JsonValue, ManagerHostError } from "@conductor/manager-suite";
import { z } from "zod";
import { ConversationError } from "./scope.js";

const maxFrame = 1024 * 1024;
const inputFrame = z.strictObject({
  type: z.literal("input"),
  value: z.record(z.string(), z.json()),
});
const replyFrame = z.strictObject({
  type: z.literal("reply"),
  value: z.union([
    z.strictObject({ result: z.json() }),
    z.strictObject({
      error: z.strictObject({
        code: z.string(),
        message: z.string(),
        uncertain: z.boolean(),
      }),
    }),
  ]),
});

export interface SuiteOperationTransport {
  request(
    name: string,
    args: Record<string, unknown>,
    mutation?: boolean,
  ): Promise<JsonValue>;
  receive(
    method: "lookup" | "dispatch",
    operationId: string,
  ): Promise<JsonValue>;
}

async function* readFrames(input: Readable) {
  const decoder = new TextDecoder("utf-8", { fatal: true });
  let segments: Buffer[] = [];
  let size = 0;
  for await (const chunk of input as AsyncIterable<Buffer>) {
    let offset = 0;
    while (offset < chunk.length) {
      const newline = chunk.indexOf(10, offset);
      const end = newline === -1 ? chunk.length : newline;
      const segment = chunk.subarray(offset, end);
      size += segment.length;
      if (size >= maxFrame)
        throw new Error("Suite relay frame exceeds its limit.");
      if (segment.length) segments.push(segment);
      if (newline === -1) break;
      const frame: unknown = JSON.parse(
        decoder.decode(Buffer.concat(segments, size)),
      );
      segments = [];
      size = 0;
      offset = newline + 1;
      yield frame;
    }
  }
  if (size !== 0) throw new Error("Suite relay frame was truncated.");
}

export class SuiteOperationStdio implements SuiteOperationTransport {
  private readonly frames;
  private prior: Promise<unknown> = Promise.resolve();
  private failed = false;

  constructor(
    private readonly input: Readable,
    private readonly output: Writable,
  ) {
    this.frames = readFrames(input);
  }

  async readInput() {
    try {
      return inputFrame.parse(await this.read()).value;
    } catch {
      throw new ConversationError(
        "validation",
        "Provide a valid Suite operation frame.",
      );
    }
  }

  writeResult(value: unknown) {
    return this.write({ type: "result", value });
  }

  request(name: string, args: Record<string, unknown>, mutation = false) {
    return this.exchange({ name, args }, mutation);
  }

  receive(method: "lookup" | "dispatch", operationId: string) {
    return this.exchange({ method, operationId }, method === "dispatch");
  }

  async connect(
    session: string,
    method: string,
    args: Record<string, unknown>,
    mutation = false,
  ) {
    try {
      return await this.exchange({ session, method, args }, mutation);
    } catch (error) {
      if (error instanceof ManagerHostError && error.code === "connection_lost")
        throw new ManagerHostError(
          "host_unavailable",
          error.message,
          error.uncertain,
        );
      throw error;
    }
  }

  close() {
    this.input.destroy();
  }

  private exchange(value: Record<string, unknown>, mutation: boolean) {
    const result = this.prior.then(async () => {
      let reply: z.infer<typeof replyFrame>["value"];
      try {
        if (this.failed) throw new Error("Suite relay is closed.");
        await this.write({ type: "request", value });
        reply = replyFrame.parse(await this.read()).value;
      } catch {
        this.failed = true;
        throw new ManagerHostError(
          "host_unavailable",
          "The embedded Suite execution owner could not confirm the operation.",
          mutation,
        );
      }
      if ("result" in reply) return reply.result;
      const { code, message, uncertain } = reply.error;
      throw new ManagerHostError(code, message, uncertain);
    });
    this.prior = result.catch(() => undefined);
    return result;
  }

  private async read() {
    const frame = await this.frames.next();
    if (frame.done) throw new Error("Suite relay is closed.");
    return frame.value;
  }

  private write(value: Record<string, unknown>) {
    const frame = Buffer.from(`${JSON.stringify(value)}\n`);
    if (frame.length > maxFrame)
      throw new Error("Suite relay frame exceeds its limit.");
    return new Promise<void>((resolve, reject) => {
      this.output.write(frame, (error) => (error ? reject(error) : resolve()));
    });
  }
}
