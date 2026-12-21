import { SentinelPolicyError } from "@conductor/operations/sentinel";
import {
  StdioServerTransport,
  serveStdio,
} from "@modelcontextprotocol/server/stdio";
import { z } from "zod";
import type { ToolServer } from "./tool-server.js";

export const emptyInput = z.strictObject({});

export type WithService<Service> = <Result>(
  use: (service: Service) => Result | Promise<Result>,
) => Promise<Result>;

export function withService<Service>(
  open: () =>
    | Promise<{ service: Service; close(): void }>
    | { service: Service; close(): void },
): WithService<Service> {
  return async (use) => {
    const { service, close } = await open();
    try {
      return await use(service);
    } finally {
      close();
    }
  };
}

function envelope(value: unknown, isError: boolean) {
  const data =
    value !== null && typeof value === "object" && !Array.isArray(value)
      ? (value as Record<string, unknown>)
      : { result: value ?? null };
  const text = JSON.stringify(data);
  return {
    content: [{ type: "text" as const, text }],
    structuredContent: JSON.parse(text) as Record<string, unknown>,
    isError,
  };
}

export function errorResult(error: unknown) {
  if (error instanceof z.ZodError)
    return envelope(
      {
        code: "validation",
        message: "The request did not match the tool contract.",
      },
      true,
    );
  if (
    error instanceof Error &&
    "code" in error &&
    typeof error.code === "string" &&
    !("syscall" in error) &&
    !("cmd" in error)
  ) {
    return envelope(
      {
        code: error.code,
        message: error.message,
        ...("details" in error && { details: error.details }),
        ...(error instanceof SentinelPolicyError
          ? {
              decisionId: error.decision?.decision_id,
              approvalId: error.decision?.approval_id,
            }
          : {}),
      },
      true,
    );
  }
  return envelope(
    {
      code: "service_unavailable",
      message: "The scoped service could not complete the request.",
    },
    true,
  );
}

export function tool<Args>(
  server: ToolServer,
  name: string,
  description: string,
  inputSchema: z.ZodType<Args>,
  invoke: (args: Args) => unknown,
) {
  server.registerTool(name, { description, inputSchema }, async (args) => {
    try {
      return envelope(await invoke(args), false);
    } catch (error) {
      return errorResult(error);
    }
  });
}

export function startStdio(
  factory: () => ToolServer,
  maxBufferSize = 2 * 1024 * 1024,
) {
  return serveStdio(() => factory().ready(), {
    transport: new StdioServerTransport(undefined, undefined, {
      maxBufferSize,
    }),
    onerror: () =>
      console.error("Conductor MCP transport could not read or write a frame."),
  });
}
