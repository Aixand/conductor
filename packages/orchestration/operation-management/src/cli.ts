import { suiteRelayDescriptor } from "@conductor/manager-suite";
import { OperationViewError } from "@conductor/operations";
import { z } from "zod";
import { OperationManagement } from "./index.js";
import {
  executeLocalOperationRequest,
  executeOperationRequest,
} from "./local.js";
import { openSuiteChatSource } from "./suite-chat-source.js";

const suiteChat = z.strictObject({
  chat: z.string().min(1).max(256),
  owner: z.string().regex(/^[a-f0-9]{64}$/u),
  ownerHome: z.string().min(1),
  startup: z.string().min(1).max(256),
  conversation: z.string().min(1).max(256).optional(),
  journal: z
    .strictObject({ scope: z.uuid(), directory: z.string().min(1) })
    .optional(),
  projectionHome: z.string().min(1),
  controls: z.boolean(),
});

async function executeSuiteChat(input: unknown) {
  const config = suiteChat.parse(
    JSON.parse(process.env.CONDUCTOR_SUITE_ACTIVITY ?? "null"),
  );
  const { action, query } = z
    .strictObject({
      action: z.enum([
        "list",
        "inspect",
        "result",
        "events",
        "follow",
        "owner-events",
        "wait",
        "controls",
        "cancel",
      ]),
      query: z.unknown(),
    })
    .parse(input);
  if (action === "cancel" && !config.controls)
    throw new OperationViewError(
      "unsupported",
      "Cancellation is disabled for Suite Chat activity.",
    );
  const descriptor = suiteRelayDescriptor.parse(
    process.env.CONDUCTOR_SUITE_ACTIVITY_FD,
  );
  const host = openSuiteChatSource({ ...config, descriptor });
  try {
    const service = new OperationManagement({
      directory: config.projectionHome,
      scope: host.source.binding,
      sources: [host.source],
    });
    try {
      return await executeOperationRequest(service, action, query);
    } finally {
      service.close();
    }
  } finally {
    host.close();
  }
}

const command = process.argv[2];
if (!command || command === "--help") {
  console.log(
    "Usage: pnpm operations <list|inspect|result|events|follow|owner-events|wait|controls|cancel>",
  );
} else {
  try {
    const chunks: Buffer[] = [];
    let size = 0;
    for await (const value of process.stdin) {
      const chunk = Buffer.from(value);
      size += chunk.length;
      if (size > 128 * 1024)
        throw new OperationViewError(
          "validation",
          "The operation request exceeds 128 KiB.",
        );
      chunks.push(chunk);
    }
    const body = Buffer.concat(chunks).toString("utf8").trim();
    const input: unknown = body ? JSON.parse(body) : {};
    const response =
      command === "suite-chat"
        ? await executeSuiteChat(input)
        : await executeLocalOperationRequest(command, input);
    console.log(JSON.stringify(response));
  } catch (error) {
    const known = error instanceof OperationViewError;
    console.error(
      JSON.stringify({
        code: known
          ? error.code
          : error instanceof z.ZodError || error instanceof SyntaxError
            ? "validation"
            : "operation_error",
        message: known
          ? error.message
          : "The operation request could not be completed.",
      }),
    );
    process.exitCode = 1;
  }
}
