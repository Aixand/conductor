import { setTimeout as delay } from "node:timers/promises";
import {
  createAutomationSchema,
  reviseAutomationSchema,
} from "@conductor/automation";
import { SentinelPolicyError } from "@conductor/operations/sentinel";
import { z } from "zod";
import { localAutomationScope, openLocalAutomation } from "./local.js";
import { openLocalWebhookInbox } from "./webhooks.js";

const id = z.strictObject({ id: z.uuid() });
const revision = id.extend({ expectedRevision: z.int().positive() });
const limit = z.int().min(1).max(100);

async function input() {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of process.stdin) {
    const data = Buffer.from(chunk);
    size += data.length;
    if (size > 1024 * 1024)
      throw new Error("The automation request exceeds 1 MiB.");
    chunks.push(data);
  }
  const source = Buffer.concat(chunks).toString("utf8").trim();
  return source ? JSON.parse(source) : {};
}

async function main(command?: string) {
  if (!command || command === "--help") {
    console.log(
      "Usage: pnpm automation <check|create|revise|inspect|list|enable|disable|cancel|tick|serve|serve-webhooks>",
    );
    return;
  }
  if (command === "serve-webhooks") {
    const port = z.coerce
      .number()
      .int()
      .min(1)
      .max(65_535)
      .parse(process.env.CONDUCTOR_WEBHOOK_PORT ?? 7317);
    const { directory, scope } = localAutomationScope();
    const inbox = await openLocalWebhookInbox(directory, scope);
    if (!inbox) throw new Error("Set CONDUCTOR_WEBHOOK_CHANNELS_FILE.");
    try {
      const { startWebhookServer } = await import("./webhook-server.js");
      const app = await startWebhookServer(inbox, port);
      try {
        console.log(JSON.stringify({ listening: await app.getUrl() }));
        await new Promise<void>((resolve) => {
          const stop = () => {
            process.off("SIGINT", stop);
            process.off("SIGTERM", stop);
            resolve();
          };
          process.once("SIGINT", stop);
          process.once("SIGTERM", stop);
        });
      } finally {
        await app.close();
      }
    } finally {
      inbox.close();
    }
    return;
  }
  const { service, close, tick } = await openLocalAutomation();
  try {
    if (command === "check") return { ready: true };
    if (command === "serve") {
      const lifetime = new AbortController();
      const stop = () => lifetime.abort();
      process.once("SIGINT", stop);
      process.once("SIGTERM", stop);
      try {
        while (!lifetime.signal.aborted) {
          await tick();
          await delay(500, undefined, { signal: lifetime.signal }).catch(
            (error: unknown) => {
              if (!lifetime.signal.aborted) throw error;
            },
          );
        }
      } finally {
        process.off("SIGINT", stop);
        process.off("SIGTERM", stop);
      }
      return;
    }
    const request = await input();
    switch (command) {
      case "create":
        return await service.createAuthorized(
          createAutomationSchema.parse(request),
        );
      case "revise":
        return await service.reviseAuthorized(
          reviseAutomationSchema.parse(request),
        );
      case "inspect": {
        const args = id
          .extend({
            after: z.int().nonnegative().optional(),
            limit: limit.optional(),
          })
          .parse(request);
        return await service.inspectAuthorized(args.id, args.after, args.limit);
      }
      case "list": {
        const args = z
          .strictObject({ after: z.uuid().optional(), limit: limit.optional() })
          .parse(request);
        return await service.listAuthorized(args.after, args.limit);
      }
      case "enable":
      case "disable": {
        const args = revision.parse(request);
        return await service.setEnabledAuthorized(
          args.id,
          args.expectedRevision,
          command === "enable",
        );
      }
      case "cancel": {
        const args = revision.parse(request);
        return await service.cancelAuthorized(args.id, args.expectedRevision);
      }
      case "tick": {
        const args = z
          .strictObject({ limit: z.int().min(1).max(32).optional() })
          .parse(request);
        return { processed: await tick(args.limit) };
      }
      default:
        throw new Error("Unknown automation command.");
    }
  } finally {
    close();
  }
}

try {
  const result = await main(process.argv[2]);
  if (result !== undefined) console.log(JSON.stringify(result));
} catch (error) {
  console.error(
    JSON.stringify({
      code:
        error instanceof Error && "code" in error
          ? error.code
          : "automation_error",
      message: error instanceof Error ? error.message : String(error),
      ...(error instanceof SentinelPolicyError
        ? {
            decisionId: error.decision?.decision_id,
            approvalId: error.decision?.approval_id,
          }
        : {}),
    }),
  );
  process.exitCode = 1;
}
