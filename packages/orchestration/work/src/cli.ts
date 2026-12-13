import { setTimeout as delay } from "node:timers/promises";
import { z } from "zod";
import { type WorkDispatcher, workDispatchSchema } from "./dispatch.js";
import {
  completeWorkSchema,
  escalateBlockerSchema,
  reviewWorkSchema,
  runWorkSchema,
  syncWorkProgressSchema,
  syncWorkSchema,
  workProgressKeySchema,
} from "./index.js";

import { openLocalWork, openLocalWorkManager } from "./local.js";

async function serveDispatch(dispatcher: WorkDispatcher, key: string) {
  const lifetime = new AbortController();
  const stop = () => lifetime.abort();
  process.once("SIGINT", stop);
  process.once("SIGTERM", stop);
  try {
    if (!dispatcher.inspect(key))
      throw new Error("No work dispatch policy has that key.");
    while (!lifetime.signal.aborted) {
      try {
        const view = await dispatcher.tick(key);
        if (view && !view.schedule?.enabled && view.active.length === 0)
          return view;
      } catch (error) {
        if (
          !(error instanceof Error) ||
          !("code" in error) ||
          ![
            "work_manager_unavailable",
            "PERSISTENCE_ERROR",
            "SERVICE_UNAVAILABLE",
          ].includes(String(error.code))
        )
          throw error;
        console.error(
          JSON.stringify({ code: error.code, message: error.message }),
        );
      }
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
}

async function main(command: string | undefined) {
  if (!command || command === "--help") {
    console.log(
      "Usage: pnpm work <inspect-item|inspect-assignment|inspect-blocker|run|inspect|sync|sync-progress|inspect-progress|sync-lifecycle|review|complete|escalate-blocker|tick-supervision|schedule-dispatch|inspect-dispatch|cancel-dispatch|tick-dispatch|serve-dispatch>\nSupply command arguments as JSON on stdin.",
    );
    return;
  }
  if (
    ![
      "inspect-item",
      "inspect-assignment",
      "inspect-blocker",
      "run",
      "inspect",
      "sync",
      "sync-progress",
      "inspect-progress",
      "sync-lifecycle",
      "review",
      "complete",
      "escalate-blocker",
      "tick-supervision",
      "schedule-dispatch",
      "inspect-dispatch",
      "cancel-dispatch",
      "tick-dispatch",
      "serve-dispatch",
    ].includes(command)
  )
    throw new Error("Unknown work command.");
  const chunks: Buffer[] = [];
  for await (const chunk of process.stdin) chunks.push(Buffer.from(chunk));
  const input: unknown = JSON.parse(Buffer.concat(chunks).toString("utf8"));
  const owner = openLocalWorkManager();
  if (command === "inspect-item") {
    return owner.capture(
      z.strictObject({ workItemId: z.uuid() }).parse(input).workItemId,
    );
  }
  if (command === "inspect-assignment")
    return owner.assignment(
      z.strictObject({ assignmentId: z.uuid() }).parse(input).assignmentId,
    );
  if (command === "inspect-blocker")
    return owner.blocker(
      z.strictObject({ blockerId: z.uuid() }).parse(input).blockerId,
    );
  const host = await openLocalWork(owner);
  try {
    if (command === "tick-supervision") {
      if (!host.monitor)
        throw new Error(
          "Configure the local manager descriptor and workspace for supervision.",
        );
      z.strictObject({}).parse(input);
      await host.monitor.tick();
      return { status: "completed" };
    }
    const work = host.openWork();
    if (command.endsWith("-dispatch")) {
      const dispatcher = host.openDispatcher(work);
      if (command === "schedule-dispatch")
        return dispatcher.create(workDispatchSchema.parse(input));
      if (command === "inspect-dispatch") {
        const { key, after } = z
          .strictObject({
            key: z.string(),
            after: z.int().nonnegative().optional(),
          })
          .parse(input);
        return dispatcher.inspect(key, after);
      }
      const { key } = z.strictObject({ key: z.string() }).parse(input);
      if (command === "cancel-dispatch") return dispatcher.cancel(key);
      if (command === "serve-dispatch")
        return await serveDispatch(dispatcher, key);
      return await dispatcher.tick(key);
    }
    if (command === "run") return await work.run(runWorkSchema.parse(input));
    if (command === "sync") return await work.sync(syncWorkSchema.parse(input));
    if (command === "sync-progress")
      return await work.syncProgress(syncWorkProgressSchema.parse(input));
    if (command === "inspect-progress")
      return work.inspectProgress(workProgressKeySchema.parse(input));
    if (command === "sync-lifecycle")
      return await work.syncLifecycle(
        z.strictObject({ key: z.string() }).parse(input).key,
      );
    if (command === "review")
      return await work.review(reviewWorkSchema.parse(input));
    if (command === "complete")
      return await work.complete(completeWorkSchema.parse(input));
    if (command === "escalate-blocker")
      return await work.escalateBlocker(escalateBlockerSchema.parse(input));
    return await work.inspect(
      z.strictObject({ key: z.string() }).parse(input).key,
    );
  } finally {
    host.close();
  }
}

try {
  const output = await main(process.argv[2]);
  if (output !== undefined) console.log(JSON.stringify(output));
} catch (error) {
  console.error(
    JSON.stringify({
      code:
        error instanceof Error && "code" in error ? error.code : "work_error",
      message:
        error instanceof Error ? error.message : "The work command failed.",
    }),
  );
  process.exitCode = 1;
}
