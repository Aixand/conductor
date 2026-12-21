import { setTimeout as delay } from "node:timers/promises";
import { SentinelPolicyError } from "@conductor/operations/sentinel";
import { z } from "zod";
import { type WorkDispatcher, workDispatchSchema } from "./dispatch.js";
import {
  acceptWithExceptionSchema,
  changeWorkAssignmentSchema,
  completeWorkSchema,
  escalateBlockerSchema,
  overrideWorkSchema,
  reopenWorkSchema,
  reviewAcceptanceExceptionSchema,
  reviewWorkSchema,
  runWorkSchema,
  syncWorkProgressSchema,
  syncWorkSchema,
  workProgressKeySchema,
} from "./index.js";
import { localWorkRead, openLocalWork, openLocalWorkManager } from "./local.js";
import { invokeWorkOperator, workOperatorCommands } from "./operator.js";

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
  const managed = Boolean(process.env.CONDUCTOR_WORK_BINDING_FILE);
  if (!command || command === "--help") {
    if (managed) {
      console.log(
        workOperatorCommands
          .map(({ command, description }) => `${command}  ${description}`)
          .join("\n"),
      );
      return;
    }
    console.log(
      "Usage: pnpm work <inspect-item|inspect-assignment|inspect-blocker|run|inspect|sync|sync-progress|inspect-progress|sync-lifecycle|review|complete|reopen|override-work|change-assignment|review-acceptance-exception|accept-with-exception|escalate-blocker|tick-supervision|schedule-dispatch|inspect-dispatch|cancel-dispatch|tick-dispatch|serve-dispatch>\nSupply command arguments as JSON on stdin.",
    );
    return;
  }
  const selected = managed
    ? workOperatorCommands.find((item) => item.command === command)
    : undefined;
  if (managed && !selected)
    throw new Error(
      "Select a managed Work command. Use --help to list the authorized entry points.",
    );
  if (
    !selected &&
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
      "reopen",
      "override-work",
      "change-assignment",
      "review-acceptance-exception",
      "accept-with-exception",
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
  let length = 0;
  for await (const chunk of process.stdin) {
    const bytes = Buffer.from(chunk);
    length += bytes.length;
    if (length > 8 * 1024 * 1024)
      throw new Error("The Work command exceeds 8 MiB.");
    chunks.push(bytes);
  }
  const input: unknown = JSON.parse(Buffer.concat(chunks).toString("utf8"));
  if (selected) return invokeWorkOperator(selected.action, input);
  const owner = openLocalWorkManager();
  if (command === "inspect-item") {
    const { workItemId } = z
      .strictObject({ workItemId: z.uuid() })
      .parse(input);
    return localWorkRead(owner)("item", workItemId, {}, () =>
      owner.capture(workItemId),
    );
  }
  if (command === "inspect-assignment") {
    const { assignmentId } = z
      .strictObject({ assignmentId: z.uuid() })
      .parse(input);
    return localWorkRead(owner)("assignment", assignmentId, {}, () =>
      owner.assignment(assignmentId),
    );
  }
  if (command === "inspect-blocker") {
    const { blockerId } = z.strictObject({ blockerId: z.uuid() }).parse(input);
    return localWorkRead(owner)("blocker", blockerId, {}, () =>
      owner.blocker(blockerId),
    );
  }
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
        return await dispatcher.createAuthorized(
          workDispatchSchema.parse(input),
        );
      if (command === "inspect-dispatch") {
        const { key, after } = z
          .strictObject({
            key: z.string(),
            after: z.int().nonnegative().optional(),
          })
          .parse(input);
        return await host.read("dispatch", key, { after: after ?? 0 }, () =>
          dispatcher.inspect(key, after),
        );
      }
      if (command === "cancel-dispatch") {
        const { key, operationKey } = z
          .strictObject({
            key: z.string(),
            operationKey: z.string().optional(),
          })
          .parse(input);
        return await dispatcher.cancelAuthorized(key, operationKey);
      }
      const { key } = z.strictObject({ key: z.string() }).parse(input);
      if (command === "serve-dispatch")
        return await serveDispatch(dispatcher, key);
      return await dispatcher.tick(key);
    }
    if (command === "run") return await work.run(runWorkSchema.parse(input));
    if (command === "sync") return await work.sync(syncWorkSchema.parse(input));
    if (command === "sync-progress")
      return await work.syncProgress(syncWorkProgressSchema.parse(input));
    if (command === "inspect-progress") {
      const request = workProgressKeySchema.parse(input);
      return await host.read(
        "progress",
        request.key,
        { report_key: request.reportKey },
        () => work.inspectProgress(request),
      );
    }
    if (command === "sync-lifecycle")
      return await work.syncLifecycle(
        z.strictObject({ key: z.string() }).parse(input).key,
      );
    if (command === "review")
      return await work.review(reviewWorkSchema.parse(input));
    if (command === "complete")
      return await work.complete(completeWorkSchema.parse(input));
    if (command === "reopen")
      return await work.reopen(reopenWorkSchema.parse(input));
    if (command === "override-work")
      return await work.overrideWork(overrideWorkSchema.parse(input));
    if (command === "change-assignment")
      return await work.changeAssignment(
        changeWorkAssignmentSchema.parse(input),
      );
    if (command === "review-acceptance-exception")
      return await work.reviewAcceptanceException(
        reviewAcceptanceExceptionSchema.parse(input),
      );
    if (command === "accept-with-exception")
      return await work.acceptWithException(
        acceptWithExceptionSchema.parse(input),
      );
    if (command === "escalate-blocker")
      return await work.escalateBlocker(escalateBlockerSchema.parse(input));
    const { key } = z.strictObject({ key: z.string() }).parse(input);
    return await host.read("attempt", key, {}, () => work.inspect(key));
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
