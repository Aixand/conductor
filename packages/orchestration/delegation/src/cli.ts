import { commandInputs } from "@conductor/conversation/commands";
import { openLocalConversationService } from "@conductor/conversation/local";
import {
  ConversationError,
  FundedProviderWait,
} from "@conductor/conversation/scope";
import { SuiteOperationStdio } from "@conductor/conversation/suite-stdio";
import { ManagerHostError } from "@conductor/manager-suite";
import { SentinelPolicyError } from "@conductor/operations/sentinel";
import { z } from "zod";
import {
  authorizeLocalFollowup,
  commands,
  executeCommand,
  executeSuiteChatCommand,
  openLocalDelegationService,
} from "./commands.js";

const name = process.argv[2];

async function watchParentNotifications() {
  const service = await openLocalDelegationService();
  const lifetime = new AbortController();
  const stop = () => lifetime.abort();
  process.once("SIGINT", stop);
  process.once("SIGTERM", stop);
  // A Node host can close its IPC channel gracefully on Windows, where
  // child.kill("SIGTERM") terminates the watcher without running cleanup.
  process.once("disconnect", stop);
  if (process.connected === false) stop();
  try {
    await service.watchParentNotifications(
      lifetime.signal,
      (assignmentId, error) => {
        const code =
          error instanceof ConversationError ||
          error instanceof ManagerHostError ||
          error instanceof SentinelPolicyError
            ? error.code
            : "notification_error";
        console.error(JSON.stringify({ assignmentId, code }));
      },
    );
  } finally {
    process.off("SIGINT", stop);
    process.off("SIGTERM", stop);
    process.off("disconnect", stop);
    service.close();
  }
}

if (!name || name === "--help") {
  console.log(
    "Usage: pnpm delegation <assign|adopt|operation|inspect|result|cancel|cancellation|reassign|lineage|events|wait|assign-group|wait-group|collect-group|group-usage|notify-parent|parent-notification|watch-parent-notifications|send-peer-message|peer-message|queue-dispatch>\nSupply the command arguments as JSON on stdin. The watcher runs until stopped.",
  );
} else {
  try {
    if (name === "suite-chat" && process.argv[3] === "--stdio-relay-v1") {
      const relay = new SuiteOperationStdio(process.stdin, process.stdout);
      try {
        await relay.writeResult(
          await executeSuiteChatCommand(await relay.readInput(), relay),
        );
      } finally {
        relay.close();
      }
    } else if (name === "watch-parent-notifications") {
      await watchParentNotifications();
    } else {
      const chunks: Buffer[] = [];
      let size = 0;
      for await (const bytes of process.stdin) {
        const chunk = Buffer.from(bytes);
        size += chunk.length;
        if (size > 1024 * 1024)
          throw new ConversationError(
            "validation",
            "The input exceeds the request limit.",
          );
        chunks.push(chunk);
      }
      const object = z
        .record(z.string(), z.json())
        .parse(JSON.parse(Buffer.concat(chunks).toString("utf8")));
      if (name === "suite-chat") {
        console.log(JSON.stringify(await executeSuiteChatCommand(object)));
      } else if (name === "queue-dispatch") {
        if (process.env.CONDUCTOR_CONNECT_FD !== undefined)
          throw new ConversationError(
            "unsupported",
            "Delegated queue dispatch requires the standalone Manager route.",
          );
        const request = commandInputs["queue-dispatch"].parse(object);
        const service = await openLocalConversationService({
          followupAuthority: authorizeLocalFollowup,
        });
        try {
          console.log(
            JSON.stringify(await service.dispatchDelegationQueue(request)),
          );
        } finally {
          service.close();
        }
      } else {
        const request = commands.parse({ ...object, name });
        const service = await openLocalDelegationService();
        try {
          console.log(JSON.stringify(await executeCommand(service, request)));
        } finally {
          service.close();
        }
      }
    }
  } catch (error) {
    const known =
      error instanceof ConversationError ||
      error instanceof ManagerHostError ||
      error instanceof SentinelPolicyError;
    const invalid = error instanceof z.ZodError || error instanceof SyntaxError;
    console.error(
      JSON.stringify({
        code: known ? error.code : invalid ? "validation" : "delegation_error",
        message: known
          ? error.message
          : invalid
            ? "Provide JSON matching the command input."
            : "The delegation request could not be completed.",
        ...(error instanceof FundedProviderWait && {
          retryAfterSeconds: error.retryAfterSeconds,
        }),
        ...(error instanceof SentinelPolicyError
          ? {
              decisionId: error.decision?.decision_id,
              approvalId: error.decision?.approval_id,
              estimateSubject: error.decision?.estimate_subject,
            }
          : {}),
      }),
    );
    process.exitCode = 1;
  }
}
