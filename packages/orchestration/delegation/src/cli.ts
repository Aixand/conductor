import { ConversationError } from "@conductor/conversation/scope";
import { ManagerHostError } from "@conductor/manager-suite";
import { z } from "zod";
import {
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
  try {
    await service.watchParentNotifications(
      lifetime.signal,
      (assignmentId, error) => {
        const code =
          error instanceof ConversationError ||
          error instanceof ManagerHostError
            ? error.code
            : "notification_error";
        console.error(JSON.stringify({ assignmentId, code }));
      },
    );
  } finally {
    process.off("SIGINT", stop);
    process.off("SIGTERM", stop);
    service.close();
  }
}

if (!name || name === "--help") {
  console.log(
    "Usage: pnpm delegation <assign|adopt|operation|inspect|result|cancel|cancellation|reassign|lineage|events|wait|assign-group|wait-group|collect-group|notify-parent|parent-notification|watch-parent-notifications|send-peer-message|peer-message>\nSupply the command arguments as JSON on stdin. The watcher runs until stopped.",
  );
} else {
  try {
    if (name === "watch-parent-notifications") {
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
      error instanceof ConversationError || error instanceof ManagerHostError;
    const invalid = error instanceof z.ZodError || error instanceof SyntaxError;
    console.error(
      JSON.stringify({
        code: known ? error.code : invalid ? "validation" : "delegation_error",
        message: known
          ? error.message
          : invalid
            ? "Provide JSON matching the command input."
            : "The delegation request could not be completed.",
      }),
    );
    process.exitCode = 1;
  }
}
