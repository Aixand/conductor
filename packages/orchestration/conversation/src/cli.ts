import { ManagerHostError } from "@conductor/manager-suite";
import { z } from "zod";
import { commandInputs, commands, executeCommand } from "./commands.js";
import { ConversationError } from "./index.js";
import { openLocalConversationService } from "./local.js";
import { coordinateSuiteOperation } from "./suite-operation.js";

const usage = `Usage: pnpm conversation <${Object.keys(commandInputs).join("|")}>

Supply one JSON object on stdin. Configure CONDUCTOR_MANAGER_DESCRIPTOR,
CONDUCTOR_STATE_DIR, and CONDUCTOR_WORKSPACE in the environment.`;

async function readRequest() {
  const input: Buffer[] = [];
  let size = 0;
  for await (const bytes of process.stdin) {
    const chunk = Buffer.from(bytes);
    size += chunk.length;
    if (size > 1024 * 1024) {
      throw new ConversationError(
        "validation",
        "The input exceeds the request limit.",
      );
    }
    input.push(chunk);
  }
  try {
    const data = z
      .record(z.string(), z.unknown())
      .parse(JSON.parse(Buffer.concat(input).toString("utf8")));
    return data;
  } catch {
    throw new ConversationError(
      "validation",
      "Provide a JSON object matching the command input.",
    );
  }
}

const name = process.argv[2];
if (!name || name === "--help") {
  console.log(usage);
} else {
  try {
    const data = await readRequest();
    if (name === "suite-operation") {
      console.log(JSON.stringify(await coordinateSuiteOperation(data)));
    } else {
      const request = commands.parse({ ...data, name });
      const service = await openLocalConversationService();
      try {
        console.log(JSON.stringify(await executeCommand(service, request)));
      } finally {
        service.close();
      }
    }
  } catch (error) {
    const known =
      error instanceof ConversationError || error instanceof ManagerHostError;
    const invalid = error instanceof z.ZodError;
    console.error(
      JSON.stringify({
        code: known
          ? error.code
          : invalid
            ? "validation"
            : "conversation_error",
        message: known
          ? error.message
          : invalid
            ? "The request is invalid."
            : "The local request could not be completed.",
      }),
    );
    process.exitCode = 1;
  }
}
