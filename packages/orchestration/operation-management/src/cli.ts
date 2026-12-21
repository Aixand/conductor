import { OperationViewError } from "@conductor/operations";
import {
  budgetChangeCurrentInput,
  budgetChangeProposal,
  budgetChangeScheduleInput,
  budgetChangeSelection,
  openSentinelPolicy,
  SentinelPolicyError,
} from "@conductor/operations/sentinel";
import { z } from "zod";
import { manageWorkflowArtifact } from "./artifact-publication.js";
import { OperationManagement } from "./index.js";
import {
  executeLocalOperationRequest,
  executeOperationRequest,
  operationAccessPolicy,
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
  const descriptor = z.coerce
    .number()
    .int()
    .min(3)
    .parse(process.env.CONDUCTOR_SUITE_ACTIVITY_FD);
  const host = openSuiteChatSource({ ...config, descriptor });
  try {
    const service = new OperationManagement({
      directory: config.projectionHome,
      scope: host.source.binding,
      sources: [host.source],
      accessPolicy: operationAccessPolicy(),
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

function executeBudgetCommand(command: string, input: unknown) {
  const policy = openSentinelPolicy();
  if (!policy?.enforcementIdentity)
    throw new OperationViewError(
      "configuration",
      "Configure Sentinel enforcement for budget changes.",
    );
  switch (command) {
    case "budget-current":
      return policy.currentBudgetChange(budgetChangeCurrentInput.parse(input));
    case "budget-propose":
      return policy.proposeBudgetChange(budgetChangeProposal.parse(input));
    case "budget-inspect":
      return policy.getBudgetChange(budgetChangeSelection.parse(input).id);
    case "budget-schedule": {
      const { id, approval_id } = budgetChangeScheduleInput.parse(input);
      return policy.scheduleBudgetChange(id, approval_id);
    }
    default:
      throw new OperationViewError(
        "validation",
        "Unknown budget change command.",
      );
  }
}

const command = process.argv[2];
if (!command || command === "--help") {
  console.log(
    "Usage: pnpm operations <list|inspect|inspect-cross-scope|list-cross-scope|export-cross-scope|inputs-cross-scope|result-cross-scope|publish-result|delete-result|result|events|follow|owner-events|wait|controls|cancel|budget-current|budget-propose|budget-inspect|budget-schedule>",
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
        : command === "publish-result" || command === "delete-result"
          ? await manageWorkflowArtifact(command, input)
          : command.startsWith("budget-")
            ? await executeBudgetCommand(command, input)
            : await executeLocalOperationRequest(command, input);
    console.log(JSON.stringify(response));
  } catch (error) {
    const known =
      error instanceof OperationViewError ||
      error instanceof SentinelPolicyError;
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
        ...(error instanceof SentinelPolicyError && {
          decisionId: error.decision?.decision_id,
          approvalId: error.decision?.approval_id,
        }),
      }),
    );
    process.exitCode = 1;
  }
}
