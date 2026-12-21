import { setTimeout as delay } from "node:timers/promises";
import { codexPermissionMode } from "@conductor/manager-suite";
import {
  openSentinelPolicy,
  SentinelPolicyError,
} from "@conductor/operations/sentinel";
import { z } from "zod";
import { id } from "./contracts.js";
import { mcpInventoryContext, mcpTurnInventory } from "./mcp-turn-inventory.js";
import { ConversationError, hash } from "./scope.js";

const fingerprint = z.string().regex(/^[0-9a-f]{64}$/u);
export const taskTools = z.strictObject({
  capture_digest: z.string().regex(/^sha256:[0-9a-f]{64}$/u),
  task_id: z.uuid(),
  worker_id: z.uuid(),
});

const input = z.strictObject({
  operationId: id,
  assignmentDecisionId: id,
  authority: fingerprint,
  taskTools,
  parentConversationId: id,
  environmentId: id,
  cwd: z.string().min(1).max(4096),
  permissionMode: codexPermissionMode,
  inventory: mcpTurnInventory,
});

// The session is already running. This decision can only release its first prompt.
export async function authorizeSuiteTaskTools(raw: unknown) {
  const request = input.parse(raw);
  const scope = z.uuid().parse(process.env.CONDUCTOR_SUITE_CHAT);
  const route = fingerprint.parse(process.env.CONDUCTOR_SUITE_OWNER);
  const policy = openSentinelPolicy({
    ...process.env,
    CONDUCTOR_SENTINEL_APPROVAL_ID: undefined,
    CONDUCTOR_SENTINEL_APPROVAL_OPERATION: undefined,
  });
  if (
    !policy ||
    policy.enforcementIdentity !== request.authority ||
    !request.operationId.startsWith("suite-tool:") ||
    !z.uuid().safeParse(request.operationId.slice("suite-tool:".length))
      .success ||
    !request.inventory.capabilities?.required ||
    request.inventory.capabilities.missing
  )
    throw new ConversationError(
      "policy_unavailable",
      "Restore the original task authority and required MCP servers.",
    );
  const operation = {
    operation: "delegation.worker_tools",
    operationKey: request.operationId,
    intentDigest: hash(request),
    scope: hash(`suite-chat:${scope}`),
    route: `suite-embedded:${route}`,
    target: request.taskTools.worker_id,
    context: {
      source: "suite_chat_tool",
      provider: "codex",
      environment_id: request.environmentId,
      parent_conversation_id: request.parentConversationId,
      working_directory: hash(request.cwd),
      permission_mode: request.permissionMode,
      suite_task_tools: request.taskTools,
      assignment_decision_id: request.assignmentDecisionId,
      ...mcpInventoryContext(request.inventory),
    },
  };
  let decisionId: string | undefined;
  try {
    decisionId = await policy.authorize(operation);
  } catch (error) {
    if (
      !(error instanceof SentinelPolicyError) ||
      error.code !== "policy_approval_required" ||
      !error.decision?.approval_id
    )
      throw error;
    const approvalId = error.decision.approval_id;
    // Stay inside the original owner handoff. A late review must never replay a prompt.
    const deadline = performance.now() + 35_000;
    for (;;) {
      const status = await policy.inspectApprovalStatus(approvalId);
      if (performance.now() >= deadline)
        throw new ConversationError(
          "policy_denied",
          "The live task tool review window closed before dispatch.",
        );
      if (status !== "pending") break;
      await delay(500);
    }
    decisionId = await policy.authorize(operation, {
      recoverApproval: { approvalId, revalidate: true },
    });
  }
  if (!decisionId)
    throw new ConversationError(
      "policy_unavailable",
      "Sentinel did not confirm the live task catalog.",
    );
  return {
    decisionId,
    assignmentDecisionId: request.assignmentDecisionId,
    workerId: request.taskTools.worker_id,
    inventoryDigest: request.inventory.digest,
  };
}
