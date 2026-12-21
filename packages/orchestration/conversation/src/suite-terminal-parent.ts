import { z } from "zod";
import type { ConversationJournal } from "./journal.js";
import { ConversationError } from "./scope.js";

export const terminalParentGrant = z.strictObject({
  chatScope: z.uuid(),
  decisionId: z.uuid(),
});

/** Check the original owner receipt before using a Chat grant in its captured tool scope. */
export function verifyTerminalParent(
  journal: ConversationJournal,
  grant: z.infer<typeof terminalParentGrant>,
  target: {
    operationId: string;
    parent: string;
    routeId: string;
    scope: string;
    provider: string;
    environmentId: string;
    cwd: string;
  },
) {
  const parent = journal.get(
    `suite-chat:${grant.chatScope}`,
    target.operationId,
  );
  if (
    target.provider !== "codex" ||
    !target.operationId.startsWith("suite-create:") ||
    parent?.kind !== "suite-chat" ||
    parent.status !== "completed" ||
    parent.policyDecisionId !== grant.decisionId ||
    parent.ownerAttemptId !== target.parent ||
    parent.routeId !== target.routeId ||
    parent.launch?.capturedScope !== target.scope ||
    parent.launch.permissionMode !== "full-access" ||
    parent.launch.provider !== target.provider ||
    parent.launch.environmentId !== target.environmentId ||
    parent.launch.cwd !== target.cwd
  )
    throw new ConversationError(
      "authority_changed",
      "The terminal does not match its pinned Chat launch and captured scope.",
    );
  return {
    codex_access: {
      parent_decision_id: grant.decisionId,
      predecessor_decision_id: null,
    },
    parent_target: {
      verified: true,
      same_provider: true,
      same_environment: true,
      within_directory: true,
    },
  };
}
