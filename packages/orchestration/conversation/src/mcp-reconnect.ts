import {
  type ConversationOwner,
  ManagerHostError,
  type OwnerReceipt,
} from "@conductor/manager-suite";
import {
  type OperationPolicy,
  SentinelPolicyError,
} from "@conductor/operations/sentinel";
import { z } from "zod";
import { id } from "./contracts.js";
import { ConversationError, hash } from "./scope.js";

const serverName = z.string().regex(/^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$/u);
const digest = z.string().regex(/^[a-f0-9]{64}$/u);
const ownerBasis = z.object({
  server_name: serverName,
  impact_digest: digest,
  affected_conversation_ids: z.array(id).min(2).max(1024).optional(),
  affected_conversation_scopes: z
    .array(
      z.strictObject({
        conversation_id: id,
        scope: digest,
        project_id: id,
      }),
    )
    .min(2)
    .max(1024)
    .optional(),
});
const completedBasis = ownerBasis.extend({
  scope: z.literal("server"),
  selection_preserved: z.literal(true),
});

export const mcpReconnectImpactInput = z.strictObject({
  conversationId: id,
  serverName,
});
export const mcpReconnectInput = mcpReconnectImpactInput.extend({
  operationId: id,
  expectedImpactDigest: digest,
  approvalId: id.optional(),
  approvals: z
    .array(z.strictObject({ conversationId: id, approvalId: id }))
    .max(1024)
    .optional(),
  decisions: z
    .array(z.strictObject({ conversationId: id, decisionId: id }))
    .max(1024)
    .optional(),
});
export const authorizeMcpReconnectInput = mcpReconnectImpactInput.extend({
  initiatorConversationId: id,
  operationId: id,
  expectedImpactDigest: digest,
  approvalId: id.optional(),
});

type Authority = {
  scope: string;
  policy?: OperationPolicy;
  requireConversation: (conversationId: string) => void;
};

export async function inspectNamedMcpReconnect(
  owner: ConversationOwner,
  input: z.infer<typeof mcpReconnectImpactInput>,
  authority: Authority,
) {
  if (!owner.inspectNamedMcpReconnect)
    throw new ConversationError(
      "unsupported",
      "The private owner cannot inspect a named MCP reconnect.",
    );
  const result = ownerBasis.safeParse(
    await owner.inspectNamedMcpReconnect(
      input.conversationId,
      input.serverName,
    ),
  );
  if (!result.success || result.data.server_name !== input.serverName)
    throw new ConversationError(
      "mcp_impact_unknown",
      "The owner could not confirm the named MCP server.",
    );
  verifyRoster(result.data, input.conversationId, authority);
  return result.data;
}

function verifyRoster(
  basis: z.infer<typeof ownerBasis>,
  anchor: string,
  authority: Authority,
) {
  const roster = basis.affected_conversation_ids ?? [anchor];
  if (!roster.includes(anchor) || new Set(roster).size !== roster.length)
    throw new ConversationError(
      "mcp_impact_unknown",
      "The owner could not confirm the affected conversations.",
    );
  const sorted = [...roster].sort();
  const scopes = basis.affected_conversation_scopes;
  if (!scopes) {
    for (const conversation of roster)
      authority.requireConversation(conversation);
    return { sorted, local: sorted, foreign: [] };
  }
  if (
    scopes.length !== sorted.length ||
    scopes.some((member, index) => member.conversation_id !== sorted[index])
  )
    throw new ConversationError(
      "mcp_impact_unknown",
      "The owner could not verify the enrolled scope for every affected conversation.",
    );
  const local = scopes.filter((member) => member.scope === authority.scope);
  if (
    !local.some((member) => member.conversation_id === anchor) ||
    local.some(
      (member) => member.project_id !== authority.policy?.enforcementProject,
    )
  )
    throw new ConversationError(
      "mcp_reconnect_scope",
      "This scope and Sentinel project do not own the requested conversation.",
    );
  for (const member of local)
    authority.requireConversation(member.conversation_id);
  return {
    sorted,
    local: local.map((member) => member.conversation_id),
    foreign: scopes
      .filter((member) => member.scope !== authority.scope)
      .map((member) => member.conversation_id),
  };
}

function ownerOperationId(
  owner: ConversationOwner,
  scope: string,
  key: string,
  initiator?: string,
) {
  return `mcp-reconnect-${hash(initiator === undefined ? [scope, owner.routeId, key] : [scope, owner.routeId, key, initiator])}`;
}

async function authorizeMember(
  owner: ConversationOwner,
  authority: Authority,
  impact: z.infer<typeof ownerBasis>,
  operationId: string,
  member: string,
  review?: string,
) {
  const { policy, scope } = authority;
  if (!policy?.enforcementIdentity)
    throw new ConversationError(
      "unsupported",
      "Named MCP reconnect requires Sentinel enforcement.",
    );
  const affected =
    impact.affected_conversation_ids &&
    [...impact.affected_conversation_ids].sort();
  try {
    const decision = await policy.authorize(
      {
        operation: "conversation.mcp_reconnect",
        scope,
        route: owner.routeId,
        target: member,
        operationKey: affected
          ? `mcp-member-${hash([operationId, member])}`
          : operationId,
        intentDigest: hash([
          operationId,
          impact.impact_digest,
          member,
          impact.server_name,
        ]),
        context: {
          shared_process_operation_id: operationId,
          shared_process_impact_digest: impact.impact_digest,
          mcp_server_name: impact.server_name,
          ...(affected && { mcp_affected_conversation_ids: affected }),
          ...(impact.affected_conversation_scopes && {
            mcp_affected_conversation_scopes:
              impact.affected_conversation_scopes,
          }),
        },
      },
      review
        ? { recoverApproval: { approvalId: review, revalidate: true } }
        : undefined,
    );
    if (!decision)
      throw new ConversationError(
        "policy_unavailable",
        "Sentinel did not return a named MCP reconnect decision.",
      );
    return decision;
  } catch (error) {
    if (error instanceof SentinelPolicyError && affected)
      throw new SentinelPolicyError(
        error.code,
        `${error.message} Affected conversation ${member}.`,
        error.decision,
      );
    throw error;
  }
}

export async function authorizeNamedMcpReconnect(
  owner: ConversationOwner,
  authority: Authority,
  input: z.infer<typeof authorizeMcpReconnectInput>,
) {
  const {
    conversationId,
    initiatorConversationId,
    operationId,
    approvalId,
    expectedImpactDigest,
  } = input;
  const impact = await inspectNamedMcpReconnect(owner, input, authority);
  if (impact.impact_digest !== expectedImpactDigest)
    throw new ConversationError(
      "mcp_impact_changed",
      "The retained MCP selection or owner changed.",
    );
  const initiator = impact.affected_conversation_scopes?.find(
    (member) => member.conversation_id === initiatorConversationId,
  );
  if (!initiator || initiator.scope === authority.scope)
    throw new ConversationError(
      "mcp_reconnect_scope",
      "Choose an initiating conversation from another enrolled scope.",
    );
  const decisionId = await authorizeMember(
    owner,
    authority,
    impact,
    ownerOperationId(
      owner,
      initiator.scope,
      operationId,
      initiatorConversationId,
    ),
    conversationId,
    approvalId,
  );
  return { conversationId, decisionId };
}

export async function reconnectNamedMcpServer(
  owner: ConversationOwner,
  authority: Authority,
  input: z.infer<typeof mcpReconnectInput>,
) {
  const { scope, policy } = authority;
  const { conversationId, serverName, expectedImpactDigest, approvalId } =
    input;
  const legacyId = ownerOperationId(owner, scope, input.operationId);
  const enrolledId = ownerOperationId(
    owner,
    scope,
    input.operationId,
    conversationId,
  );
  const exactReceipt = (receipt: OwnerReceipt, operationId: string) => {
    const basis = (
      receipt.status === "completed" ? completedBasis : ownerBasis
    ).safeParse(receipt.result);
    if (
      receipt.operation_id !== operationId ||
      receipt.tool !== "reconnect_named_mcp_server" ||
      receipt.target_id !== conversationId ||
      !basis.success ||
      basis.data.server_name !== serverName ||
      basis.data.impact_digest !== expectedImpactDigest
    )
      throw new ConversationError(
        "conflict",
        "The owner receipt belongs to a different MCP reconnect.",
      );
    verifyRoster(basis.data, conversationId, authority);
    return receipt;
  };
  for (const operationId of [enrolledId, legacyId]) {
    try {
      const previous = await owner.lookup(operationId, {
        kind: "mcp-reconnect",
        conversationId,
      });
      return exactReceipt(previous.operation, operationId);
    } catch (error) {
      if (!(error instanceof ManagerHostError) || error.code !== "not_found")
        throw error;
    }
  }
  if (!owner.reconnectNamedMcpServer || !policy?.enforcementIdentity)
    throw new ConversationError(
      "unsupported",
      "Named MCP reconnect requires a private owner and Sentinel enforcement.",
    );
  const impact = await inspectNamedMcpReconnect(owner, input, authority);
  if (impact.impact_digest !== expectedImpactDigest)
    throw new ConversationError(
      "mcp_impact_changed",
      "The retained MCP selection or owner changed.",
    );
  const operationId = impact.affected_conversation_scopes
    ? enrolledId
    : legacyId;
  const {
    sorted: affected,
    local,
    foreign,
  } = verifyRoster(impact, conversationId, authority);
  const provided = input.decisions ?? [];
  const foreignDecisions = new Map(
    provided.map(({ conversationId, decisionId }) => [
      conversationId,
      decisionId,
    ]),
  );
  if (
    provided.length !== foreignDecisions.size ||
    foreignDecisions.size !== foreign.length ||
    foreign.some((member) => !foreignDecisions.has(member))
  )
    throw new ConversationError(
      "mcp_reconnect_scope",
      "Provide one decision from each affected conversation's enrolled scope.",
    );
  const reviews = new Map<string, string>();
  if (approvalId) reviews.set(conversationId, approvalId);
  for (const review of input.approvals ?? []) {
    if (
      !local.includes(review.conversationId) ||
      reviews.has(review.conversationId)
    )
      throw new ConversationError(
        "validation",
        "Supply one approval per affected conversation.",
      );
    reviews.set(review.conversationId, review.approvalId);
  }
  const decisions = [];
  for (const member of [
    conversationId,
    ...affected.filter((id) => id !== conversationId),
  ]) {
    const decision =
      foreignDecisions.get(member) ??
      (await authorizeMember(
        owner,
        authority,
        impact,
        operationId,
        member,
        reviews.get(member),
      ));
    decisions.push({ conversation_id: member, decision_id: decision });
  }
  return exactReceipt(
    await owner.reconnectNamedMcpServer({
      conversation_id: conversationId,
      server_name: serverName,
      operation_id: operationId,
      policy_grant: {
        scope,
        route: owner.routeId,
        impact_digest: expectedImpactDigest,
        decisions,
      },
    }),
    operationId,
  );
}
