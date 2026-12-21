import { openSentinelPolicy } from "@conductor/operations/sentinel";
import { z } from "zod";
import { id } from "./contracts.js";
import { ConversationError } from "./index.js";
import { openLocalConversationService } from "./local.js";

const conversation = z.strictObject({ conversationId: id });
const proposal = z.strictObject({ transferId: id, proposalDigest: id });
const revision = z.int().positive();

export const turnPayerCommands = z.discriminatedUnion("name", [
  conversation.extend({ name: z.literal("turn-payer-enroll") }),
  conversation.extend({ name: z.literal("turn-payer-status") }),
  conversation.extend({
    name: z.literal("turn-payer-transfer-propose"),
    payerRevision: revision,
    destinationProjectId: id,
    requestKey: id,
    reason: z.string().trim().min(1).max(1000),
  }),
  proposal.extend({ name: z.literal("turn-payer-transfer-accept") }),
  proposal.extend({
    name: z.literal("turn-payer-transfer-apply"),
    conversationId: id,
    payerRevision: revision,
  }),
]);

function operatorToken() {
  const token = process.env.CONDUCTOR_SENTINEL_TURN_PAYER_OPERATOR_TOKEN;
  if (!token)
    throw new ConversationError(
      "configuration",
      "Set CONDUCTOR_SENTINEL_TURN_PAYER_OPERATOR_TOKEN for this operation.",
    );
  return token;
}

export async function executeTurnPayerCommand(
  request: z.infer<typeof turnPayerCommands>,
) {
  if (request.name === "turn-payer-transfer-accept") {
    const policy = openSentinelPolicy();
    if (!policy)
      throw new ConversationError(
        "configuration",
        "Configure Sentinel for the destination project.",
      );
    return policy.acceptManagedTurnPayerTransfer(
      {
        transfer_id: request.transferId,
        proposal_digest: request.proposalDigest,
      },
      operatorToken(),
    );
  }

  const service = await openLocalConversationService();
  try {
    switch (request.name) {
      case "turn-payer-enroll":
        return await service.enrollTurnPayer(
          request.conversationId,
          operatorToken(),
        );
      case "turn-payer-status":
        return await service.inspectTurnPayer(request.conversationId);
      case "turn-payer-transfer-propose":
        return await service.proposeTurnPayerTransfer(request.conversationId, {
          payer_revision: request.payerRevision,
          destination_project_id: request.destinationProjectId,
          request_key: request.requestKey,
          reason: request.reason,
        });
      case "turn-payer-transfer-apply":
        return await service.applyTurnPayerTransfer(
          request.conversationId,
          {
            transfer_id: request.transferId,
            proposal_digest: request.proposalDigest,
            payer_revision: request.payerRevision,
          },
          operatorToken(),
        );
    }
  } finally {
    service.close();
  }
}
