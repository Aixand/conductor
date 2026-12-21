import { realpath } from "node:fs/promises";
import { isAbsolute } from "node:path";
import {
  type GovernedOperation,
  openSentinelPolicy,
  SentinelPolicyError,
} from "@conductor/operations/sentinel";
import { z } from "zod";
import { id } from "./contracts.js";
import { ConversationError, hash, resolveWorkspaceDirectory } from "./scope.js";

const digest = z.string().regex(/^[a-f0-9]{64}$/u);
export const capturedRead = z.strictObject({
  operationId: z.uuid(),
  owner: digest,
  scope: z.uuid(),
  parent: id,
  projectId: id.nullable(),
  provider: id,
  environmentId: id,
  cwd: z.string().min(1).max(4096),
  toolFingerprint: digest,
  executionId: z.uuid(),
  referenceDigest: z.string().regex(/^sha256:[a-f0-9]{64}$/u),
  review: z.strictObject({ id, intent: digest, authority: digest }).optional(),
});
export function isCompanionDirectory(directory: string) {
  return !(
    !/^(?:\/|[a-zA-Z]:[\\/]|\\\\)/u.test(directory) ||
    directory.split(/[\\/]/u).includes("..") ||
    directory.includes("\0")
  );
}

export async function resolveReadDirectory(directory: string) {
  const workspace = process.env.CONDUCTOR_WORKSPACE;
  if (!workspace || !isAbsolute(workspace) || !isAbsolute(directory))
    throw new ConversationError(
      "workspace_scope",
      "Configure the authorized workspace for this read.",
    );
  const cwd = await resolveWorkspaceDirectory(
    await realpath(workspace),
    directory,
  );
  return cwd;
}

type Read = z.infer<typeof capturedRead>;
export async function authorizeRead(
  input: Omit<Read, "review"> & { responseMac?: string; phase?: string },
  review: Read["review"],
  operation: GovernedOperation,
) {
  const policy = openSentinelPolicy({
    ...process.env,
    CONDUCTOR_SENTINEL_APPROVAL_ID: undefined,
    CONDUCTOR_SENTINEL_APPROVAL_OPERATION: undefined,
  });
  if (
    !policy?.enforcementIdentity ||
    (review && review.authority !== policy.enforcementIdentity)
  )
    throw new ConversationError(
      "policy_unavailable",
      "Restore the enforcing Sentinel actor and project for this read.",
    );
  const authority = policy.enforcementIdentity;
  const intent = hash([authority, operation]);
  try {
    const decisionId = await policy.authorize(
      operation,
      review?.intent === intent
        ? { recoverApproval: { approvalId: review.id, revalidate: true } }
        : undefined,
    );
    if (!decisionId)
      throw new ConversationError(
        "policy_unavailable",
        "Missing Sentinel read decision.",
      );
    return {
      decisionId,
      operationId: input.operationId,
      ...(input.responseMac && { responseMac: input.responseMac }),
      ...(input.phase && { phase: input.phase }),
      authority,
      referenceDigest: input.referenceDigest,
      toolFingerprint: input.toolFingerprint,
    };
  } catch (error) {
    if (!(error instanceof SentinelPolicyError)) throw error;
    return {
      error: { code: error.code, message: error.message },
      ...(error.code === "policy_approval_required" &&
      error.decision?.approval_id
        ? { review: { id: error.decision.approval_id, intent, authority } }
        : {}),
    };
  }
}
