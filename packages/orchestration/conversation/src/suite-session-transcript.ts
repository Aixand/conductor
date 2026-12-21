import { realpath } from "node:fs/promises";
import { isAbsolute } from "node:path";
import {
  type GovernedOperation,
  openSentinelPolicy,
  SentinelPolicyError,
} from "@conductor/operations/sentinel";
import { z } from "zod";
import { ConversationError } from "./index.js";
import { hash, resolveWorkspaceDirectory } from "./scope.js";

const identity = z.string().min(1).max(256);
const digest = z.string().regex(/^[0-9a-f]{64}$/u);
const target = {
  profile: identity,
  environmentId: identity,
  sessionId: identity,
  projectId: identity.nullable(),
  cwd: z.string().min(1).max(4096),
  review: z.strictObject({ id: identity, intent: digest }).optional(),
};
const savedPage = z.strictObject({
  ...target,
  provider: z.enum(["codex", "opencode"]),
  historyRevision: digest,
  view: z.enum(["display", "raw"]),
  before: z.int().min(0).max(1_000_000_000).nullable(),
  limit: z.int().min(1).max(40),
});
const managedBaseline = z.strictObject({
  ...target,
  provider: z.literal("codex"),
  view: z.literal("provider"),
  chatId: identity,
  ownerRevision: digest,
});

/** Authorize a Suite transcript view. The requesting owner retains the content. */
export async function authorizeSuiteSessionTranscript(raw: unknown) {
  const { review, ...input } = z.union([savedPage, managedBaseline]).parse(raw);
  const managed = input.view === "provider";
  const policy = openSentinelPolicy({
    ...process.env,
    CONDUCTOR_SENTINEL_APPROVAL_ID: undefined,
    CONDUCTOR_SENTINEL_APPROVAL_OPERATION: undefined,
  });
  const workspace = process.env.CONDUCTOR_WORKSPACE;
  if (!policy?.enforcementIdentity)
    throw new ConversationError(
      "policy_unavailable",
      "Configure Sentinel enforcement for Suite session transcripts.",
    );
  if (!workspace || !isAbsolute(workspace) || !isAbsolute(input.cwd))
    throw new ConversationError(
      "workspace_scope",
      "Configure a workspace for this saved session.",
    );
  const root = await realpath(workspace);
  const cwd = await resolveWorkspaceDirectory(root, input.cwd);
  const scope = hash([root, input.projectId]);
  const query = {
    source: managed ? "suite_chat" : "suite_session_library",
    provider: input.provider,
    profile: input.profile,
    environment_id: input.environmentId,
    project_id: input.projectId,
    working_directory: hash(cwd),
    view: input.view,
    ...(managed
      ? { chat_id: input.chatId, owner_revision: input.ownerRevision }
      : {
          history_revision: input.historyRevision,
          before: input.before,
          limit: input.limit,
        }),
  };
  const operation: GovernedOperation = {
    operation: "conversation.read_native_transcript",
    operationKey: `read_native_transcript:${input.sessionId}`,
    scope,
    route: managed ? "suite-managed-chat" : "suite-session-library",
    target: input.sessionId,
    context: query,
    parameters: { query },
    intentDigest: hash([scope, input.sessionId, query]),
  };
  const intent = hash([policy.enforcementIdentity, operation]);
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
        "Sentinel returned no transcript decision.",
      );
    return { decisionId };
  } catch (error) {
    if (!(error instanceof SentinelPolicyError)) throw error;
    return {
      error: { code: error.code, message: error.message },
      ...(error.code === "policy_approval_required" &&
      error.decision?.approval_id
        ? { review: { id: error.decision.approval_id, intent } }
        : {}),
    };
  }
}
