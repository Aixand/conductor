import { realpath } from "node:fs/promises";
import { isAbsolute } from "node:path";
import {
  type GovernedOperation,
  openSentinelPolicy,
  SentinelPolicyError,
} from "@conductor/operations/sentinel";
import { z } from "zod";
import { bindConversationData } from "./data-route.js";
import { historyClassification } from "./history-classification.js";
import { ConversationError } from "./index.js";
import { configuredQuotaMaxAge } from "./local.js";
import { nativeQuotaContext, terminalPayerVerified } from "./quota.js";
import { hash, resolveWorkspaceDirectory } from "./scope.js";

const identity = z.string().min(1).max(256);
const digest = z.string().regex(/^[0-9a-f]{64}$/u);
const receipt = z.strictObject({ id: identity, intent: digest });
const codexRoute = z.string().regex(/^native-codex:[0-9a-f]{64}$/u);
const openRouterRoute = z.string().regex(/^native-openrouter:[0-9a-f]{64}$/u);

export async function admitManagerNativeDispatch(raw: unknown) {
  const input = z
    .strictObject({
      decisionId: identity,
      execution: z.string().regex(/^[0-9a-f]{32}$/u),
      launchDigest: digest,
      routeKey: z.union([codexRoute, openRouterRoute]),
      proofDigest: digest,
    })
    .parse(raw);
  const policy = openSentinelPolicy();
  const workspace = process.env.CONDUCTOR_WORKSPACE;
  if (!policy?.enforcementIdentity || !workspace || !isAbsolute(workspace))
    throw new ConversationError(
      "policy_unavailable",
      "Restore the enforcing native launch workspace.",
    );
  const result = await policy.admitNativeCliStart({
    scope: hash(await realpath(workspace)),
    execution: input.execution,
    decision_id: input.decisionId,
    launch_digest: input.launchDigest,
    provider_start: {
      route_key: input.routeKey,
      proof_digest: input.proofDigest,
    },
  });
  if (!result)
    throw new ConversationError(
      "provider_start_unavailable",
      "The native dispatch has no confirmed admission.",
    );
  return { status: result.state, execution: input.execution };
}

const targetFields = {
  provider: identity,
  profile: identity,
  environmentId: identity,
  processCwd: z.string().min(1).max(4096),
  cwd: z.string().min(1).max(4096),
  runtime: z.enum(["direct", "undercurrent", "codex-live"]),
  intent: digest,
  approval: receipt.optional(),
};
const launch = z.strictObject({
  ...targetFields,
  model: identity.nullable(),
  launchType: z.enum(["new", "continuation"]),
  argumentCount: z.int().nonnegative(),
  launchProof: z.strictObject({
    arguments: digest,
    environment: digest,
    launch: digest,
  }),
  quota: z.unknown().optional(),
});
const control = z
  .strictObject({
    ...targetFields,
    action: z.enum(["attach", "stop"]),
    sessionId: identity.nullable(),
    runId: identity.nullable(),
  })
  .refine(({ sessionId, runId }) => sessionId !== null || runId !== null);
const historyTransfer = z.strictObject({
  ...targetFields,
  action: z.literal("history_transfer"),
  runId: z.null(),
  sessionId: identity,
  sourceEnvironmentId: identity,
  historyRevision: z.string().regex(/^sha256:[0-9a-f]{64}$/u),
  transferId: digest,
});
const historyAccess = z.strictObject({
  ...targetFields,
  action: z.literal("history_access"),
  runId: z.null(),
  sessionId: identity,
  sourceEnvironmentId: identity,
  historyRevision: z.string().regex(/^sha256:[0-9a-f]{64}$/u),
  historyMode: z.enum([
    "codex-linux-history",
    "claude-transcript-path",
    "copilot-session-link",
  ]),
});
const controlOperations = {
  attach: "conversation.resume",
  stop: "conversation.native_stop",
  history_transfer: "conversation.history_transfer",
  history_access: "conversation.history_access",
} as const;

/** Manager resolves the owner intent and performs the effect in its own CLI. */
export async function authorizeManagerNativeCommand(raw: unknown) {
  const input = z
    .union([launch, control, historyTransfer, historyAccess])
    .parse(raw);
  if ("launchProof" in input && input.launchProof.launch !== input.intent)
    throw new ConversationError(
      "authority_changed",
      "The Manager launch fingerprint does not match the native command.",
    );
  const policy = openSentinelPolicy({
    ...process.env,
    CONDUCTOR_SENTINEL_APPROVAL_OPERATION: undefined,
    CONDUCTOR_SENTINEL_APPROVAL_ID: undefined,
  });
  if (!policy?.enforcementIdentity)
    throw new ConversationError(
      "policy_unavailable",
      "Configure Sentinel enforcement for Manager native commands.",
    );
  const configuredWorkspace = process.env.CONDUCTOR_WORKSPACE;
  if (
    !configuredWorkspace ||
    !isAbsolute(configuredWorkspace) ||
    !isAbsolute(input.processCwd) ||
    !isAbsolute(input.cwd)
  )
    throw new ConversationError(
      "workspace_scope",
      "Configure an absolute Conductor workspace for the native command.",
    );
  const workspace = await realpath(configuredWorkspace);
  const processCwd = await resolveWorkspaceDirectory(
    workspace,
    input.processCwd,
  );
  const cwd = await resolveWorkspaceDirectory(workspace, input.cwd);
  const controlling = "action" in input;
  const transferring = controlling && input.action === "history_transfer";
  const accessing = controlling && input.action === "history_access";
  const classificationFile =
    process.env.CONDUCTOR_SENTINEL_NATIVE_HISTORY_CLASSIFICATION_FILE;
  const classification =
    (transferring || accessing) && classificationFile !== undefined
      ? await historyClassification(classificationFile, workspace, input)
      : undefined;
  const maxAge = controlling ? undefined : configuredQuotaMaxAge(policy);
  const target = {
    provider: input.provider,
    profile: input.profile,
    environmentId: input.environmentId,
    cwd,
    model: controlling ? undefined : (input.model ?? undefined),
  };
  const context = controlling
    ? {
        native_action: input.action,
        native_session_id: input.sessionId,
        native_run_id: input.runId,
        quota_state: "not_required",
        ...(input.action === "attach" ? { resume_mode: "attach" } : {}),
        ...(transferring
          ? {
              source_environment_id: input.sourceEnvironmentId,
              history_revision: input.historyRevision,
              transfer_id: input.transferId,
            }
          : {}),
        ...(accessing
          ? {
              source_environment_id: input.sourceEnvironmentId,
              history_revision: input.historyRevision,
              history_mode: input.historyMode,
            }
          : {}),
      }
    : {
        ...(maxAge === undefined
          ? { quota_state: "unconfigured" }
          : (
              await nativeQuotaContext(
                {
                  inspectNativeLaunchQuota: async () =>
                    z.json().parse(input.quota),
                },
                target,
                maxAge,
              )
            ).context),
        model: input.model,
        launch_type: input.launchType,
        argument_count: input.argumentCount,
        native_arguments_digest: input.launchProof.arguments,
        native_environment_digest: input.launchProof.environment,
        native_launch_digest: input.launchProof.launch,
      };
  const terminal =
    !controlling &&
    (input.provider === "codex" || input.provider === "opencode");
  const payer =
    terminal &&
    input.launchType === "new" &&
    terminalPayerVerified(input.provider, context) &&
    "quota_evidence_fingerprint" in context &&
    digest.safeParse(context.quota_evidence_fingerprint).success
      ? z
          .object({
            provider_route:
              input.provider === "codex" ? codexRoute : openRouterRoute,
          })
          .safeParse(input.quota).data?.provider_route
      : undefined;
  const operation: GovernedOperation = {
    operation: controlling
      ? controlOperations[input.action]
      : "conversation.native_start",
    operationKey: input.intent,
    scope: hash(workspace),
    route: "manager-native-cli",
    target: transferring
      ? input.transferId
      : controlling
        ? (input.runId ?? input.sessionId ?? input.environmentId)
        : input.environmentId,
    intentDigest: hash([
      input.intent,
      target,
      processCwd,
      input.runtime,
      transferring
        ? [
            input.action,
            input.transferId,
            input.sourceEnvironmentId,
            input.historyRevision,
          ]
        : accessing
          ? [
              input.action,
              input.sessionId,
              input.sourceEnvironmentId,
              input.historyRevision,
              input.historyMode,
            ]
          : controlling
            ? [input.action, input.runId, input.sessionId]
            : input.launchType,
      ...(classification
        ? [classification.context.data_classification_digest]
        : []),
    ]),
    context: {
      ...context,
      ...classification?.context,
      source: "manager_cli",
      ...(payer && { native_provider_route: payer }),
      provider: input.provider,
      profile: input.profile,
      environment_id: input.environmentId,
      working_directory: hash(cwd),
      ...("quota_model" in context && typeof context.quota_model === "string"
        ? { model: context.quota_model }
        : {}),
      permission_mode: "full-access",
      execution_mode: transferring
        ? "history_transfer"
        : accessing
          ? "history_access"
          : "terminal",
      runtime: input.runtime,
    },
  };
  const dataRoute = await bindConversationData(operation, policy);
  const intent = hash([policy.enforcementIdentity, operation]);
  try {
    const decisionId = await policy.authorize(
      operation,
      input.approval?.intent === intent
        ? {
            recoverApproval: {
              approvalId: input.approval.id,
              revalidate: true,
            },
          }
        : undefined,
    );
    if (!decisionId)
      throw new ConversationError(
        "policy_unavailable",
        "Sentinel returned no native command decision.",
      );
    if (
      classification &&
      (transferring || accessing) &&
      classificationFile !== undefined
    ) {
      const current = await historyClassification(
        classificationFile,
        workspace,
        input,
      );
      if (current.fileDigest !== classification.fileDigest)
        throw new ConversationError(
          "data_classification_changed",
          "The native history classification changed during admission. Obtain a fresh decision.",
        );
    }
    // Read the window atomically at dispatch for every verified payer. The
    // operator can introduce a limit while Manager is checking the live account.
    if (terminal && !payer) {
      const requirement = await policy.conversationProviderRequirement({
        scope: operation.scope,
        route: operation.route,
        key: decisionId,
      });
      if (requirement?.state !== "unconfigured")
        throw new ConversationError(
          "provider_start_unavailable",
          input.provider === "codex"
            ? "A provider start limit requires a verified finite Codex exec launch with fresh included usage."
            : "A provider start limit requires a finite OpenCode run with a verified OpenRouter key.",
        );
    }
    await dataRoute?.(decisionId);
    return {
      status: "allowed",
      decisionId,
      ...(payer && { providerStart: true }),
      ...(dataRoute && { dataRoutePolicyDigest: dataRoute.fileDigest }),
      ...(classification && { historyPolicyDigest: classification.fileDigest }),
    };
  } catch (error) {
    if (!(error instanceof SentinelPolicyError)) throw error;
    return {
      status: "blocked",
      code: error.code,
      message: error.message,
      ...(error.code === "policy_approval_required" &&
      error.decision?.approval_id
        ? { approval: { id: error.decision.approval_id, intent } }
        : {}),
    };
  }
}
