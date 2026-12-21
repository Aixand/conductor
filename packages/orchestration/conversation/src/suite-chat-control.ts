import { ManagerHost } from "@conductor/manager-suite";
import {
  openSentinelPolicy,
  SentinelPolicyError,
} from "@conductor/operations/sentinel";
import { z } from "zod";
import { conversationControls, id } from "./contracts.js";
import { ConversationService } from "./index.js";
import { ConversationJournal } from "./journal.js";
import {
  configuredMcpToolInventory,
  configuredQuotaMaxAge,
  configuredTurnSpend,
} from "./local.js";
import { ConversationError, hash } from "./scope.js";
import type { SuiteOperationTransport } from "./suite-operation-stdio.js";

import { ConversationTurnSpend, suitePayerTransfers } from "./turn-spend.js";

const admission = {
  authority: z
    .string()
    .regex(/^[a-f0-9]{64}$/u)
    .optional(),
  approvalId: id.optional(),
};
const requestSchema = z.discriminatedUnion("action", [
  conversationControls.queue.extend({
    action: z.literal("queue"),
    ...admission,
  }),
  conversationControls.steer.extend({
    action: z.literal("steer"),
    supervised: z.literal(true).optional(),
    ...admission,
  }),
  z.strictObject({
    action: z.literal("supervised-dispatch"),
    conversationId: id,
    operationId: z.uuid(),
    queueId: id,
    expectedRevision: z.int().positive(),
    admissionScope: z.string().regex(/^sm1:[a-f0-9]{64}:[a-f0-9]{64}$/u),
    supervisionDecisionId: id,
    queuePolicyDecisionId: id.optional(),
  }),
  z.strictObject({ action: z.literal("reconcile") }),
  z.strictObject({
    action: z.literal("payer-estimates"),
    conversationId: id,
    after: id.optional(),
  }),
  z.strictObject({ action: z.literal("payer-enroll"), conversationId: id }),
  z.strictObject({ action: z.literal("payer-status"), conversationId: id }),
  ...suitePayerTransfers.options,
  z.strictObject({
    action: z.literal("settle-continuation"),
    conversationId: id,
    nativeThreadId: id,
    baseline: id,
    nativeTurnId: id,
  }),
  z.strictObject({
    action: z.literal("settle"),
    after: z
      .string()
      .regex(/^[a-zA-Z0-9][a-zA-Z0-9_.:-]{0,127}$/u)
      .optional(),
  }),
  z.strictObject({ action: z.literal("inspect"), operationId: id }),
]);
const settingsSchema = z.strictObject({
  provider: id,
  environmentId: id,
  cwd: z.string().min(1),
  permissionMode: id.optional(),
  projectId: id.optional(),
  capture: z
    .strictObject({
      digest: z.string().regex(/^sha256:[0-9a-f]{64}$/u),
      parentConversationId: id,
      launchScope: z.uuid().optional(),
      sourceProjectId: id.optional(),
    })
    .optional(),
  device: z.strictObject({ id: z.uuid(), instance: z.uuid() }).optional(),
});
const environment = z.strictObject({
  scope: z.uuid(),
  route: z.string().regex(/^[a-f0-9]{64}$/u),
  stateDirectory: z.string().min(1),
});

export async function suiteChatControl(
  input: unknown,
  transport?: SuiteOperationTransport,
) {
  const request = requestSchema.parse(input);
  const config = environment.parse({
    scope: process.env.CONDUCTOR_SUITE_CHAT,
    route: process.env.CONDUCTOR_SUITE_OWNER,
    stateDirectory: process.env.CONDUCTOR_STATE_DIR,
  });
  const settings = settingsSchema.parse(
    JSON.parse(process.env.CONDUCTOR_SUITE_CHAT_TARGET ?? "null"),
  );
  const capture = settings.capture;
  const metered = process.env.CONDUCTOR_SUITE_METERED_CHAT === "1";
  const supervisedChatOperation =
    request.action === "supervised-dispatch" ||
    (request.action === "steer" && request.supervised)
      ? request.operationId
      : undefined;
  if (
    supervisedChatOperation &&
    (!metered ||
      capture ||
      settings.device ||
      !z.uuid().safeParse(supervisedChatOperation).success)
  )
    throw new ConversationError(
      "configuration",
      "Use the original metered local supervisor operation.",
    );
  if (
    capture &&
    (settings.provider !== "codex" ||
      settings.device ||
      (["queue", "steer", "reconcile", "payer-enroll"].includes(
        request.action,
      ) &&
        !capture.launchScope) ||
      ("operationId" in request &&
        (!request.operationId.startsWith("suite-tool:") ||
          !z.uuid().safeParse(request.operationId.slice("suite-tool:".length))
            .success)))
  )
    throw new ConversationError(
      "validation",
      "Use the original captured Codex queue route.",
    );
  if (request.action === "inspect" && !capture)
    throw new ConversationError(
      "unsupported",
      "This receipt belongs to a captured queue route.",
    );
  const policy = openSentinelPolicy();
  const quotaMaxAge = configuredQuotaMaxAge(policy);
  const identity = policy?.enforcementIdentity;
  if (settings.device && settings.provider === "opencode") {
    if (!identity || quotaMaxAge === undefined)
      throw new ConversationError(
        "policy_unavailable",
        "Paired OpenCode delivery requires Sentinel enforcement and a configured quota age.",
      );
    if (
      request.action === "steer" ||
      (request.action === "queue" && request.mode !== "after_turn")
    )
      throw new ConversationError(
        "unsupported",
        "Use an after-turn message for a paired OpenCode Chat.",
      );
  }
  if (capture && request.action !== "inspect" && !identity)
    throw new ConversationError(
      "policy_unavailable",
      "Captured MCP queue delivery requires Sentinel enforcement.",
    );
  const mcpToolInventory =
    Boolean(capture) ||
    ((settings.provider === "codex" || settings.provider === "opencode") &&
      configuredMcpToolInventory(policy));
  const relay = transport
    ? {
        owner: ManagerHost.embeddedOwner(
          config.route,
          transport.request.bind(transport),
        ),
        close: () => undefined,
      }
    : ManagerHost.embedded(
        config.route,
        z.coerce.number().int().min(3).parse(process.env.CONDUCTOR_SUITE_FD),
      );
  let service: ConversationService | undefined;
  try {
    if (
      metered &&
      settings.provider !== "codex" &&
      !(
        (settings.provider === "claude" || settings.provider === "copilot") &&
        !settings.device &&
        !capture &&
        (!supervisedChatOperation ||
          (request.action === "supervised-dispatch" &&
            request.queuePolicyDecisionId))
      )
    )
      throw new ConversationError(
        "configuration",
        "Use a metered Codex or local Claude or Copilot Chat.",
      );
    const turnSpend = metered
      ? configuredTurnSpend(
          policy,
          settings.device ? "chat" : "local-chat",
          settings.provider,
        )
      : undefined;
    if (
      request.action === "payer-transfer-propose" ||
      request.action === "payer-transfer-accept" ||
      request.action === "payer-transfer-apply" ||
      request.action === "payer-estimates" ||
      request.action === "payer-enroll" ||
      request.action === "payer-status"
    ) {
      if (!turnSpend?.requirePayer)
        throw new ConversationError(
          "configuration",
          "Configure a Chat with an enforced payer.",
        );
      const meter = new ConversationTurnSpend(
        turnSpend,
        relay.owner,
        hash(`suite-chat:${config.scope}`),
      );
      const readPolicy =
        process.env.CONDUCTOR_SENTINEL_CONVERSATION_ACCESS === "1"
          ? policy
          : undefined;
      if (request.action === "payer-estimates") {
        if (!identity || !turnSpend.estimateSource)
          throw new ConversationError(
            "configuration",
            "Configure the original Chat estimate source.",
          );
        const source = identity;
        const journal = new ConversationJournal(config.stateDirectory);
        try {
          return await meter.readPayerEstimates(
            request.conversationId,
            readPolicy,
            request.after,
            (revision) =>
              journal.suiteEstimates(
                `suite-chat:${config.scope}`,
                relay.owner.routeId,
                source,
                request.conversationId,
                request.after,
                revision,
              ),
          );
        } finally {
          journal.close();
        }
      }
      if (request.action === "payer-status")
        return await meter.readPayerStatus(request.conversationId, readPolicy);
      const operator = process.env.CONDUCTOR_SENTINEL_TURN_PAYER_OPERATOR_TOKEN;
      if (request.action !== "payer-enroll")
        return await meter.transferSuitePayer(request, operator);
      if (!operator)
        throw new ConversationError(
          "configuration",
          "Supply the operator credential for this payer action.",
        );
      const journal = new ConversationJournal(config.stateDirectory);
      try {
        const launch = journal.turnLaunch(
          `suite-chat:${config.scope}`,
          relay.owner.routeId,
          request.conversationId,
          identity,
          true,
          capture?.launchScope,
        );
        return await meter.enroll(
          request.conversationId,
          operator,
          launch?.turn_launch_decision_id,
        );
      } finally {
        journal.close();
      }
    }
    if (
      request.action === "settle" ||
      request.action === "settle-continuation"
    ) {
      if (!turnSpend)
        throw new ConversationError(
          "configuration",
          "A chat meter is required for settlement.",
        );
      const meter = new ConversationTurnSpend(
        turnSpend,
        relay.owner,
        hash(`suite-chat:${config.scope}`),
      );
      if (request.action === "settle-continuation") {
        return await meter.settleChatContinuation(request);
      }
      return (
        (await meter.reconcile({ after: request.after ?? "", limit: 8 })) ?? {
          pending: true,
        }
      );
    }
    service = await ConversationService.openSuiteChatControl({
      turnSpend,
      stateDirectory: config.stateDirectory,
      workspace: settings.cwd,
      paired: Boolean(settings.device),
      mcpToolInventory,
      chatScope: config.scope,
      supervisedChatOperation,
      captureLaunchScope: capture?.launchScope,
      owner: relay.owner,
      policy,
      quotaMaxAge,
      context: {
        source: capture
          ? "suite_chat_tool"
          : settings.device
            ? "suite_chat_paired"
            : "suite_chat",
        ...(capture && {
          suite_tool_capture_digest: capture.digest,
          parent_conversation_id: capture.parentConversationId,
          ...(capture.sourceProjectId && {
            source_project_id: capture.sourceProjectId,
          }),
        }),
        provider: settings.provider,
        environment_id: settings.environmentId,
        working_directory: hash(settings.cwd),
        permission_mode: settings.permissionMode ?? null,
        project_id: settings.projectId ?? null,
        ...(settings.device
          ? {
              device_id: settings.device.id,
              device_instance_id: settings.device.instance,
            }
          : {}),
      },
    });
    if (request.action === "reconcile") {
      await service.reconcileQueue();
      return {
        nextCheckAt: service.nextQueueCheck(),
        reviews: service.queueReviews(),
      };
    }
    if (request.action === "inspect")
      return await service.inspectOperation(request.operationId);
    if (request.action === "supervised-dispatch") {
      const { action: _action, ...dispatch } = request;
      return await service.dispatchSupervisedChatQueue(dispatch);
    }
    const { authority, approvalId, ...control } = request;
    if ("supervised" in control) delete control.supervised;
    if (service.isLegacySuiteOperation(control.operationId))
      return { legacy: true };
    if (authority && authority !== identity)
      return {
        status: "policy_blocked",
        error: {
          code: "policy_unavailable",
          message:
            "Retry this operation with its original Sentinel project and actor.",
        },
        authority,
        approvalId,
      };
    try {
      return await service.control(
        control,
        approvalId
          ? { recoverApproval: { approvalId, revalidate: true } }
          : undefined,
      );
    } catch (error) {
      if (!(error instanceof SentinelPolicyError)) throw error;
      return {
        status: "policy_blocked",
        error: { code: error.code, message: error.message },
        authority: identity,
        approvalId:
          error.code === "policy_unavailable"
            ? approvalId
            : error.code === "policy_approval_required"
              ? error.decision?.approval_id
              : undefined,
      };
    }
  } finally {
    service?.close();
    relay.close();
  }
}
