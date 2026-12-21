import { Socket } from "node:net";
import {
  backgroundAgentLimit,
  codexPermissionMode,
  ManagerHost,
  ManagerHostError,
  nativeLaunchSettingsSchema,
} from "@conductor/manager-suite";
import {
  type GovernedOperation,
  openSentinelPolicy,
  SentinelPolicyError,
} from "@conductor/operations/sentinel";
import { z } from "zod";
import { id } from "./contracts.js";
import { bindConversationData, requiresDataRoute } from "./data-route.js";
import { ConversationJournal, type JournalEntry } from "./journal.js";
import {
  launchResourceBinding,
  launchResources,
  verifiedLaunchSnapshot,
} from "./launch-resources.js";
import {
  configuredMcpToolInventory,
  configuredQuotaMaxAge,
  configuredTurnSpend,
} from "./local.js";
import {
  mcpInventoryContext,
  observeMcpToolInventory,
} from "./mcp-turn-inventory.js";
import {
  ConversationProviderStarts,
  prepareTerminalStart,
  providerStartWaitMessage,
} from "./provider-starts.js";
import {
  conversationLaunchQuotaContext,
  forkQuotaContext,
  nativeQuotaContext,
  observeTurnAdmission,
  resumeQuotaContext,
  terminalPayerVerified,
} from "./quota.js";
import {
  admittedRequestWait,
  configuredRequestWait,
  responseContext,
  verifiedResponse,
} from "./response-admission.js";
import {
  ConversationError,
  hash,
  isWithin,
  suiteDelegationScope,
} from "./scope.js";
import type { SuiteOperationTransport } from "./suite-operation-stdio.js";
import {
  isCompanionDirectory,
  resolveReadDirectory,
} from "./suite-read-policy.js";
import { taskTools } from "./suite-task-tools.js";
import {
  terminalParentGrant,
  verifyTerminalParent,
} from "./suite-terminal-parent.js";
import { ConversationTurnSpend } from "./turn-spend.js";

const digest = z.string().regex(/^[0-9a-f]{64}$/);
const settingValue = z.union([z.string().max(512), z.boolean()]);
const settingInput = z.strictObject({ name: id, value: settingValue });
const settingChange = settingInput.extend({
  previous: settingValue.nullable(),
});
const responseInput = z.strictObject({
  requestId: id,
  response: z.record(z.string(), z.json()),
});
const commandAdmission = z.discriminatedUnion("effect", [
  z.object({
    effect: z.enum(["turn", "continuation", "control"]),
    setting: z.null(),
    metered_prompt: z.literal(true).optional(),
  }),
  z.object({ effect: z.literal("setting"), setting: settingChange }),
]);
const resourceDigest = z.string().regex(/^sha256:[0-9a-f]{64}$/u);
const mcpStartupSelection = z
  .strictObject({
    selectionDigest: resourceDigest,
    resourceDigest,
    serverCount: z.number().int().positive(),
    requiredCount: z.number().int().nonnegative(),
    suiteToolCaptureDigest: resourceDigest.optional(),
  })
  .refine(({ serverCount, requiredCount }) => requiredCount <= serverCount);
const terminalTarget = z.strictObject({
  executionId: z.uuid(),
  referenceDigest: resourceDigest,
  revision: z.int().nonnegative().nullable(),
  lifecycleRevision: z.int().nonnegative(),
  stateDigest: resourceDigest,
});
const terminalControlSchema = z.discriminatedUnion("action", [
  terminalTarget.extend({
    action: z.literal("input"),
    submit: z.boolean(),
    inputBytes: z.int().min(1).max(128000),
  }),
  terminalTarget.extend({ action: z.literal("stop"), force: z.boolean() }),
]);

const startupSchema = z.strictObject({
  provider: id,
  environmentId: id,
  cwd: z.string().min(1).max(4096),
  model: id.optional(),
  kind: z
    .enum([
      "conversation",
      "delegation",
      "native",
      "terminal_delegation",
      "terminal_control",
      "background_stop",
      "resume",
      "fork",
      "send",
      "command",
      "setting",
      "queue_edit",
      "answer",
    ])
    .default("conversation"),
  profile: id.optional(),
  args: z.array(z.string()).max(128).optional(),
  concurrent: z.boolean().optional(),
  peerGroupId: z.uuid().optional(),
  conversationId: id.optional(),
  command: z
    .strictObject({
      name: z.string().min(1).max(256),
      arguments: z.string().max(24000),
    })
    .optional(),
  setting: settingInput.optional(),
  answer: responseInput.optional(),
  codexServerMode: z.enum(["separate", "shared"]).optional(),
  source: z
    .enum(["suite_chat", "suite_chat_tool", "suite_chat_paired"])
    .default("suite_chat"),
  parentConversationId: id.optional(),
  parentLaunchOperation: id.optional(),
  terminalParentGrant: terminalParentGrant.optional(),
  mcpStartup: mcpStartupSelection.optional(),
  workerMcp: mcpStartupSelection.optional(),
  taskTools: taskTools.optional(),
  managedResources: launchResources.optional(),
  delegableResources: launchResources.optional(),
  inheritedResources: z
    .strictObject({
      parent: launchResources,
      selected: launchResources,
    })
    .optional(),
  mcpTurnCapture: resourceDigest.optional(),
  captureLaunchScope: z.uuid().optional(),
  terminalControl: terminalControlSchema.optional(),
  backgroundStop: z
    .strictObject({
      processId: id.regex(/^[A-Za-z0-9][A-Za-z0-9_.:-]*$/u),
      revision: resourceDigest,
      referenceDigest: resourceDigest,
      toolFingerprint: z.string().regex(/^[0-9a-f]{64}$/u),
      readerCwd: z.string().min(1).max(4096),
      readerProjectId: id.nullable(),
    })
    .optional(),
  nativeToolFingerprint: z
    .string()
    .regex(/^[a-f0-9]{64}$/u)
    .optional(),
  device: z.strictObject({ id: z.uuid(), instance: z.uuid() }).optional(),
  permissionMode: id.optional(),
  maxBackgroundAgents: backgroundAgentLimit.optional(),
  agentCapture: z.uuid().optional(),
  agentParent: z
    .strictObject({ chatScope: z.uuid(), startupOperation: id })
    .optional(),
  codexAccess: z
    .discriminatedUnion("role", [
      z.strictObject({ role: z.literal("paired") }),
      z.strictObject({ role: z.literal("chat-resume"), startupOperation: id }),
      z.strictObject({
        role: z.literal("paired-resume"),
        startupOperation: id,
      }),
      z.strictObject({
        role: z.literal("chat"),
        capturedScope: z.uuid().optional(),
      }),
      z.strictObject({
        role: z.literal("captured"),
        chatScope: z.uuid(),
        startupOperation: id,
      }),
    ])
    .optional(),
  projectId: id.optional(),
  projectSelector: z.literal(true).optional(),
  sourceProjectId: id.optional(),
  authority: digest.optional(),
  approval: z.strictObject({ id, intent: digest }).optional(),
});
const requestSchema = z.strictObject({
  operationId: id,
  intent: digest.optional(),
  startup: startupSchema.optional(),
  reconcileRevokedCapture: z.literal(true).optional(),
});
const failure = z.object({
  code: z.string(),
  message: z.string(),
});
const receipt = z.object({
  operation_id: id,
  child_operation_id: id,
  status: z.enum(["completed", "uncertain", "failed", "unsupported"]),
  error: failure.nullish(),
  conversation_id: id.optional(),
  resource_execution: id.optional(),
  resource_snapshot_ref: resourceDigest.optional(),
  turn_id: id.optional(),
  fork_parent_id: id.optional(),
  resume_target_id: id.optional(),
  provider_start_execution: id.optional(),
  provider_start: z.literal("unsubmitted").optional(),
});
const reply = z.union([
  z.strictObject({ result: receipt }),
  z.strictObject({ error: failure.extend({ uncertain: z.boolean() }) }),
]);
const environment = z.strictObject({
  scope: z.uuid(),
  route: digest,
  stateDirectory: z.string().min(1),
});
type StartupRelay = Omit<ReturnType<typeof ManagerHost.embedded>, "close"> & {
  close?: () => void;
};

function receiveReceipt(fd: number, method: string, operationId: string) {
  return new Promise<z.infer<typeof receipt>>((resolve, reject) => {
    const socket = new Socket({ fd, readable: true, writable: true });
    const unavailable = () => {
      socket.destroy();
      reject(
        new ManagerHostError(
          "host_unavailable",
          "The embedded Suite execution owner could not confirm the operation.",
          method === "dispatch",
        ),
      );
    };
    socket.setTimeout(65_000, unavailable);
    socket.once("error", unavailable);
    socket.once("end", unavailable);
    const chunks: Buffer[] = [];
    let size = 0;
    socket.on("data", (chunk: Buffer) => {
      size += chunk.length;
      if (size > 65536) return unavailable();
      chunks.push(chunk);
      if (!chunk.includes(10)) return;
      try {
        const response = reply.parse(
          JSON.parse(Buffer.concat(chunks, size).toString("utf8")),
        );
        socket.destroy();
        if ("error" in response) {
          const { code, message, uncertain } = response.error;
          reject(new ManagerHostError(code, message, uncertain));
        } else {
          resolve(response.result);
        }
      } catch {
        unavailable();
      }
    });
    socket.end(`${JSON.stringify({ method, operationId })}\n`);
  });
}

function operationRelay(transport?: SuiteOperationTransport): {
  startup(route: string, providerStart: boolean): StartupRelay;
  receive(
    method: "lookup" | "dispatch",
    operationId: string,
  ): Promise<z.infer<typeof receipt>>;
} {
  if (transport) {
    const request = transport.request.bind(transport);
    return {
      startup: (route, providerStart) => ({
        owner: ManagerHost.embeddedOwner(route, request, providerStart),
        request,
      }),
      receive: async (method, operationId) =>
        receipt.parse(await transport.receive(method, operationId)),
    };
  }
  const fd = z.coerce
    .number()
    .int()
    .min(3)
    .parse(process.env.CONDUCTOR_SUITE_FD);
  return {
    startup: (route, providerStart) =>
      ManagerHost.embedded(route, fd, providerStart),
    receive: (method, operationId) => receiveReceipt(fd, method, operationId),
  };
}

async function authorizeStartup(
  request: {
    operationId: string;
    intent: string;
    startup: z.infer<typeof startupSchema>;
  },
  owner: ManagerHost,
  journal: ConversationJournal,
  scope: string,
  policy: ReturnType<typeof openSentinelPolicy>,
  providerStarts?: ConversationProviderStarts,
  previous?: JournalEntry,
) {
  if (
    request.startup.authority &&
    request.startup.authority !== policy?.enforcementIdentity
  )
    return {
      blocked: {
        status: "policy_blocked",
        error: {
          code: "policy_unavailable",
          message:
            "Retry this operation with its original Sentinel project and actor.",
        },
        authority: request.startup.authority,
        approval: request.startup.approval,
      },
    };
  const terminalRequirement =
    (request.startup.kind === "native" ||
      request.startup.kind === "terminal_delegation") &&
    (request.startup.provider === "codex" ||
      request.startup.provider === "opencode")
      ? await providerStarts?.requirement(request.operationId)
      : undefined;
  const guardedTerminal =
    terminalRequirement?.state === "required" ||
    (previous?.kind === "native-start" && !!previous.providerStartAuthority);
  const maxAge =
    configuredQuotaMaxAge(policy) ?? (guardedTerminal ? 120 : undefined);
  const {
    provider,
    environmentId,
    cwd,
    model,
    kind,
    conversationId,
    command,
    setting,
    answer,
    profile,
    args,
    concurrent,
    peerGroupId,
    codexServerMode,
    source,
    parentConversationId,
    mcpStartup,
    workerMcp,
    managedResources,
    delegableResources,
    inheritedResources,
    mcpTurnCapture,
    captureLaunchScope,
    nativeToolFingerprint,
    terminalControl,
    backgroundStop,
    device,
    permissionMode,
    maxBackgroundAgents,
    agentCapture,
    agentParent,
    codexAccess,
    projectId,
    projectSelector,
    sourceProjectId,
    approval,
  } = request.startup;
  if (
    mcpTurnCapture &&
    (source !== "suite_chat_tool" ||
      kind !== "send" ||
      provider !== "codex" ||
      !parentConversationId ||
      !conversationId ||
      device)
  )
    throw new ConversationError(
      "validation",
      "MCP inventory review requires the original captured Codex send.",
    );
  if (captureLaunchScope && !mcpTurnCapture)
    throw new ConversationError(
      "validation",
      "A capture scope requires its verified Suite owner.",
    );
  if (mcpTurnCapture && !policy?.enforcementIdentity)
    throw new ConversationError(
      "policy_unavailable",
      "Captured MCP inventory review requires Sentinel enforcement.",
    );
  const guardMcpInventory =
    Boolean(mcpTurnCapture) ||
    ((provider === "codex" || provider === "opencode") &&
      (!device || source === "suite_chat_paired") &&
      (kind === "send" ||
        kind === "command" ||
        (kind === "fork" &&
          provider === "codex" &&
          !device &&
          source === "suite_chat_tool")) &&
      configuredMcpToolInventory(policy));
  const metered = process.env.CONDUCTOR_SUITE_METERED_CHAT === "1";
  if (
    metered &&
    ((device
      ? source !== "suite_chat_paired"
      : source !== "suite_chat" && !mcpTurnCapture) ||
      (mcpTurnCapture &&
        (!captureLaunchScope ||
          !request.operationId.startsWith("suite-tool:") ||
          !z.uuid().safeParse(request.operationId.slice("suite-tool:".length))
            .success)) ||
      (provider !== "codex" &&
        !(
          (provider === "claude" || provider === "copilot") &&
          !device &&
          !mcpTurnCapture
        )) ||
      (kind !== "send" && kind !== "command") ||
      !policy?.enforcementIdentity)
  )
    throw new ConversationError(
      "configuration",
      "Metering needs an enforcing Codex or local Claude or Copilot Chat route.",
    );
  const pairedOpenCode =
    source === "suite_chat_paired" &&
    provider === "opencode" &&
    kind !== "background_stop";
  if (pairedOpenCode && (!policy?.enforcementIdentity || maxAge === undefined))
    throw new ConversationError(
      "policy_unavailable",
      "Paired OpenCode Chats require Sentinel enforcement and a configured quota age.",
    );
  const continuationId =
    kind === "fork" || kind === "resume" ? conversationId : undefined;
  const pairedRestore = kind === "resume" && source === "suite_chat_paired";
  const capturedContinuation =
    Boolean(continuationId) && source === "suite_chat_tool";
  // Resolve ownership independently of the requested source. Relabeling a
  // continuation must not hide the original launch or its required pin.
  const capturedStart = continuationId
    ? journal.suiteCapturedLaunch(scope, owner.routeId, continuationId)
    : undefined;
  const localStart = continuationId
    ? journal.suiteChatLaunch(scope, owner.routeId, continuationId)
    : undefined;
  const pairedStart = continuationId
    ? journal.get(scope, `connect-create:${continuationId}`)
    : undefined;
  if (
    (capturedStart?.launch?.permissionMode &&
      (!capturedContinuation || codexAccess?.role !== "captured")) ||
    (pairedStart?.launch?.permissionMode &&
      (!pairedRestore || codexAccess?.role !== "paired-resume")) ||
    (localStart?.launch?.permissionMode &&
      (kind !== "resume" ||
        source !== "suite_chat" ||
        codexAccess?.role !== "chat-resume"))
  )
    throw new ConversationError(
      "authority_changed",
      "Restore the retained Codex access binding for this Chat.",
    );
  const chatStart = pairedRestore ? pairedStart : localStart;
  const limitedChat = [localStart, pairedStart].find(
    (entry) => entry?.launch?.maxBackgroundAgents !== undefined,
  );
  let capacityContext = {};
  if (maxBackgroundAgents !== undefined && !policy?.enforcementIdentity)
    throw new ConversationError(
      "policy_unavailable",
      "Suite agent limits require enforcing Sentinel.",
    );
  if (
    agentCapture &&
    (source !== "suite_chat" ||
      kind !== "conversation" ||
      maxBackgroundAgents === undefined ||
      (codexAccess?.role === "chat" &&
        codexAccess.capturedScope !== agentCapture))
  )
    throw new ConversationError(
      "authority_changed",
      "The agent limit needs the original Chat capture.",
    );
  if (agentParent || capturedStart?.launch?.maxBackgroundAgents !== undefined) {
    const parent =
      agentParent &&
      journal.get(
        `suite-chat:${agentParent.chatScope}`,
        agentParent.startupOperation,
      );
    if (
      !policy?.enforcementIdentity ||
      provider !== "codex" ||
      source !== "suite_chat_tool" ||
      !agentParent?.startupOperation.startsWith("suite-create:") ||
      !parentConversationId ||
      device ||
      !parent?.policyDecisionId ||
      parent.kind !== "suite-chat" ||
      parent.status !== "completed" ||
      parent.routeId !== owner.routeId ||
      parent.ownerAttemptId !== parentConversationId ||
      parent.launch?.capturedScope !== scope.slice("suite-chat:".length) ||
      maxBackgroundAgents === undefined ||
      parent.launch.maxBackgroundAgents !== maxBackgroundAgents ||
      (!capturedContinuation &&
        ((kind !== "conversation" && kind !== "delegation") ||
          process.env.CONDUCTOR_SUITE_CAPTURED_PROVIDER_START !== "1")) ||
      (capturedContinuation &&
        (!capturedStart?.policyDecisionId ||
          capturedStart.launch?.maxBackgroundAgents !== maxBackgroundAgents ||
          capturedStart.launch.environmentId !== environmentId ||
          capturedStart.launch.cwd !== cwd))
    )
      throw new ConversationError(
        "authority_changed",
        "Restore the original Chat agent ceiling and captured worker.",
      );
    capacityContext = {
      max_background_agents: maxBackgroundAgents,
      background_agent_grants: {
        parent: parent.policyDecisionId,
        ...(capturedContinuation && {
          launch: capturedStart?.policyDecisionId,
        }),
      },
    };
  } else if (maxBackgroundAgents !== undefined || limitedChat) {
    const paired = source === "suite_chat_paired";
    const prefix = paired ? "connect-create:" : "suite-create:";
    const start = kind === "conversation";
    if (
      !policy?.enforcementIdentity ||
      provider !== "codex" ||
      source === "suite_chat_tool" ||
      !!device !== paired ||
      parentConversationId ||
      maxBackgroundAgents === undefined ||
      (start
        ? !request.operationId.startsWith(prefix) ||
          (paired
            ? process.env.CONDUCTOR_SUITE_PAIRED_PROVIDER_START
            : process.env.CONDUCTOR_SUITE_PROVIDER_START) !== "1"
        : kind !== "resume")
    )
      throw new ConversationError(
        "authority_changed",
        "Use the original governed Codex Chat and its background agent limit.",
      );
    if (
      !start &&
      (!limitedChat ||
        limitedChat !== chatStart ||
        !limitedChat.policyDecisionId ||
        limitedChat.kind !== "suite-chat" ||
        limitedChat.status !== "completed" ||
        !limitedChat.ownerAttemptId ||
        limitedChat.routeId !== owner.routeId ||
        !limitedChat.operationId.startsWith(prefix) ||
        limitedChat.launch?.provider !== provider ||
        limitedChat.launch.environmentId !== environmentId ||
        limitedChat.launch.cwd !== cwd ||
        limitedChat.launch.maxBackgroundAgents !== maxBackgroundAgents)
    )
      throw new ConversationError(
        "authority_changed",
        "Restore the original background agent limit and Chat target.",
      );
    capacityContext = {
      max_background_agents: maxBackgroundAgents,
      ...(start &&
        !paired && {
          background_agent_scopes: {
            delegation: hash(
              suiteDelegationScope(scope.slice("suite-chat:".length)),
            ),
            ...(agentCapture && {
              captured: hash(`suite-chat:${agentCapture}`),
            }),
          },
        }),
      ...(paired && {
        paired_chat_id: z
          .uuid()
          .parse(
            start ? request.operationId.slice(prefix.length) : conversationId,
          ),
      }),
      ...(!start && {
        resume_conversation_id: conversationId,
        background_agent_grants: { launch: limitedChat?.policyDecisionId },
      }),
    };
  }
  const isNative = kind === "native" || kind === "terminal_delegation";
  let permissionContext = {};
  let capturedWorkerMode: z.infer<typeof codexPermissionMode> | undefined;
  if (capturedStart?.launch?.capturedWorkerMode) {
    const launch = capturedStart.launch;
    if (
      !capturedContinuation ||
      !capturedStart.policyDecisionId ||
      !policy?.enforcementIdentity ||
      !parentConversationId ||
      codexAccess ||
      request.startup.parentLaunchOperation ||
      provider !== "codex" ||
      launch.provider !== provider ||
      launch.environmentId !== environmentId ||
      launch.cwd !== cwd ||
      permissionMode
    )
      throw new ConversationError(
        "authority_changed",
        "Recover the original captured worker and its access preset.",
      );
    capturedWorkerMode = launch.capturedWorkerMode;
    permissionContext = {
      suite_worker_mode: capturedWorkerMode,
      suite_worker_launch: capturedStart.policyDecisionId,
    };
  }
  let capturedParentDirectory: string | undefined;
  const parentOperation = request.startup.parentLaunchOperation;
  const terminalGrant = request.startup.terminalParentGrant;
  const terminalParent =
    isNative ||
    (kind === "terminal_control" &&
      terminalControl?.action === "input" &&
      !!terminalGrant);
  if (
    terminalGrant &&
    (!terminalParent || !parentOperation || !policy?.enforcementIdentity)
  )
    throw new ConversationError(
      "policy_unavailable",
      "A pinned terminal requires its original enforcing Chat route.",
    );
  if (
    policy?.enforcementIdentity &&
    process.env.CONDUCTOR_SUITE_CAPTURED_PROVIDER_START === "1" &&
    !codexAccess &&
    !parentOperation
  )
    throw new ConversationError(
      "authority_changed",
      "A captured worker requires its original Chat launch.",
    );
  if (parentOperation && policy?.enforcementIdentity) {
    if (
      source !== "suite_chat_tool" ||
      !parentConversationId ||
      codexAccess ||
      (terminalParent
        ? device || permissionMode !== "full-access"
        : (kind !== "delegation" && kind !== "conversation") ||
          process.env.CONDUCTOR_SUITE_CAPTURED_PROVIDER_START !== "1")
    )
      throw new ConversationError(
        "validation",
        "Only a captured worker, terminal launch or pinned input may inspect its parent.",
      );
    const target = await owner.inspectDelegationParentTarget({
      conversationId: parentConversationId,
      operationId: parentOperation,
    });
    if (!target || (terminalParent && (target.parentMode || target.workerMode)))
      throw new ConversationError(
        "authority_changed",
        "The captured parent launch could not be verified.",
      );
    if (
      terminalGrant &&
      (target.provider !== provider ||
        target.environmentId !== environmentId ||
        target.cwd !== cwd)
    )
      throw new ConversationError(
        "authority_changed",
        "The terminal no longer matches the original Chat target.",
      );
    if (!terminalParent) {
      if (
        provider !== "codex" ||
        !target.workerMode ||
        target.workerMode !== permissionMode ||
        (target.provider !== "codex" && target.provider !== "opencode") ||
        (target.provider === "codex") !== !!target.parentMode
      )
        throw new ConversationError(
          "authority_changed",
          "Restore the original captured worker and its permission preset.",
        );
      capturedWorkerMode = target.workerMode;
    }
    capturedParentDirectory = target.cwd;
    permissionContext = terminalGrant
      ? verifyTerminalParent(journal, terminalGrant, {
          operationId: parentOperation,
          parent: parentConversationId,
          routeId: owner.routeId,
          scope: scope.slice("suite-chat:".length),
          provider,
          environmentId,
          cwd,
        })
      : {
          ...(capturedWorkerMode && { suite_worker_mode: capturedWorkerMode }),
          ...(target.parentMode && {
            suite_delegation_access: {
              parent_mode: target.parentMode,
              predecessor_mode: null,
            },
          }),
          parent_target: {
            verified: true,
            same_provider: target.provider === provider,
            same_environment: target.environmentId === environmentId,
            within_directory: isWithin(target.cwd, cwd),
          },
        };
  }
  if (
    workerMcp &&
    (!policy?.enforcementIdentity ||
      !workerMcp.suiteToolCaptureDigest ||
      workerMcp.serverCount > 31 ||
      (!capturedWorkerMode && codexAccess?.role !== "captured"))
  )
    throw new ConversationError(
      "policy_unavailable",
      "Inherited MCP servers require an enforcing captured worker review.",
    );
  let resourceContext = {};
  if (delegableResources) {
    if (
      !policy?.enforcementIdentity ||
      !managedResources ||
      !mcpStartup?.suiteToolCaptureDigest ||
      codexAccess?.role !== "chat" ||
      !codexAccess.capturedScope ||
      inheritedResources ||
      hash(delegableResources.skills) !== hash(managedResources.skills) ||
      hash(delegableResources.instructions) !==
        hash(managedResources.instructions)
    )
      throw new ConversationError(
        "authority_changed",
        "Use the original managed Chat selection and captured tool scope.",
      );
    resourceContext = {
      allow_resource_delegation: true,
      delegable_resources: delegableResources,
    };
  }
  if (
    inheritedResources &&
    (codexAccess?.role !== "captured" ||
      capturedContinuation ||
      !policy?.enforcementIdentity ||
      managedResources ||
      projectSelector)
  )
    throw new ConversationError(
      "authority_changed",
      "Resource inheritance requires a pinned local Chat child.",
    );
  if (codexAccess) {
    if (
      !policy?.enforcementIdentity ||
      provider !== "codex" ||
      Boolean(device) !==
        (codexAccess.role === "paired" ||
          codexAccess.role === "paired-resume") ||
      !codexPermissionMode.safeParse(permissionMode).success
    )
      throw new ConversationError(
        "policy_unavailable",
        "Pinned Suite access requires enforcing Sentinel and a managed Codex preset.",
      );
    if (
      codexAccess.role === "chat-resume" ||
      codexAccess.role === "paired-resume"
    ) {
      if (
        (codexAccess.role === "paired-resume"
          ? !pairedRestore
          : source !== "suite_chat") ||
        !chatStart?.policyDecisionId ||
        chatStart.kind !== "suite-chat" ||
        chatStart.status !== "completed" ||
        !chatStart.ownerAttemptId ||
        chatStart.routeId !== owner.routeId ||
        chatStart.operationId !== codexAccess.startupOperation ||
        chatStart.launch?.permissionMode !== permissionMode ||
        chatStart.launch?.provider !== provider ||
        chatStart.launch.environmentId !== environmentId ||
        chatStart.launch.cwd !== cwd ||
        parentConversationId
      )
        throw new ConversationError(
          "authority_changed",
          "The Chat restore does not match its original Codex launch.",
        );
      permissionContext = {
        codex_access: { launch_decision_id: chatStart.policyDecisionId },
        resume_conversation_id: conversationId,
        ...(pairedRestore && { paired_chat_id: conversationId }),
      };
    } else if (codexAccess.role === "paired") {
      if (
        source !== "suite_chat_paired" ||
        kind !== "conversation" ||
        !request.operationId.startsWith("connect-create:") ||
        parentConversationId ||
        process.env.CONDUCTOR_SUITE_PAIRED_PROVIDER_START !== "1"
      )
        throw new ConversationError(
          "validation",
          "Use the authenticated companion Chat creation route.",
        );
      permissionContext = {
        paired_chat_id: z
          .uuid()
          .parse(request.operationId.slice("connect-create:".length)),
        codex_access: {
          parent_decision_id: null,
          predecessor_decision_id: null,
        },
      };
    } else if (codexAccess.role === "chat") {
      if (
        source !== "suite_chat" ||
        kind !== "conversation" ||
        parentConversationId ||
        !request.operationId.startsWith("suite-create:") ||
        process.env.CONDUCTOR_SUITE_PROVIDER_START !== "1"
      )
        throw new ConversationError(
          "validation",
          "Only a local Chat start can grant child access.",
        );
      permissionContext = {
        codex_access: {
          parent_decision_id: null,
          predecessor_decision_id: null,
        },
        codex_child_scopes: {
          delegation: hash(
            suiteDelegationScope(scope.slice("suite-chat:".length)),
          ),
          ...(codexAccess.capturedScope && {
            captured: hash(`suite-chat:${codexAccess.capturedScope}`),
          }),
        },
      };
    } else {
      const parent = journal.get(
        `suite-chat:${codexAccess.chatScope}`,
        codexAccess.startupOperation,
      );
      if (
        source !== "suite_chat_tool" ||
        (!capturedContinuation &&
          ((kind !== "conversation" && kind !== "delegation") ||
            process.env.CONDUCTOR_SUITE_CAPTURED_PROVIDER_START !== "1")) ||
        !parentConversationId ||
        !codexAccess.startupOperation.startsWith("suite-create:") ||
        !parent?.launch?.permissionMode ||
        parent.kind !== "suite-chat" ||
        parent.status !== "completed" ||
        !parent.policyDecisionId ||
        parent.routeId !== owner.routeId ||
        parent.ownerAttemptId !== parentConversationId
      )
        throw new ConversationError(
          "authority_changed",
          "The captured tool has no verified pinned parent launch.",
        );
      capturedParentDirectory = parent.launch.cwd;
      if (inheritedResources) {
        const { parent: original, selected } = inheritedResources;
        const names = selected.skills.map((item) => item.name);
        if (
          !policy?.enforcementIdentity ||
          parent.launch.capturedScope !== scope.slice("suite-chat:".length) ||
          parent.launch.provider !== provider ||
          parent.launch.environmentId !== environmentId ||
          parent.launch.cwd !== cwd ||
          !parent.launch.capturedResourceBinding ||
          parent.launch.capturedResourceBinding !==
            launchResourceBinding(
              policy.enforcementIdentity,
              provider,
              original,
            ) ||
          selected.skipped_count ||
          hash(original.skills.filter((item) => names.includes(item.name))) !==
            hash(selected.skills) ||
          (selected.instruction_count &&
            selected.instruction_set_digest !== original.instruction_set_digest)
        )
          throw new ConversationError(
            "resource_changed",
            "Restore the approved Chat resources and original worker target.",
          );
        resourceContext = {
          managed_resources: selected,
          resource_inheritance: {
            parent_decision_id: parent.policyDecisionId,
            parent_snapshot: original.snapshot_digest,
          },
        };
      }
      if (capturedContinuation) {
        if (
          !capturedStart?.policyDecisionId ||
          parent.launch.capturedScope !== scope.slice("suite-chat:".length) ||
          capturedStart.launch?.permissionMode !== permissionMode ||
          capturedStart.launch?.provider !== provider ||
          capturedStart.launch?.environmentId !== environmentId ||
          capturedStart.launch?.cwd !== cwd
        )
          throw new ConversationError(
            "authority_changed",
            "The captured Codex launch does not match this continuation.",
          );
        permissionContext = {
          codex_access: {
            parent_decision_id: parent.policyDecisionId,
            launch_decision_id: capturedStart.policyDecisionId,
          },
          ...(kind === "fork"
            ? { fork_parent_conversation_id: conversationId }
            : { resume_conversation_id: conversationId }),
        };
      } else {
        permissionContext = {
          codex_access: {
            parent_decision_id: parent.policyDecisionId,
            predecessor_decision_id: null,
          },
          parent_target: {
            verified: true,
            same_provider: parent.launch.provider === provider,
            same_environment: parent.launch.environmentId === environmentId,
            within_directory: isWithin(parent.launch.cwd, cwd),
          },
        };
      }
    }
  }
  if ((kind === "background_stop") !== Boolean(backgroundStop))
    throw new ConversationError(
      "validation",
      "A background stop requires the exact process revision.",
    );
  if (backgroundStop) {
    if (!policy?.enforcementIdentity)
      throw new ConversationError(
        "policy_unavailable",
        "Background stops require Sentinel enforcement.",
      );
    const paired = source === "suite_chat_paired";
    const panel = source === "suite_chat" || paired;
    const prefix = panel ? "suite:background-stop:" : "suite-tool:";
    if (
      (!panel && source !== "suite_chat_tool") ||
      paired !== Boolean(device) ||
      (paired && (projectId !== undefined || !isCompanionDirectory(cwd))) ||
      !request.operationId.startsWith(prefix) ||
      !z.uuid().safeParse(request.operationId.slice(prefix.length)).success ||
      !z.uuid().safeParse(parentConversationId).success ||
      !z.uuid().safeParse(conversationId).success ||
      panel !== (parentConversationId === conversationId) ||
      (panel &&
        (cwd !== backgroundStop.readerCwd ||
          (projectId ?? null) !== backgroundStop.readerProjectId)) ||
      !["codex", "opencode"].includes(provider) ||
      Object.keys(request.startup).some(
        (key) =>
          ![
            "kind",
            "provider",
            "environmentId",
            "cwd",
            "parentConversationId",
            "conversationId",
            "source",
            "projectId",
            "backgroundStop",
            "device",
            "authority",
            "approval",
          ].includes(key),
      )
    )
      throw new ConversationError(
        "validation",
        "Select the original Chat or its owned conversation and exact stop operation.",
      );
    if (!paired) {
      await resolveReadDirectory(cwd);
      await resolveReadDirectory(backgroundStop.readerCwd);
    }
  }
  const guardSettings =
    guardedTerminal ||
    (isNative && process.env.CONDUCTOR_SENTINEL_NATIVE_LAUNCH_SETTINGS === "1");
  if (
    (kind === "terminal_control") !== Boolean(terminalControl) ||
    (terminalControl &&
      (!request.operationId.startsWith("suite-tool:") ||
        !z.uuid().safeParse(request.operationId.slice("suite-tool:".length))
          .success ||
        args ||
        command ||
        conversationId ||
        mcpStartup ||
        codexAccess ||
        model ||
        setting ||
        answer))
  ) {
    throw new ConversationError(
      "validation",
      "A terminal control needs an exact captured operation and terminal revision.",
    );
  }
  const guardNativeInventory =
    Boolean(terminalControl) ||
    (isNative && process.env.CONDUCTOR_SENTINEL_NATIVE_TOOL_INVENTORY === "1");
  if (guardNativeInventory !== Boolean(nativeToolFingerprint))
    throw new ConversationError(
      "tool_inventory",
      "Native inventory review requires the selected tool on its captured Chat host.",
    );
  if (
    (guardSettings || guardNativeInventory) &&
    (!policy?.enforcementIdentity ||
      source !== "suite_chat_tool" ||
      !parentConversationId ||
      device ||
      permissionMode !== "full-access")
  )
    throw new ConversationError(
      "policy_unavailable",
      "Terminal review requires an enforcing policy and a captured local full-access Chat.",
    );
  if (
    kind === "answer" &&
    (process.env.CONDUCTOR_SENTINEL_RESPONSE_MAX_AGE_SECONDS !== undefined ||
      process.env.CONDUCTOR_SENTINEL_CANCEL_UNANSWERED_SECONDS !== undefined) &&
    !policy?.enforcementIdentity
  )
    throw new ConversationError(
      "policy_unavailable",
      "A response deadline requires Sentinel enforcement.",
    );
  if ((kind === "send" || kind === "command") && !policy)
    configuredRequestWait(false);
  if (
    (managedResources?.skill_count ||
      (source === "suite_chat_paired" && managedResources)) &&
    !policy?.enforcementIdentity
  )
    throw new ConversationError(
      "policy_unavailable",
      "Managed project resources require an enforcing Sentinel policy.",
    );
  if (
    process.env.CONDUCTOR_SENTINEL_CONVERSATION_DATA_ROUTE_FILE !== undefined &&
    !policy?.enforcementIdentity &&
    !backgroundStop &&
    terminalControl?.action !== "stop"
  )
    throw new ConversationError(
      "policy_unavailable",
      "Conversation data routes require enforcing Sentinel policy.",
    );
  const turnLaunch =
    conversationId &&
    (kind === "send" ||
      kind === "command" ||
      kind === "answer" ||
      kind === "setting")
      ? journal.turnLaunch(
          scope,
          owner.routeId,
          conversationId,
          policy?.enforcementIdentity,
          true,
          captureLaunchScope,
        )
      : undefined;
  if (!policy) return {};
  const isDelegation = kind === "delegation" || kind === "terminal_delegation";
  if (isNative && !profile)
    throw new ConversationError(
      "validation",
      "A native launch needs an exact profile.",
    );
  const continuation =
    kind === "resume" ||
    kind === "fork" ||
    kind === "send" ||
    kind === "command" ||
    kind === "setting" ||
    kind === "queue_edit" ||
    kind === "answer";
  if (continuation && !conversationId)
    throw new ConversationError(
      "validation",
      "The operation needs an exact saved conversation.",
    );
  const target = { provider, environmentId, cwd, model };
  if (kind === "command" && (!command || !conversationId))
    throw new ConversationError(
      "validation",
      "Supply the exact command and arguments.",
    );
  const launchSettings =
    guardSettings && profile
      ? nativeLaunchSettingsSchema.parse(
          await owner.inspectNativeLaunchSettings({ ...target, profile, args }),
        )
      : undefined;
  const commandObservation =
    kind === "command" && conversationId && command
      ? commandAdmission.safeParse(
          await owner.inspectConversationCommandEffect(
            conversationId,
            command.name,
            command.arguments,
          ),
        )
      : undefined;
  if (commandObservation && !commandObservation.success)
    throw new ConversationError(
      "unsupported",
      "The saved worker cannot confirm the command effect and any setting change.",
    );
  const observedCommand = commandObservation?.data;
  if (kind === "setting" && (!setting || !conversationId))
    throw new ConversationError(
      "validation",
      "Supply the exact setting name and value.",
    );
  const observedSetting =
    kind === "setting" && conversationId && setting
      ? settingChange.parse(
          await owner.inspectConversationSettingChange(
            conversationId,
            setting.name,
            setting.value,
          ),
        )
      : (observedCommand?.setting ?? undefined);
  if (
    setting &&
    observedSetting &&
    (setting.value !== observedSetting.value ||
      setting.name !== observedSetting.name)
  )
    throw new ConversationError(
      "conflict",
      "The observed setting differs from the requested change.",
    );
  const commandEffect = observedCommand?.effect;
  if (kind === "answer" && (!answer || !conversationId))
    throw new ConversationError(
      "validation",
      "Supply the exact pending request and answer.",
    );
  const observedAnswer =
    kind === "answer" && answer && conversationId
      ? verifiedResponse(
          await owner.inspectConversationResponse(
            conversationId,
            answer.requestId,
            answer.response,
          ),
          answer.requestId,
          Boolean(policy?.enforcementIdentity),
        )
      : undefined;
  const waitsForModel =
    kind === "setting" &&
    provider === "copilot" &&
    observedSetting?.name === "model";
  const wait =
    kind === "send" ||
    kind === "delegation" ||
    commandEffect === "turn" ||
    waitsForModel
      ? configuredRequestWait(Boolean(policy.enforcementIdentity))
      : undefined;
  const startsInference =
    kind === "send" ||
    commandEffect === "turn" ||
    commandEffect === "continuation" ||
    observedAnswer?.effect === "model_compaction";
  const turn =
    startsInference && conversationId
      ? await observeTurnAdmission(owner, conversationId, maxAge)
      : undefined;
  const inventory =
    guardMcpInventory &&
    conversationId &&
    (kind === "send" || kind === "fork" || commandEffect === "turn")
      ? await observeMcpToolInventory(owner, conversationId)
      : undefined;
  const pairedLaunch =
    source === "suite_chat_paired" &&
    conversationId &&
    (kind === "send" || commandEffect === "turn")
      ? journal.pairedChatLaunch(
          scope,
          owner.routeId,
          conversationId,
          Boolean(inventory?.runtime_capabilities),
        )
      : undefined;
  const launchSnapshot =
    inventory?.runtime_capabilities && conversationId
      ? verifiedLaunchSnapshot(
          pairedLaunch ??
            journal.suiteChatLaunch(scope, owner.routeId, conversationId) ??
            capturedStart ??
            journal.suiteCapturedLaunch(scope, owner.routeId, conversationId),
          policy.enforcementIdentity,
          inventory.runtime_capabilities,
          {
            source,
            device_id: device?.id,
            device_instance_id: device?.instance,
            provider,
            environment_id: environmentId,
            working_directory: hash(cwd),
          },
        )
      : undefined;
  const verified = turn?.quota?.target;
  if (
    verified &&
    (verified.provider !== provider ||
      verified.environmentId !== environmentId ||
      verified.cwd !== cwd)
  )
    throw new ConversationError(
      "conflict",
      "The live turn evidence does not match the saved Suite conversation.",
    );
  const prepared =
    (kind === "fork" || kind === "resume") && conversationId
      ? await providerStarts?.prepareContinuation(
          kind,
          request.operationId,
          owner,
          conversationId,
          previous,
        )
      : undefined;
  const continuationQuota = prepared?.quota;
  if (
    prepared?.start &&
    continuationQuota &&
    (continuationQuota.target?.environmentId !== environmentId ||
      continuationQuota.target?.provider !== provider ||
      continuationQuota.target?.cwd !== cwd)
  )
    throw new ConversationError(
      "provider_start_unavailable",
      "The verified payer does not match the saved conversation.",
    );
  const quota =
    continuationQuota ??
    (turn
      ? (turn.quota ?? { context: { quota_state: "unconfigured" } })
      : maxAge === undefined ||
          terminalControl ||
          backgroundStop ||
          kind === "queue_edit" ||
          commandEffect === "control" ||
          observedSetting ||
          observedAnswer
        ? { context: { quota_state: "unconfigured" } }
        : continuation && conversationId
          ? await (kind === "resume" ? resumeQuotaContext : forkQuotaContext)(
              owner,
              conversationId,
              maxAge,
            )
          : isNative && profile
            ? await nativeQuotaContext(
                owner,
                { ...target, profile, args },
                maxAge,
              )
            : provider === "codex" ||
                (provider === "opencode" &&
                  kind === "conversation" &&
                  (source === "suite_chat" || source === "suite_chat_paired"))
              ? await conversationLaunchQuotaContext(
                  owner,
                  { ...target, provider, codexServerMode },
                  maxAge,
                )
              : { context: { quota_state: "unsupported" } });
  if (
    pairedOpenCode &&
    (kind === "conversation" || startsInference) &&
    (!quota.evidence ||
      quota.context.quota_spending_cap_source !== "openrouter_current_key")
  )
    throw new ConversationError(
      "quota_evidence_changed",
      "The companion could not verify the selected OpenRouter key.",
    );
  const quotaModel = turn
    ? turn.model
    : "model" in quota && typeof quota.model === "string"
      ? quota.model
      : "quota_model" in quota.context &&
          typeof quota.context.quota_model === "string"
        ? quota.context.quota_model
        : model;
  if (
    guardedTerminal &&
    (!profile ||
      !launchSettings ||
      !quota.evidence ||
      !terminalPayerVerified(provider, quota.context))
  )
    throw new ConversationError(
      "provider_start_unavailable",
      "No verified payer for this captured terminal.",
    );
  const providerStart = isNative
    ? guardedTerminal && profile
      ? await prepareTerminalStart(
          owner,
          {
            ...target,
            operationId: request.operationId,
            profile,
            args,
            concurrent,
            expectedLaunchSettings: launchSettings,
            quotaEvidence: quota.evidence,
          },
          quotaModel,
          terminalRequirement?.state === "required"
            ? terminalRequirement.retained
            : undefined,
        )
      : undefined
    : kind === "fork" || kind === "resume"
      ? prepared?.start
      : provider === "codex" || provider === "opencode"
        ? await providerStarts?.prepare(
            request.operationId,
            {
              ...target,
              provider,
              codexServerMode,
              delegated: kind === "delegation",
              projectId: projectSelector ? projectId : undefined,
              quotaFingerprint: quota.evidence?.fingerprint,
            },
            previous,
          )
        : undefined;
  if (previous && !providerStart) return {};
  const options =
    metered && startsInference
      ? configuredTurnSpend(policy, device ? "chat" : "local-chat", provider)
      : undefined;
  if (
    options?.sdkChat &&
    observedCommand?.effect === "turn" &&
    (options.sdkChat !== "claude" || observedCommand.metered_prompt !== true)
  )
    throw new ConversationError(
      "turn_meter_unsupported",
      "The SDK worker cannot confirm usage for this command.",
    );
  if (options && commandEffect === "continuation")
    throw new ConversationError(
      "turn_meter_unsupported",
      "A continuing command needs a separate turn budget.",
    );
  const meter =
    options && conversationId
      ? new ConversationTurnSpend(options, owner, hash(scope))
      : undefined;
  const basis =
    meter && conversationId
      ? await meter.capture(
          conversationId,
          request.operationId,
          undefined,
          undefined,
          commandEffect === "turn" ? command?.name : undefined,
        )
      : undefined;
  if (basis?.delegation)
    throw new ConversationError(
      "turn_meter_unsupported",
      "Use the funded assignment route for a delegated conversation.",
    );
  const operation: GovernedOperation = backgroundStop
    ? {
        operation: "conversation.background_stop",
        operationKey: request.operationId,
        scope: hash(scope),
        route: owner.routeId,
        target: z.uuid().parse(conversationId),
        intentDigest: hash(
          device
            ? [request.intent, backgroundStop, device]
            : [request.intent, backgroundStop],
        ),
        context: {
          source,
          provider,
          environment_id: environmentId,
          execution_mode: "conversation",
          parent_conversation_id: z.uuid().parse(parentConversationId),
          target_project_id: projectId ?? null,
          target_workspace: hash(cwd),
          ...(device && {
            device_id: device.id,
            device_instance_id: device.instance,
          }),
          reader_workspace: hash(backgroundStop.readerCwd),
          reader_project_id: backgroundStop.readerProjectId,
          tool: "stop_conversation_background_process",
          tool_fingerprint: backgroundStop.toolFingerprint,
          process_id: backgroundStop.processId,
          process_revision: backgroundStop.revision,
          conversation_reference_digest: backgroundStop.referenceDigest,
        },
      }
    : {
        operation: terminalControl
          ? terminalControl.action === "input"
            ? "conversation.native_input"
            : "conversation.native_stop"
          : isDelegation
            ? "delegation.assign"
            : isNative
              ? "conversation.native_start"
              : observedSetting
                ? "conversation.configure"
                : startsInference
                  ? "conversation.send"
                  : continuation
                    ? `conversation.${kind}`
                    : "conversation.start",
        operationKey: request.operationId,
        scope: hash(scope),
        route: owner.routeId,
        target:
          terminalControl?.executionId ??
          (continuation ? conversationId : undefined) ??
          environmentId,
        ...(launchSettings && {
          parameters: { native_launch_digest: launchSettings.launch },
        }),
        intentDigest: observedAnswer
          ? hash([request.intent, observedAnswer.proof])
          : request.intent,
        context: {
          ...quota.context,
          ...((startsInference || observedAnswer || observedSetting) &&
            turnLaunch),
          ...(wait && { cancel_unanswered_seconds: wait }),
          ...(basis && { conversation_turn_basis: basis }),
          ...(inventory && mcpInventoryContext(inventory)),
          ...(launchSnapshot && { runtime_launch_snapshot: launchSnapshot }),
          ...(managedResources && { managed_resources: managedResources }),
          ...resourceContext,
          ...(mcpStartup && {
            mcp_startup: {
              selection_digest: mcpStartup.selectionDigest,
              resource_digest: mcpStartup.resourceDigest,
              server_count: mcpStartup.serverCount,
              required_count: mcpStartup.requiredCount,
              ...(mcpStartup.suiteToolCaptureDigest && {
                suite_tool_capture_digest: mcpStartup.suiteToolCaptureDigest,
              }),
            },
          }),
          ...(request.startup.taskTools && {
            suite_task_tools: request.startup.taskTools,
          }),
          ...(workerMcp?.suiteToolCaptureDigest && {
            suite_worker_mcp: {
              selection_digest: workerMcp.selectionDigest,
              resource_digest: workerMcp.resourceDigest,
              server_count: workerMcp.serverCount,
              required_count: workerMcp.requiredCount,
              suite_tool_capture_digest: workerMcp.suiteToolCaptureDigest,
            },
          }),
          ...(mcpTurnCapture && { suite_tool_capture_digest: mcpTurnCapture }),
          ...(providerStart
            ? {
                ...(kind === "fork" && {
                  fork_parent_conversation_id: conversationId,
                }),
                ...(kind === "resume" && {
                  resume_conversation_id: conversationId,
                }),
                conversation_provider_operation_id: request.operationId,
                conversation_provider_start: providerStart.binding,
              }
            : {}),
          source,
          provider,
          environment_id: environmentId,
          working_directory: hash(cwd),
          model:
            observedAnswer?.effect === "model_compaction"
              ? observedAnswer.target_model
              : observedAnswer?.effect === "decline_model_compaction"
                ? observedAnswer.previous_model
                : observedSetting?.name === "model"
                  ? observedSetting.value
                  : (quotaModel ?? null),
          permission_mode: capturedWorkerMode ?? permissionMode ?? null,
          ...permissionContext,
          ...capacityContext,
          project_id: projectId ?? null,
          ...(sourceProjectId ? { source_project_id: sourceProjectId } : {}),
          ...(commandEffect && command
            ? { command_name: command.name, command_effect: commandEffect }
            : {}),
          ...(observedSetting
            ? {
                setting_name: observedSetting.name,
                setting_value: observedSetting.value,
                previous_setting_value: observedSetting.previous,
              }
            : {}),
          ...(observedAnswer && responseContext(observedAnswer)),
          ...(parentConversationId
            ? { parent_conversation_id: parentConversationId }
            : {}),
          ...(device
            ? { device_id: device.id, device_instance_id: device.instance }
            : {}),
          ...(codexServerMode ? { codex_server_mode: codexServerMode } : {}),
          ...(terminalControl &&
            nativeToolFingerprint && {
              tool:
                terminalControl.action === "input"
                  ? "write_terminal_input"
                  : "stop_terminal_execution",
              tool_fingerprint: nativeToolFingerprint,
              execution_mode: "terminal",
              native_action: terminalControl.action,
              expected_revision: terminalControl.revision,
              lifecycle_revision: terminalControl.lifecycleRevision,
              terminal_state_digest: terminalControl.stateDigest,
              terminal_reference_digest: terminalControl.referenceDigest,
              ...(terminalControl.action === "input"
                ? {
                    input_bytes: terminalControl.inputBytes,
                    submit: terminalControl.submit,
                  }
                : { force: terminalControl.force }),
            }),
          ...(isNative
            ? {
                profile: profile ?? null,
                execution_mode: "terminal",
                ...(nativeToolFingerprint && {
                  tool: isDelegation
                    ? "delegate_terminal_task"
                    : "start_terminal_execution",
                  tool_fingerprint: nativeToolFingerprint,
                }),
                ...(launchSettings && {
                  native_arguments_digest: launchSettings.arguments,
                  native_environment_digest: launchSettings.environment,
                  native_launch_digest: launchSettings.launch,
                }),
                argument_count: args?.length ?? 0,
                concurrent: concurrent ?? false,
                ...(quota.evidence
                  ? { quota_evidence_source: "managed_native_launch" }
                  : {}),
              }
            : {}),
          ...(isDelegation
            ? {
                concurrent: concurrent ?? false,
                peer_group_id: peerGroupId ?? null,
                notify_parent: false,
                previous_assignment_id: null,
                previous_attempt_id: null,
              }
            : {}),
        },
      };
  if (operation.operation === "conversation.start")
    operation.context = { ...operation.context, start_origin: source };
  const classifiedChild =
    source === "suite_chat_tool" &&
    (kind === "conversation" || isDelegation || isNative) &&
    requiresDataRoute(operation.operation);
  if (classifiedChild && (!parentConversationId || !capturedParentDirectory))
    throw new ConversationError(
      "data_classification_denied",
      "A captured launch requires the original Chat workspace.",
    );
  const verify = await bindConversationData(
    operation,
    policy,
    undefined,
    classifiedChild
      ? { parent: hash(capturedParentDirectory), predecessor: null }
      : undefined,
  );
  const approvalIntent = hash([policy.enforcementIdentity, operation]);
  const retainedApproval =
    approval?.intent === approvalIntent ? approval : undefined;
  try {
    let decisionId = await policy.authorize(
      operation,
      retainedApproval || providerStart || basis || backgroundStop
        ? {
            recoverApproval: {
              approvalId: retainedApproval?.id,
              revalidate: true,
            },
          }
        : undefined,
    );
    const checkDataRoute = verify ? () => verify(decisionId) : undefined;
    await checkDataRoute?.();
    if ((terminalControl || backgroundStop) && !decisionId)
      throw new ConversationError(
        "policy_unavailable",
        "Sentinel did not authorize this process control.",
      );
    if (
      (codexAccess ||
        terminalGrant ||
        capturedWorkerMode ||
        maxBackgroundAgents !== undefined) &&
      !decisionId
    )
      throw new ConversationError(
        "policy_unavailable",
        "Sentinel did not confirm the Suite Codex preset.",
      );
    if (providerStart && !decisionId)
      throw new ConversationError(
        "policy_unavailable",
        "Sentinel did not authorize this provider start.",
      );
    if (inventory && !decisionId)
      throw new ConversationError(
        "policy_unavailable",
        "Sentinel did not authorize the requested turn.",
      );
    if (meter && basis && conversationId) {
      if (!decisionId)
        throw new ConversationError(
          "policy_unavailable",
          "The metered turn needs an admission decision.",
        );
      if (basis.estimate_source)
        journal.recordSuiteEstimate(
          scope,
          owner.routeId,
          policy.enforcementIdentity,
          conversationId,
          request.operationId,
          "authorized",
          undefined,
          basis.payer_revision,
        );
      try {
        const reserved = await meter.reserve(conversationId, decisionId, basis);
        decisionId = reserved.decision_id;
      } catch (error) {
        if (!(error instanceof ConversationError)) throw error;
        return {
          blocked: {
            status: "policy_blocked",
            error: { code: error.code, message: error.message },
            decisionId,
            authority: policy.enforcementIdentity,
            approval: retainedApproval,
          },
        };
      }
    }
    return {
      decisionId,
      suiteAdmission: decisionId
        ? { operation: operation.operation, kind, source }
        : undefined,
      checkDataRoute,
      expectedResourceSelection:
        inheritedResources?.selected.snapshot_digest ??
        delegableResources?.snapshot_digest ??
        (source === "suite_chat_paired"
          ? managedResources?.snapshot_digest
          : undefined),
      expectedMaxBackgroundAgents: maxBackgroundAgents,
      expectedTerminalParentDecisionId: terminalGrant?.decisionId,
      expectedWorkerMcpDigest: workerMcp?.selectionDigest,
      expectedCapturedWorkerMode: capturedWorkerMode,
      expectedCodexAccess: codexAccess
        ? codexPermissionMode.parse(permissionMode)
        : undefined,
      expectedLaunchSettings: decisionId ? launchSettings : undefined,
      expectedToolFingerprint: decisionId ? nativeToolFingerprint : undefined,
      expectedBackgroundStop: decisionId ? backgroundStop : undefined,
      expectedTerminalControl: decisionId ? terminalControl : undefined,
      expectedNativeThread: basis?.native_thread_id,
      expectedTurnPayer: basis && meter?.payerProof(basis),
      expectedMcpInventory: inventory?.digest,
      expectedWorkerSnapshot:
        source === "suite_chat_tool" ? launchSnapshot : undefined,
      requestWait: admittedRequestWait(wait, decisionId),
      providerStart: decisionId ? providerStart : undefined,
      providerApproval: retainedApproval,
      expectedQuota:
        decisionId && (!providerStart || kind === "fork" || kind === "resume")
          ? quota.evidence
          : undefined,
      expectedModel: decisionId ? turn?.model : undefined,
      expectedEffect: decisionId ? commandEffect : undefined,
      expectedSetting: decisionId ? observedSetting : undefined,
      expectedResponse: decisionId ? observedAnswer : undefined,
    };
  } catch (error) {
    if (!(error instanceof SentinelPolicyError)) throw error;
    if (basis?.estimate_source && conversationId)
      journal.recordSuiteEstimate(
        scope,
        owner.routeId,
        policy.enforcementIdentity,
        conversationId,
        request.operationId,
        error.decision?.reason,
        error.decision?.estimate_subject,
        basis.payer_revision,
      );
    return {
      blocked: {
        status: "policy_blocked",
        error: { code: error.code, message: error.message },
        decisionId: error.decision?.decision_id,
        authority: policy.enforcementIdentity,
        approval:
          error.code === "policy_approval_required" &&
          error.decision?.approval_id
            ? { id: error.decision.approval_id, intent: approvalIntent }
            : undefined,
      },
    };
  }
}

export async function coordinateSuiteOperation(
  input: unknown,
  transport?: SuiteOperationTransport,
) {
  const request = requestSchema.parse(input);
  if (request.startup && !request.intent)
    throw new ConversationError(
      "validation",
      "A startup admission requires an exact launch intent.",
    );
  const config = environment.parse({
    scope: process.env.CONDUCTOR_SUITE_CHAT,
    route: process.env.CONDUCTOR_SUITE_OWNER,
    stateDirectory: process.env.CONDUCTOR_STATE_DIR,
  });
  const exchange = operationRelay(transport);
  const journal = new ConversationJournal(config.stateDirectory);
  const scope = `suite-chat:${config.scope}`;
  const routeId = `suite-embedded:${config.route}`;
  let relay: StartupRelay | undefined;
  try {
    const existing = journal.get(scope, request.operationId);
    if (!existing && !request.intent)
      throw new ConversationError(
        "not_found",
        "No Conductor operation has been admitted with that key.",
      );
    if (existing && existing.routeId !== routeId)
      throw new ConversationError(
        "owner_changed",
        "Use the original Suite execution owner for this chat.",
      );
    if (existing && request.intent && request.intent !== existing.digest)
      throw new ConversationError(
        "conflict",
        "The operation key already names a different request.",
      );
    const startup = request.startup;
    const reconcileRevokedCapture = request.reconcileRevokedCapture === true;
    const chatProviderStartup =
      process.env.CONDUCTOR_SUITE_PROVIDER_START === "1";
    const capturedProviderStartup =
      process.env.CONDUCTOR_SUITE_CAPTURED_PROVIDER_START === "1";
    const pairedProviderStartup =
      process.env.CONDUCTOR_SUITE_PAIRED_PROVIDER_START === "1";
    const providerStartup =
      chatProviderStartup || capturedProviderStartup || pairedProviderStartup;
    // A fork uses its retained worker's live evidence and the existing fork dispatch contract.
    const forkStartup =
      startup?.kind === "fork" && startup.provider === "codex";
    const resumeStartup =
      startup?.kind === "resume" &&
      (startup.provider === "codex" ||
        (startup.provider === "opencode" &&
          (startup.source === "suite_chat" ||
            startup.source === "suite_chat_paired")));
    const pairedResume = resumeStartup && !!startup.device;
    if (
      resumeStartup &&
      (pairedResume !== (startup.source === "suite_chat_paired") ||
        (pairedResume &&
          (!request.operationId.startsWith("suite-resume:") ||
            !z
              .uuid()
              .safeParse(request.operationId.slice("suite-resume:".length))
              .success)))
    )
      throw new ConversationError(
        "validation",
        "Use the retained paired Chat resume operation.",
      );
    const terminalStartup =
      (startup?.kind === "native" || startup?.kind === "terminal_delegation") &&
      (startup.provider === "codex" || startup.provider === "opencode") &&
      startup.source === "suite_chat_tool" &&
      !startup.device;
    const providerAdmission =
      providerStartup || forkStartup || resumeStartup || terminalStartup;
    const roleCount = [
      chatProviderStartup,
      capturedProviderStartup,
      pairedProviderStartup,
    ].filter(Boolean).length;
    const source = pairedProviderStartup
      ? "suite_chat_paired"
      : capturedProviderStartup
        ? "suite_chat_tool"
        : "suite_chat";
    const prefix = pairedProviderStartup
      ? "connect-create:"
      : capturedProviderStartup
        ? "suite-tool:"
        : undefined;
    if (
      startup?.managedResources &&
      (startup.kind !== "conversation" ||
        (pairedProviderStartup
          ? (startup.provider !== "codex" &&
              !(
                startup.provider === "opencode" &&
                startup.managedResources.skill_count === 0 &&
                startup.managedResources.instruction_count === 1
              )) ||
            startup.managedResources.skipped_count !== 0 ||
            !startup.device ||
            !request.operationId.startsWith("connect-create:")
          : !chatProviderStartup ||
            !request.operationId.startsWith("suite-create:")) ||
        (startup.mcpStartup &&
          startup.managedResources.snapshot_digest !==
            startup.mcpStartup.resourceDigest))
    )
      throw new ConversationError(
        "validation",
        "Use the retained Chat resources for this launch.",
      );
    if (
      (startup?.taskTools &&
        (!capturedProviderStartup ||
          startup.kind !== "delegation" ||
          (startup.workerMcp &&
            startup.workerMcp.suiteToolCaptureDigest !==
              startup.taskTools.capture_digest))) ||
      (capturedProviderStartup &&
        startup?.kind === "delegation" &&
        process.env.CONDUCTOR_SENTINEL_MCP_TOOL_INVENTORY === "1" &&
        !startup.taskTools)
    )
      throw new ConversationError(
        "validation",
        "Use the captured task and worker IDs for live MCP review.",
      );
    if (
      startup?.workerMcp &&
      (!capturedProviderStartup ||
        startup.projectSelector ||
        startup.inheritedResources ||
        startup.managedResources ||
        startup.mcpStartup)
    )
      throw new ConversationError(
        "validation",
        "Only a same-workspace captured worker may inherit the Chat MCP selection.",
      );
    if (
      startup?.mcpStartup &&
      (!chatProviderStartup || !request.operationId.startsWith("suite-create:"))
    )
      throw new ConversationError(
        "validation",
        "MCP startup evidence requires the original local Chat creation.",
      );
    if (
      providerStartup &&
      (roleCount !== 1 ||
        (startup?.kind !== "conversation" &&
          !(capturedProviderStartup && startup?.kind === "delegation")) ||
        (startup.provider !== "codex" &&
          !(
            (chatProviderStartup || pairedProviderStartup) &&
            startup.provider === "opencode"
          )) ||
        startup.source !== source ||
        Boolean(startup.device) !== pairedProviderStartup ||
        Boolean(startup.parentConversationId) !== capturedProviderStartup ||
        (startup.projectSelector &&
          !(
            capturedProviderStartup &&
            startup.projectId &&
            startup.sourceProjectId
          )) ||
        (prefix !== undefined &&
          (!request.operationId.startsWith(prefix) ||
            !z.uuid().safeParse(request.operationId.slice(prefix.length))
              .success)))
    )
      throw new ConversationError(
        "validation",
        "Provider start admission requires an exact Suite Chat launch.",
      );
    if (startup) {
      const terminalParent =
        (startup.kind === "native" ||
          startup.kind === "terminal_delegation" ||
          (startup.kind === "terminal_control" &&
            startup.terminalControl?.action === "input" &&
            !!startup.terminalParentGrant)) &&
        !!startup.parentLaunchOperation;
      relay = exchange.startup(
        config.route,
        providerStartup || terminalParent || terminalStartup,
      );
    }
    const policy =
      (!existing && startup) ||
      (startup && process.env.CONDUCTOR_SUITE_METERED_CHAT === "1") ||
      providerAdmission ||
      existing?.providerStartAuthority ||
      existing?.policyDecisionId
        ? openSentinelPolicy()
        : undefined;
    const verifyPrincipal = async (entry: JournalEntry) => {
      if (!entry.policyDecisionId) return;
      const retained = entry.suiteAdmission;
      if (!retained || !policy?.enforcementIdentity)
        throw new ConversationError(
          "policy_unavailable",
          "Recover this Suite operation with the original admission and enforcing Sentinel client.",
        );
      if (
        startup &&
        (startup.source !== retained.source || startup.kind !== retained.kind)
      )
        throw new ConversationError(
          "conflict",
          "Use the original Suite operation and source for recovery.",
        );
      await policy.verifyDecisionPrincipal(entry.policyDecisionId, {
        scope: hash(scope),
        route: routeId,
        operation: retained.operation,
        startOrigin:
          retained.operation === "conversation.start"
            ? retained.source
            : undefined,
      });
    };
    if (existing) await verifyPrincipal(existing);
    const authority = policy?.enforcementIdentity;
    if (startup?.taskTools && !authority)
      throw new ConversationError(
        "policy_unavailable",
        "Live worker tools require enforcing Sentinel policy.",
      );
    if (
      startup?.projectSelector &&
      startup.kind === "delegation" &&
      !(capturedProviderStartup && authority)
    )
      throw new ConversationError(
        "policy_unavailable",
        "Selecting a delegation project requires enforcing Sentinel policy.",
      );
    const providerStarts =
      policy &&
      authority &&
      (providerAdmission || existing?.providerStartAuthority)
        ? new ConversationProviderStarts(
            relay?.owner ?? { routeId },
            policy,
            authority,
            journal,
            scope,
            startup?.cwd ?? "",
            configuredQuotaMaxAge(policy) ?? 120,
            pairedProviderStartup || pairedResume,
          )
        : undefined;
    if (
      reconcileRevokedCapture &&
      !(
        capturedProviderStartup &&
        providerStarts &&
        existing?.providerStartAuthority === authority
      )
    )
      throw new ConversationError(
        "authority_revoked",
        "Recover the original captured start under its Sentinel authority.",
      );
    const lookup = async () =>
      relay
        ? receipt.parse(
            await relay.request(
              "lookup",
              { operationId: request.operationId },
              false,
            ),
          )
        : exchange.receive("lookup", request.operationId);
    let observed: z.infer<typeof receipt> | undefined;
    let lookupFailure: unknown;
    let retryProvider = false;
    let retryTurn = false;
    if (
      existing &&
      startup &&
      process.env.CONDUCTOR_SUITE_METERED_CHAT === "1" &&
      existing.kind === "suite-chat" &&
      existing.policyDecisionId &&
      existing.conversationId &&
      existing.conversationId === startup.conversationId &&
      !existing.ownerAttemptId &&
      (existing.status === "pending" || existing.status === "uncertain")
    ) {
      try {
        observed = await lookup();
      } catch (error) {
        if (!(error instanceof ManagerHostError && error.code === "not_found"))
          throw error;
        // The Suite owner writes its intent before touching the worker. Only
        // an absent intent allows a retry of the original funded handoff.
        retryTurn = true;
      }
    }
    if (
      existing &&
      providerAdmission &&
      providerStarts &&
      !existing.ownerAttemptId &&
      (existing.status === "pending" || existing.status === "uncertain")
    ) {
      try {
        observed = await lookup();
      } catch (error) {
        if (error instanceof ManagerHostError && error.code === "not_found") {
          retryProvider = true;
          if (
            relay &&
            capturedProviderStartup &&
            (startup?.projectSelector || reconcileRevokedCapture)
          ) {
            const proof = await providerStarts.pendingCapturedProof(
              existing,
              startup?.projectSelector ? startup.projectId : undefined,
            );
            if (proof) {
              // Lookup alone cannot rule out a delayed owner handoff. Have the
              // owner claim the exact key before reporting a revoked start.
              try {
                const sealed = receipt.nullable().safeParse(
                  await relay.request(
                    reconcileRevokedCapture
                      ? "seal_revoked_captured_start"
                      : "seal_revoked_project_start",
                    {
                      operationId: existing.ownerOperationId,
                      expectedStartRoute: proof,
                    },
                    true,
                  ),
                );
                if (!sealed.success)
                  throw new ManagerHostError(
                    "host_unavailable",
                    "The Suite owner did not return a valid project startup receipt.",
                    true,
                  );
                if (sealed.data) {
                  observed = sealed.data;
                  retryProvider = false;
                }
              } catch (error) {
                if (!(error instanceof ManagerHostError) || !error.uncertain)
                  throw error;
                return journal.finish(existing, {
                  status: "uncertain",
                  error: { code: error.code, message: error.message },
                });
              }
            }
          }
        }
        if (!observed) lookupFailure = error;
      }
    }
    if (reconcileRevokedCapture && retryProvider)
      throw new ConversationError(
        "authority_revoked",
        "The revoked Suite capture has no reserved start to reconcile.",
      );
    const admission =
      !reconcileRevokedCapture &&
      (!existing || retryProvider || retryTurn) &&
      relay &&
      startup &&
      request.intent
        ? await authorizeStartup(
            {
              operationId: request.operationId,
              intent: request.intent,
              startup,
            },
            relay.owner,
            journal,
            scope,
            policy,
            providerAdmission ? providerStarts : undefined,
            retryTurn ? undefined : existing,
          )
        : {};
    if (admission.blocked) return admission.blocked;
    if (
      retryTurn &&
      (!admission.expectedNativeThread ||
        admission.decisionId !== existing?.policyDecisionId)
    )
      throw new ConversationError(
        "conflict",
        "Recover the original metered chat reservation.",
      );
    const providerStart = admission.providerStart;
    const resources =
      startup?.managedResources ?? startup?.inheritedResources?.selected;
    const capturedResourceKind =
      startup?.inheritedResources &&
      (startup.kind === "conversation" || startup.kind === "delegation")
        ? startup.kind
        : undefined;
    const binding =
      startup && resources && authority && admission.decisionId
        ? launchResourceBinding(authority, startup.provider, resources)
        : undefined;
    const captureBinding =
      startup?.delegableResources && authority && admission.decisionId
        ? launchResourceBinding(
            authority,
            startup.provider,
            startup.delegableResources,
          )
        : undefined;
    if (
      retryProvider &&
      (existing?.launch?.capturedResourceKind !== capturedResourceKind ||
        existing?.launch?.runtimeResourceBinding !== binding ||
        existing?.launch?.capturedResourceBinding !== captureBinding)
    )
      throw new ConversationError(
        "resource_changed",
        "Retry with the original managed Chat resources.",
      );
    const guardedLaunch =
      admission.expectedCapturedWorkerMode ||
      admission.expectedCodexAccess ||
      admission.expectedMaxBackgroundAgents !== undefined;
    const claim = {
      operationId: request.operationId,
      ownerOperationId: request.operationId,
      kind:
        terminalStartup && providerStart
          ? ("native-start" as const)
          : resumeStartup && (providerStart || guardedLaunch)
            ? ("resume" as const)
            : ("suite-chat" as const),
      digest: request.intent ?? "",
      status: "pending" as const,
      scope,
      routeId,
      policyDecisionId: admission.decisionId,
      suiteAdmission: admission.suiteAdmission,
      ...(binding && { resourceSnapshotRef: resources?.snapshot_digest }),
      ...((guardedLaunch ||
        binding ||
        (providerStart && startup?.kind === "terminal_delegation")) &&
        startup &&
        startup.kind !== "resume" && {
          launch: {
            ...(providerStart &&
              startup.kind === "terminal_delegation" && {
                terminalTask: true as const,
              }),
            ...(binding && { runtimeResourceBinding: binding }),
            ...(binding &&
              pairedProviderStartup &&
              startup.device && { pairedResourceDevice: hash(startup.device) }),
            ...(capturedResourceKind && { capturedResourceKind }),
            ...(captureBinding && { capturedResourceBinding: captureBinding }),
            provider: startup.provider,
            environmentId: startup.environmentId,
            cwd: startup.cwd,
            permissionMode: admission.expectedCodexAccess,
            capturedWorkerMode: admission.expectedCapturedWorkerMode,
            maxBackgroundAgents: admission.expectedMaxBackgroundAgents,
            ...(startup.agentCapture && {
              capturedScope: startup.agentCapture,
            }),
            ...(startup.codexAccess?.role === "chat" &&
              startup.codexAccess.capturedScope && {
                capturedScope: startup.codexAccess.capturedScope,
              }),
          },
        }),
      ...((admission.expectedNativeThread ||
        (resumeStartup && (providerStart || guardedLaunch))) && {
        conversationId: startup?.conversationId,
      }),
      ...(forkStartup &&
        (providerStart || guardedLaunch) && {
          parentConversationId: startup.conversationId,
        }),
      providerStartAuthority: providerStart ? authority : undefined,
    };
    const proof =
      providerStart && authority
        ? {
            authority,
            digest: providerStart.binding.proof_digest,
            proof: JSON.stringify(providerStart.executable),
          }
        : undefined;
    const { entry, created } = existing
      ? {
          entry:
            proof && admission.decisionId
              ? journal.recordDispatchDecision(
                  existing,
                  admission.decisionId,
                  proof,
                )
              : existing,
          created: false,
        }
      : proof
        ? journal.claimProviderStart(claim, proof.digest, proof.proof)
        : journal.claim(claim);
    if (entry.routeId !== routeId)
      throw new ConversationError(
        "owner_changed",
        "Use the original Suite execution owner for this chat.",
      );
    if (request.intent && request.intent !== entry.digest)
      throw new ConversationError(
        "conflict",
        "The operation key already names a different request.",
      );
    // A concurrent caller may have won the journal claim during admission.
    if (!existing && !created) await verifyPrincipal(entry);
    if (entry.status === "failed" && !entry.ownerAttemptId)
      return (await providerStarts?.report(entry)) ?? entry;

    let submit =
      !reconcileRevokedCapture &&
      (created ||
        retryTurn ||
        !!(
          retryProvider &&
          providerStart &&
          !entry.ownerAttemptId &&
          (entry.status === "pending" || entry.status === "uncertain")
        ));
    if (submit && providerStart && providerStarts) {
      const reserved = await providerStarts.reserveWithDetails(
        entry,
        providerStart,
      );
      if (reserved.state === "waiting") {
        const error = {
          code: "provider_start_waiting",
          message: providerStartWaitMessage(reserved),
        };
        journal.finish(entry, { status: "pending", error });
        return {
          status: "policy_blocked",
          error,
          decisionId: entry.policyDecisionId,
          authority,
          approval: admission.providerApproval,
        };
      }
      submit = reserved.state === "reserved";
    }

    if (submit) await admission.checkDataRoute?.();
    let outcome: z.infer<typeof receipt>;
    try {
      if (!submit && lookupFailure && !(retryProvider && providerStart))
        throw lookupFailure;
      outcome = !submit
        ? (observed ?? (await lookup()))
        : relay
          ? receipt.parse(
              await relay.request(
                "dispatch",
                {
                  operationId: entry.ownerOperationId,
                  ...(providerStart && !forkStartup && !resumeStartup
                    ? { expectedStartRoute: providerStart.executable }
                    : {}),
                  ...(admission.expectedMaxBackgroundAgents !== undefined && {
                    expectedMaxBackgroundAgents:
                      admission.expectedMaxBackgroundAgents,
                  }),
                  ...(admission.expectedResourceSelection && {
                    expectedResourceSelection:
                      admission.expectedResourceSelection,
                  }),
                  ...(admission.expectedTerminalParentDecisionId && {
                    expectedTerminalParentDecisionId:
                      admission.expectedTerminalParentDecisionId,
                  }),
                  ...(startup?.taskTools && {
                    taskToolReview: {
                      authority,
                      assignmentDecisionId: entry.policyDecisionId,
                      taskTools: startup.taskTools,
                    },
                  }),
                  ...(admission.expectedWorkerMcpDigest && {
                    expectedWorkerMcpDigest: admission.expectedWorkerMcpDigest,
                  }),
                  ...(admission.expectedCapturedWorkerMode && {
                    expectedCapturedWorkerMode:
                      admission.expectedCapturedWorkerMode,
                  }),
                  ...(admission.expectedCodexAccess && {
                    expectedCodexAccess: admission.expectedCodexAccess,
                  }),
                  ...(admission.expectedNativeThread && {
                    expectedNativeThread: admission.expectedNativeThread,
                  }),
                  ...(admission.expectedTurnPayer && {
                    expectedTurnPayer: admission.expectedTurnPayer,
                  }),
                  ...(admission.expectedBackgroundStop && {
                    expectedBackgroundStop: admission.expectedBackgroundStop,
                    ...(startup?.source === "suite_chat_paired" && {
                      backgroundDecisionId: entry.policyDecisionId,
                    }),
                  }),
                  ...(admission.expectedTerminalControl && {
                    expectedTerminalControl: admission.expectedTerminalControl,
                  }),
                  ...(admission.expectedToolFingerprint && {
                    expectedToolFingerprint: admission.expectedToolFingerprint,
                  }),
                  ...(admission.expectedLaunchSettings && {
                    expectedLaunchSettings: admission.expectedLaunchSettings,
                  }),
                  ...(admission.expectedQuota
                    ? { expectedQuota: admission.expectedQuota }
                    : {}),
                  ...(admission.expectedModel
                    ? { expectedModel: admission.expectedModel }
                    : {}),
                  ...(admission.requestWait && {
                    requestWait: admission.requestWait,
                  }),
                  ...(admission.expectedMcpInventory
                    ? { expectedMcpInventory: admission.expectedMcpInventory }
                    : {}),
                  ...(admission.expectedWorkerSnapshot && {
                    expectedWorkerSnapshot: admission.expectedWorkerSnapshot,
                  }),
                  ...(admission.expectedEffect
                    ? { expectedEffect: admission.expectedEffect }
                    : {}),
                  ...(admission.expectedSetting
                    ? { expectedSetting: admission.expectedSetting }
                    : {}),
                  ...(admission.expectedResponse
                    ? { expectedResponse: admission.expectedResponse }
                    : {}),
                },
                true,
              ),
            )
          : await exchange.receive("dispatch", entry.ownerOperationId);
    } catch (error) {
      const failure =
        error instanceof z.ZodError
          ? new ManagerHostError(
              "host_unavailable",
              "The Suite owner did not return a valid receipt.",
              submit,
            )
          : error;
      if (!(failure instanceof ManagerHostError)) throw failure;
      if (!submit && !["not_found", "host_unavailable"].includes(failure.code))
        throw failure;
      if (
        !submit &&
        failure.code === "not_found" &&
        entry.status === "pending" &&
        entry.error?.code === "provider_start_waiting"
      )
        return entry;
      const confirmedFailure =
        submit && !entry.providerStartAuthority && !failure.uncertain;
      return journal.finish(entry, {
        status: confirmedFailure ? "failed" : "uncertain",
        error: { code: failure.code, message: failure.message },
      });
    }
    const started = outcome.provider_start_execution ?? outcome.conversation_id;
    const resourceKind = entry.launch?.capturedResourceKind;
    const execution =
      resourceKind === "delegation"
        ? outcome.resource_execution
        : outcome.conversation_id;
    if (
      outcome.operation_id !== entry.ownerOperationId ||
      (entry.ownerAttemptId &&
        entry.ownerAttemptId !== outcome.child_operation_id) ||
      (entry.kind === "native-start" &&
        (outcome.conversation_id !== undefined ||
          (outcome.status === "completed"
            ? entry.launch?.terminalTask
              ? !outcome.provider_start_execution ||
                outcome.provider_start_execution === outcome.child_operation_id
              : outcome.provider_start_execution !== outcome.child_operation_id
            : outcome.provider_start_execution !== undefined) ||
          (outcome.provider_start &&
            outcome.status !== "failed" &&
            outcome.status !== "unsupported"))) ||
      (entry.launch?.pairedResourceDevice &&
        outcome.status === "completed" &&
        (!outcome.conversation_id ||
          outcome.resource_snapshot_ref !== entry.resourceSnapshotRef)) ||
      (resourceKind &&
        outcome.status === "completed" &&
        (!execution ||
          outcome.resource_snapshot_ref !== entry.resourceSnapshotRef ||
          (started && started !== execution) ||
          (resourceKind === "delegation" &&
            (outcome.conversation_id ||
              execution === outcome.child_operation_id)))) ||
      (entry.launch?.runtimeResourceBinding &&
        resourceKind !== "delegation" &&
        (outcome.provider_start_execution !== undefined ||
          (outcome.status === "completed" &&
            outcome.conversation_id !== outcome.child_operation_id))) ||
      ((entry.providerStartAuthority ||
        entry.kind === "resume" ||
        entry.parentConversationId) &&
        ((entry.kind === "resume" &&
          (!entry.conversationId ||
            outcome.resume_target_id !== entry.conversationId ||
            outcome.child_operation_id === entry.conversationId ||
            outcome.provider_start_execution !== undefined ||
            (outcome.status === "completed"
              ? outcome.conversation_id !== entry.conversationId
              : outcome.conversation_id !== undefined) ||
            (outcome.provider_start &&
              outcome.status !== "failed" &&
              outcome.status !== "unsupported"))) ||
          (entry.parentConversationId &&
            (outcome.fork_parent_id !== entry.parentConversationId ||
              outcome.child_operation_id === entry.parentConversationId ||
              outcome.provider_start_execution !== undefined ||
              (outcome.status !== "completed" &&
                outcome.conversation_id !== undefined) ||
              (outcome.provider_start &&
                outcome.status !== "failed" &&
                outcome.status !== "unsupported"))) ||
          (entry.conversationId &&
            started &&
            entry.conversationId !== started) ||
          (outcome.provider_start_execution &&
            (outcome.conversation_id || outcome.provider_start)) ||
          (outcome.status === "completed" &&
            entry.kind !== "resume" &&
            !outcome.provider_start_execution &&
            outcome.conversation_id !== outcome.child_operation_id)))
    )
      throw new ConversationError(
        "receipt_mismatch",
        "The owner receipt does not match this operation.",
      );
    const completed = journal.finish(entry, {
      status: outcome.status,
      ownerAttemptId: outcome.child_operation_id,
      ...(entry.kind === "native-start"
        ? { executionId: started ?? entry.executionId }
        : resourceKind && outcome.status === "completed"
          ? { conversationId: execution }
          : entry.providerStartAuthority
            ? { conversationId: started ?? entry.conversationId }
            : {}),
      ...(entry.conversationId &&
        outcome.turn_id && { turnId: outcome.turn_id }),
      error: outcome.error ?? null,
      ...(entry.providerStartAuthority
        ? {
            providerStartUnsubmitted:
              (outcome.status === "failed" ||
                outcome.status === "unsupported") &&
              outcome.provider_start === "unsubmitted",
          }
        : {}),
    });
    return (await providerStarts?.report(completed)) ?? completed;
  } finally {
    relay?.close?.();
    journal.close();
  }
}
