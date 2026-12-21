import {
  createHash,
  createHmac,
  randomBytes,
  randomUUID,
  timingSafeEqual,
} from "node:crypto";
import { constants } from "node:fs";
import { open, realpath, stat } from "node:fs/promises";
import { createConnection, Socket } from "node:net";
import { basename, dirname, isAbsolute, join, resolve } from "node:path";
import { createInterface } from "node:readline";
import type {
  ConversationSteering,
  DelegatedTurnSpend,
} from "@conductor/operations/sentinel";
import { verifyWindowsPrivateFiles } from "@conductor/operations/windows-access";
import { z } from "zod";

const protocol = "orchestration-mcp/host-1";
const maxFrame = 1024 * 1024;
const descriptorSchema = z.object({
  protocol: z.literal(protocol),
  socket: z.string().min(1),
  token: z.string().min(1),
});
const peerAuthHex = z.string().regex(/^[0-9a-f]{64}$/);
const loopbackSchema = z.strictObject({
  schema: z.literal("aixand.local/2"),
  port: z.number().int().min(1024).max(65535),
  token: peerAuthHex,
});
const serverProof = z.strictObject({ nonce: peerAuthHex, proof: peerAuthHex });
type HostDescriptor = z.infer<typeof descriptorSchema> & {
  loopback?: z.infer<typeof loopbackSchema>;
};
const replySchema = z.union([
  z.strictObject({ result: z.json() }),
  z.strictObject({
    error: z.object({
      code: z.string(),
      message: z.string(),
      uncertain: z.boolean().optional(),
    }),
  }),
]);
const receiptSchema = z.object({
  operation_id: z.string(),
  child_operation_id: z.string(),
  target_id: z.string().optional(),
  tool: z.string().optional(),
  status: z.enum(["completed", "uncertain", "failed", "unsupported"]),
  result: z.json().optional(),
  error: z.object({ code: z.string(), message: z.string() }).optional(),
  provider_start: z.literal("unsubmitted").optional(),
  capture_refusal: z
    .string()
    .regex(/^sha256:[0-9a-f]{64}$/u)
    .optional(),
  provider_start_execution: z.string().min(1).max(256).optional(),
});
const inspectionSchema = z.object({
  operation: receiptSchema,
  sdk_evidence: z.json().optional(),
});

export type Provider = "codex" | "opencode";

export const backgroundAgentLimit = z.int().min(0).max(200);
export const codexPermissionMode = z.enum([
  "read-only",
  "workspace-write",
  "workspace-auto",
  "full-access",
]);
export type CodexPermissionMode = z.infer<typeof codexPermissionMode>;

function managedSettings(input: {
  model?: string;
  disableGoals?: true;
  maxBackgroundAgents?: number;
  maxBackgroundProcesses?: number;
  permissionMode?: CodexPermissionMode;
}) {
  const mode = input.permissionMode;
  const hasLimit = input.maxBackgroundAgents !== undefined;
  const settings = {
    ...(input.disableGoals && { disable_goals: true }),
    ...(input.model && { model: input.model }),
    ...(input.maxBackgroundProcesses !== undefined && {
      max_background_processes: backgroundAgentLimit.parse(
        input.maxBackgroundProcesses,
      ),
    }),
    ...(hasLimit && {
      max_background_agents: backgroundAgentLimit.parse(
        input.maxBackgroundAgents,
      ),
    }),
  };
  if (!mode)
    return input.model || hasLimit || input.disableGoals ? settings : undefined;
  return {
    ...settings,
    require_codex_access: mode,
    access: {
      sandbox:
        mode === "full-access"
          ? "danger-full-access"
          : mode === "read-only"
            ? "read-only"
            : "workspace-write",
      approvalPolicy:
        mode === "full-access" || mode === "workspace-auto"
          ? "never"
          : "on-request",
    },
  };
}
const codexStartRoute = z.strictObject({
  schema_version: z.literal(1),
  operation_id: z.string().min(1),
  provider: z.literal("codex"),
  adapter: z.literal("native-codex"),
  environment_id: z.string().min(1),
  project_id: z.string().min(1).optional(),
  cwd: z.string().min(1),
  route_key: z.string().regex(/^native-codex:[a-f0-9]{64}$/u),
  quota_evidence: z.strictObject({
    fingerprint: z.string().regex(/^[a-f0-9]{64}$/u),
    max_age_seconds: z.int().min(1).max(3600),
  }),
  codex_server_mode: z.enum(["separate", "shared"]),
  model: z.string().min(1).optional(),
});
export const delegatedProviderStartRoute = z.discriminatedUnion("provider", [
  codexStartRoute,
  codexStartRoute.extend({
    provider: z.literal("opencode"),
    adapter: z.literal("opencode-native"),
    route_key: z.string().regex(/^native-openrouter:[a-f0-9]{64}$/u),
    model: z.string().min(1),
    project_id: z.never().optional(),
    codex_server_mode: z.literal("separate"),
  }),
]);
export type DelegatedProviderStartRoute = z.infer<
  typeof delegatedProviderStartRoute
>;
export type OwnerReceipt = z.infer<typeof receiptSchema>;
export type OwnerInspection = z.infer<typeof inspectionSchema>;
export type JsonValue = z.infer<ReturnType<typeof z.json>>;
export const backgroundStopTarget = z.strictObject({
  conversation_id: z.string().min(1).max(256),
  process_id: z.string().regex(/^[A-Za-z0-9][A-Za-z0-9_.:-]{0,255}$/u),
  process_revision: z.string().regex(/^sha256:[a-f0-9]{64}$/u),
  conversation_reference_digest: z.string().regex(/^sha256:[a-f0-9]{64}$/u),
  tool_fingerprint: z.string().regex(/^[a-f0-9]{64}$/u),
  provider: z.enum(["codex", "opencode"]),
  environment_id: z.string().min(1).max(256),
  cwd: z.string().min(1).max(4096),
});
export type BackgroundStopTarget = z.infer<typeof backgroundStopTarget>;
export type BackgroundDescendant = { kind: "agent" | "process"; id: string };
type ConversationQueueGrant = {
  decision_id: string;
  max_pending: number;
  expires_at: string;
  require_quota: boolean;
};

type ExpectedCodexAccess = {
  mode?: CodexPermissionMode;
  max_background_agents?: number;
  max_background_processes?: number;
  environment_id: string;
  cwd: string;
};

export type ConversationControl =
  | {
      action: "resume";
      expectedResume?: QuotaEvidence;
      expectedCodexAccess?: ExpectedCodexAccess;
    }
  | {
      action: "fork";
      expectedFork?: QuotaEvidence;
      expectedMcpInventory?: string;
      expectedResourceSnapshot?: string;
      expectedCodexAccess?: ExpectedCodexAccess;
    }
  | { action: "close" }
  | { action: "interrupt"; turnId: string }
  | {
      action: "command";
      commandName: string;
      arguments?: string;
      expectedModel?: string;
      expectedQuota?: QuotaEvidence;
      expectedMcpSnapshot?: string;
      expectedMcpInventory?: string;
      requestWait?: { seconds: number; decision_id: string };
      expectedNativeThread?: string;
      expectedTurnPayer?: ConversationTurnPayer;
      expectedDelegatedSpend?: DelegatedTurnSpend;
    }
  | {
      action: "steer";
      turnId: string;
      text: string;
      expectedModel?: string;
      expectedSteering?: ConversationSteering;
      expectedQuota?: QuotaEvidence;
      expectedNativeThread?: string;
      expectedTurnPayer?: ConversationTurnPayer;
      expectedDelegatedSpend?: DelegatedTurnSpend;
    }
  | {
      action: "queue";
      turnId: string;
      text: string;
      mode: "after_turn" | "next_tool_completion";
      admissionScope?: string;
      requiredTurnEvidence?:
        | "mcp_inventory"
        | "mcp_inventory_and_quota"
        | "data_route"
        | "launch_grant";
      queuePolicy?: ConversationQueueGrant;
    }
  | {
      action: "answer";
      expectedResponse?: Record<string, JsonValue>;
      requestId: string;
      response: { [key: string]: JsonValue };
    };

export type NativeLaunchTarget = {
  provider: string;
  profile: string;
  environmentId: string;
  cwd: string;
  model?: string;
  args?: string[];
};

export type QuotaEvidence = {
  fingerprint: string;
  max_age_seconds: number;
};
type PeerFollowupBinding = {
  kind: "peer_message";
  sender_assignment_id: string;
  sender_attempt_id: string;
  sender_conversation_id: string;
  recipient_assignment_id: string;
  recipient_attempt_id: string;
};
type ParentFollowupBinding = {
  kind: "parent_notification";
  assignment_id: string;
  attempt_id: string;
  carrier_message_id: number;
  outcome: "completed" | "failed";
};
export type GuardedFollowupBinding =
  | PeerFollowupBinding
  | ParentFollowupBinding;
export type GuardedFollowupSource =
  | (PeerFollowupBinding & { sender_state: string; recipient_state: string })
  | ParentFollowupBinding;
export type NativeQuotaEvidence = QuotaEvidence;
const launchDigest = z.string().regex(/^[0-9a-f]{64}$/u);
export const nativeLaunchSettingsSchema = z.strictObject({
  arguments: launchDigest,
  environment: launchDigest,
  launch: launchDigest,
});
export type NativeLaunchSettings = z.infer<typeof nativeLaunchSettingsSchema>;
export type NativeInventoryTool =
  | "inspect_terminal_execution"
  | "read_terminal_output"
  | "start_terminal_execution"
  | "stop_terminal_execution";

export type ConversationLaunchTarget = {
  provider: Provider;
  environmentId: string;
  cwd: string;
  model?: string;
  ownerContext?: string;
  codexServerMode?: "separate" | "shared";
};

export type ConversationTurnPayer = {
  payer_owner_id: string;
  scope: string;
  native_thread_id: string;
  payer_revision: number;
};

export type SharedProcessProof = {
  epoch: string;
  generation: number;
  workers: { connection_id: string; native_thread_ids: string[] }[];
};
export type SharedProcessMember = {
  conversation_id: string;
  native_thread_id: string;
  scope?: string;
  project_id?: string;
};
export type SharedProcessControl = {
  conversation_id: string;
  operation_id: string;
  expected_roster: SharedProcessProof;
  expected_conversations: SharedProcessMember[];
  policy_grant: {
    scope: string;
    route: string;
    impact_digest: string;
    decisions: { conversation_id: string; decision_id: string }[];
  };
};
export type SharedProcessReload = SharedProcessControl;
export type SharedProcessRestartContinuation = {
  conversation_id: string;
  operation_id: string;
  expected_impact_digest: string;
};
export type NamedMcpReconnect = {
  conversation_id: string;
  server_name: string;
  operation_id: string;
  policy_grant: SharedProcessControl["policy_grant"];
};

export interface ConversationOwner {
  inspectNamedMcpReconnect?(
    conversationId: string,
    serverName: string,
  ): Promise<JsonValue>;
  reconnectNamedMcpServer?(request: NamedMcpReconnect): Promise<OwnerReceipt>;
  inspectSharedProcess?(conversationId: string): Promise<JsonValue>;
  reloadSharedProcess?(request: SharedProcessReload): Promise<OwnerReceipt>;
  stopSharedProcess?(request: SharedProcessControl): Promise<OwnerReceipt>;
  restartSharedProcess?(request: SharedProcessControl): Promise<OwnerReceipt>;
  continueSharedProcessRestart?(
    request: SharedProcessRestartContinuation,
  ): Promise<OwnerReceipt>;
  readonly routeId: string;
  listTargets(provider: Provider): Promise<JsonValue>;
  cachedBudgets?(input: {
    provider: string;
    cwd: string;
    model?: string;
  }): Promise<JsonValue>;
  inspectNativeLaunchSettings?(input: NativeLaunchTarget): Promise<JsonValue>;
  inspectNativeLaunchQuota?(
    input: NativeLaunchTarget & { maxAge: number },
  ): Promise<JsonValue>;
  inspectConversationLaunchResources?(input: {
    cwd: string;
    resources: JsonValue;
  }): Promise<JsonValue>;
  inspectConversationLaunchQuota?(
    input: ConversationLaunchTarget & { maxAge: number },
  ): Promise<JsonValue>;
  prepareConversationStartRoute?(
    input: ConversationLaunchTarget & {
      operationId: string;
      maxAge: number;
      delegated?: boolean;
      projectId?: string;
    },
  ): Promise<DelegatedProviderStartRoute>;
  inspectConversationResponse?(
    conversationId: string,
    requestId: string,
    response: Record<string, JsonValue>,
  ): Promise<JsonValue>;
  inspectConversationTurnModel?(conversationId: string): Promise<JsonValue>;
  inspectConversationMcpReadiness?(conversationId: string): Promise<JsonValue>;
  inspectConversationMcpTurnInventory?(
    conversationId: string,
  ): Promise<JsonValue>;
  inspectConversationCommandEffect?(
    conversationId: string,
    name: string,
    args: string,
  ): Promise<JsonValue>;
  inspectConversationTurnQuota?(
    conversationId: string,
    maxAge: number,
  ): Promise<JsonValue>;
  inspectConversationResumeQuota?(
    conversationId: string,
    maxAge: number,
    includeProviderRoute?: boolean,
  ): Promise<JsonValue>;
  inspectConversationForkQuota?(
    conversationId: string,
    maxAge: number,
  ): Promise<JsonValue>;
  start(
    input: ConversationLaunchTarget & {
      operationId: string;
      maxBackgroundAgents?: number;
      maxBackgroundProcesses?: number;
      permissionMode?: CodexPermissionMode;
      title?: string;
      resources?: JsonValue;
      expectedResourceSnapshot?: string;
      concurrent?: boolean;
      expectedQuota?: QuotaEvidence;
      expectedStartRoute?: DelegatedProviderStartRoute;
    },
  ): Promise<OwnerReceipt>;
  cancelPendingConversationStart?(
    input: Parameters<ConversationOwner["start"]>[0] & {
      expectedStartRoute: DelegatedProviderStartRoute;
    },
  ): Promise<OwnerReceipt>;
  send(input: {
    operationId: string;
    conversationId: string;
    text: string;
    expectedModel?: string;
    expectedQuota?: QuotaEvidence;
    expectedMcpSnapshot?: string;
    expectedMcpInventory?: string;
    requestWait?: { seconds: number; decision_id: string };
    expectedNativeThread?: string;
    expectedTurnPayer?: ConversationTurnPayer;
    expectedDelegatedSpend?: DelegatedTurnSpend;
  }): Promise<OwnerReceipt>;
  lookup(
    operationId: string,
    operation?: { kind: string; conversationId: string | null },
  ): Promise<OwnerInspection>;
  capabilities(conversationId: string): Promise<JsonValue>;
  delivery(conversationId: string, queueId: string): Promise<JsonValue>;
  inspectQueueAdmission?(
    conversationId: string,
    queueId: string,
  ): Promise<JsonValue>;
  dispatchQueue?(input: {
    conversationId: string;
    queueId: string;
    operationId: string;
    expectedRevision: number;
    admissionScope: string;
    expectedModel?: string;
    expectedQuota?: QuotaEvidence;
    expectedMcpSnapshot?: string;
    expectedMcpInventory?: string;
    requestWait?: { seconds: number; decision_id: string };
    toolCompletion?: { turn_id: string; tools_digest: string };
    policyDecisionId: string;
    followupSource?: GuardedFollowupSource;
    expectedNativeThread?: string;
    expectedTurnPayer?: ConversationTurnPayer;
    expectedSteering?: ConversationSteering;
    expectedDelegatedSpend?: DelegatedTurnSpend;
  }): Promise<OwnerReceipt>;
  control(
    conversationId: string,
    operationId: string,
    command: ConversationControl,
  ): Promise<OwnerReceipt>;
  startNative(
    input: NativeLaunchTarget & {
      operationId: string;
      concurrent?: boolean;
      quotaEvidence?: NativeQuotaEvidence;
      expectedStartRoute?: DelegatedProviderStartRoute;
      expectedLaunchSettings?: NativeLaunchSettings;
      expectedToolFingerprint?: string;
    },
  ): Promise<OwnerReceipt>;
  inspectNativeToolFingerprint?(tool: NativeInventoryTool): Promise<string>;
  inspectNative(
    executionId: string,
    expectedToolFingerprint?: string,
  ): Promise<JsonValue>;
  nativeOutput(
    executionId: string,
    fromOffset: number,
    maxBytes?: number,
    expectedToolFingerprint?: string,
  ): Promise<JsonValue>;
  stopNative(
    executionId: string,
    operationId: string,
    expectedToolFingerprint?: string,
  ): Promise<OwnerReceipt>;
  inspect(conversationId: string): Promise<JsonValue>;
  events(conversationId: string, afterSequence: number): Promise<JsonValue>;
  history?(
    conversationId: string,
    cursor: number,
    limit: number,
    supervisionEvents?: boolean,
  ): Promise<JsonValue>;
  result(conversationId: string, turnId: string): Promise<JsonValue>;
  continuationUsage?(
    conversationId: string,
    turnId: string,
    baseline: string,
    queueId?: string,
  ): Promise<JsonValue>;
  inspectBackground?(
    conversationId: string,
    descendant?: BackgroundDescendant,
  ): Promise<JsonValue>;
  inspectBackgroundStopTarget?(
    conversationId: string,
    processId: string,
  ): Promise<BackgroundStopTarget>;
  stopBackgroundProcess?(
    conversationId: string,
    processId: string,
    operationId: string,
    expected: BackgroundStopTarget,
    policyDecisionId?: string,
  ): Promise<OwnerReceipt>;
}

export type InheritanceSelection = {
  parent: string;
  snapshot: string;
  instructions: boolean;
  skills: string[];
};

export interface DelegationOwner {
  inspectConversationLaunchQuota?: ConversationOwner["inspectConversationLaunchQuota"];
  readonly routeId: string;
  delegateConversation(input: {
    requestWait?: { seconds: number; decision_id: string };
    inheritedResources?: InheritanceSelection & { selected: string };
    opencodeWorkerTools?: "report-only";
    fundedCapture?: {
      route_key: string;
      proof_digest: string;
      check_credits?: true;
      max_age_seconds?: number;
    };
    operationId: string;
    provider: Provider;
    environmentId: string;
    cwd: string;
    objective: string;
    model?: string;
    disableGoals?: true;
    maxBackgroundAgents?: number;
    permissionMode?: CodexPermissionMode;
    expectedQuota?: QuotaEvidence;
    title?: string;
    concurrent?: boolean;
    peerGroupId?: string;
    spendReservationId?: string;
    expectedStartRoute?: DelegatedProviderStartRoute;
    replacement?: {
      assignmentId: string;
      attemptId: string;
      conversationId: string;
      turnId: string;
      expectedControlRevision: string;
    };
  }): Promise<OwnerReceipt>;
  prepareDelegatedStartRoute?(input: {
    operationId: string;
    provider?: Provider;
    model?: string;
    environmentId: string;
    cwd: string;
    maxAgeSeconds: number;
  }): Promise<DelegatedProviderStartRoute>;
  lookupDelegation(
    operationId: string,
    signal?: AbortSignal,
  ): Promise<OwnerInspection>;
  inspectDelegation(
    assignmentId: string,
    signal?: AbortSignal,
  ): Promise<JsonValue>;
  inspectDelegationBinding?(input: {
    sourceOperationId: string;
    assignmentId: string;
    attemptId: string;
  }): Promise<JsonValue>;
  inspectDelegationCapture?(target: {
    operation_id: string;
    environment_id: string;
    cwd: string;
    model: string;
    max_age_seconds?: number;
  }): Promise<JsonValue>;
  inspectDelegationSpend?(input?: {
    sourceOperationId: string;
    reservationId: string;
    externalIndex?: number;
  }): Promise<JsonValue>;
  result?(conversationId: string, turnId: string): Promise<JsonValue>;
  cancelDelegation?(input: {
    operationId: string;
    assignmentId: string;
    attemptId: string;
    conversationId: string;
    turnId: string;
    expectedControlRevision?: string;
  }): Promise<OwnerReceipt>;
  enqueueParentNotification?(
    conversationId: string,
    text: string,
    operationId: string,
    signal?: AbortSignal,
  ): Promise<OwnerReceipt>;
  enqueueConversationFollowup?(
    conversationId: string,
    text: string,
    operationId: string,
    signal?: AbortSignal,
  ): Promise<OwnerReceipt>;
  enqueueGuardedFollowup?(
    conversationId: string,
    text: string,
    operationId: string,
    admissionScope: string,
    bindingDigest: string,
    signal?: AbortSignal,
    queuePolicy?: ConversationQueueGrant,
    requiredTurnEvidence?: "data_route",
  ): Promise<OwnerReceipt>;
  delivery?(
    conversationId: string,
    queueId: string,
    signal?: AbortSignal,
  ): Promise<JsonValue>;
  delegationEvents(
    assignmentId: string,
    afterSequence: number,
    limit: number,
  ): Promise<JsonValue>;
}

export class ManagerHostError extends Error {
  constructor(
    readonly code: string,
    message: string,
    readonly uncertain = false,
  ) {
    super(message);
    this.name = "ManagerHostError";
  }
}

async function readPrivateDescriptor(path: string, uid?: number) {
  const file = await open(
    path,
    constants.O_RDONLY |
      (constants.O_NOFOLLOW ?? 0) |
      (constants.O_NONBLOCK ?? 0),
  );
  try {
    const info = await file.stat();
    if (
      !info.isFile() ||
      (uid === undefined
        ? info.nlink !== 1
        : info.uid !== uid || !!(info.mode & 0o077))
    ) {
      throw new Error("Host descriptor is not private.");
    }
    const bytes = Buffer.alloc(4097);
    const { bytesRead } = await file.read(bytes, 0, bytes.length, 0);
    if (bytesRead === bytes.length)
      throw new Error("Host descriptor is too large.");
    return JSON.parse(bytes.subarray(0, bytesRead).toString("utf8"));
  } finally {
    await file.close();
  }
}

async function readDescriptor(path: string): Promise<HostDescriptor> {
  const uid = process.getuid?.();
  try {
    if (process.platform === "win32") {
      const directory = dirname(resolve(path));
      const filename = basename(path);
      verifyWindowsPrivateFiles(directory, [filename, "orchestration.sock"]);
      const descriptor = descriptorSchema.parse(
        await readPrivateDescriptor(join(directory, filename)),
      );
      const socket = join(directory, "orchestration.sock");
      if (
        !isAbsolute(descriptor.socket) ||
        resolve(descriptor.socket) !== socket
      )
        throw new Error("Socket is outside the host directory.");
      const loopback = loopbackSchema.parse(
        await readPrivateDescriptor(socket),
      );
      return { ...descriptor, socket, loopback };
    }
    const directory = await realpath(dirname(resolve(path)));
    const home = await stat(directory);
    if (
      uid === undefined ||
      !home.isDirectory() ||
      home.uid !== uid ||
      home.mode & 0o077
    ) {
      throw new Error("Host directory is not private.");
    }
    const descriptor = descriptorSchema.parse(
      await readPrivateDescriptor(join(directory, basename(path)), uid),
    );
    const socket = join(directory, "orchestration.sock");
    if (
      !isAbsolute(descriptor.socket) ||
      basename(descriptor.socket) !== "orchestration.sock" ||
      (await realpath(dirname(descriptor.socket))) !== directory
    ) {
      throw new Error("Socket is outside the host directory.");
    }
    return { ...descriptor, socket };
  } catch {
    throw new ManagerHostError(
      "host_descriptor",
      "Provide a private orchestration host connection.json in its state directory.",
    );
  }
}

type OwnerCall = (
  name: string,
  args: Record<string, unknown>,
  mutation?: boolean,
  signal?: AbortSignal,
  expectedToolFingerprint?: string,
) => Promise<JsonValue>;

export function delegationTaskPayload(
  input: Parameters<DelegationOwner["delegateConversation"]>[0],
  wait = input.requestWait?.seconds,
) {
  return {
    // The member decision ID is issued after hashing the assignment.
    ...(wait && { request_wait: { seconds: wait } }),
    provider: input.provider,
    environment_id: input.environmentId,
    cwd: input.cwd,
    instruction: input.objective,
    ...(input.fundedCapture && { funded_capture: input.fundedCapture }),
    ...(input.inheritedResources && {
      inherited_resources: input.inheritedResources,
    }),
    ...((input.model ||
      input.disableGoals ||
      input.permissionMode ||
      input.opencodeWorkerTools ||
      input.maxBackgroundAgents !== undefined) && {
      settings: {
        ...managedSettings(input),
        ...(input.opencodeWorkerTools && {
          require_opencode_tools: input.opencodeWorkerTools,
        }),
      },
    }),
    ...(input.expectedQuota && { expected_quota: input.expectedQuota }),
    title: input.title,
    concurrent: input.concurrent,
    peer_group_id: input.peerGroupId,
    expected_start_route: input.expectedStartRoute,
    ...(input.replacement
      ? {
          replacement: {
            task_id: input.replacement.assignmentId,
            attempt_id: input.replacement.attemptId,
            execution_id: input.replacement.conversationId,
            turn_id: input.replacement.turnId,
            expected_control_revision:
              input.replacement.expectedControlRevision,
          },
        }
      : {}),
  };
}

export class ManagerHost implements ConversationOwner, DelegationOwner {
  private constructor(
    readonly routeId: string,
    private readonly call: OwnerCall,
    readonly inspectNativeToolFingerprint?: (
      tool: NativeInventoryTool,
    ) => Promise<string>,
    private readonly sharedProcessCall?: OwnerCall,
    private readonly delegatedStartCall?: OwnerCall,
    private readonly conversationStartCall?: OwnerCall,
    private readonly backgroundStopCall?: OwnerCall,
    private readonly terminalStartCall?: OwnerCall,
    private readonly workReleaseCall?: OwnerCall,
  ) {}

  static async connect(
    path: string,
    timeoutMs = 175_000,
  ): Promise<ManagerHost> {
    z.number().int().positive().max(180_000).parse(timeoutMs);
    const descriptor = await readDescriptor(path);
    const routeId = createHash("sha256")
      .update(JSON.stringify([descriptor.socket, descriptor.token]))
      .digest("hex");
    const currentDescriptor = async () => {
      if (!descriptor.loopback) return descriptor;
      const current = await readDescriptor(path);
      if (
        current.socket !== descriptor.socket ||
        current.token !== descriptor.token
      )
        throw new ManagerHostError(
          "host_descriptor",
          "The selected orchestration host identity changed.",
        );
      return current;
    };
    return new ManagerHost(
      routeId,
      async (...args) =>
        socketCall(await currentDescriptor(), timeoutMs)(...args),
      async (tool) => {
        const read = socketCall(
          await currentDescriptor(),
          timeoutMs,
          "tools/fingerprint",
        );
        const result = z.strictObject({
          fingerprint: z.string().regex(/^[a-f0-9]{64}$/u),
        });
        return result.parse(await read(tool, {})).fingerprint;
      },
      async (...args) =>
        socketCall(
          await currentDescriptor(),
          timeoutMs,
          "owner/shared-process",
        )(...args),
      async (...args) =>
        socketCall(
          await currentDescriptor(),
          timeoutMs,
          "owner/delegated-start",
        )(...args),
      async (...args) =>
        socketCall(
          await currentDescriptor(),
          timeoutMs,
          "owner/conversation-start",
        )(...args),
      async (...args) =>
        socketCall(
          await currentDescriptor(),
          timeoutMs,
          "owner/background-stop",
        )(...args),
      async (...args) =>
        socketCall(
          await currentDescriptor(),
          timeoutMs,
          "owner/terminal-start",
        )(...args),
      async (...args) =>
        socketCall(
          await currentDescriptor(),
          timeoutMs,
          "owner/work-release",
        )(...args),
    );
  }

  async releaseWorkCheckout(address: {
    task_id: string;
    attempt_id: string;
    conversation_id: string;
    turn_id: string;
    cwd: string;
  }) {
    if (!this.workReleaseCall)
      throw new ManagerHostError(
        "unsupported",
        "Select the original delegation owner.",
      );
    z.strictObject({
      stopped: z.literal(true),
      task_id: z.literal(address.task_id),
      attempt_id: z.literal(address.attempt_id),
      conversation_id: z.literal(address.conversation_id),
      turn_id: z.literal(address.turn_id),
    }).parse(
      await this.workReleaseCall("release_work_checkout", address, true),
    );
  }

  static async toolNames(path: string, timeoutMs = 2_000) {
    const descriptor = await readDescriptor(path);
    const list = socketCall(descriptor, timeoutMs, "tools/list");
    return z
      .array(z.object({ name: z.string() }))
      .max(1024)
      .parse(await list("", {}))
      .map(({ name }) => name);
  }

  static embeddedOwner(
    owner: string,
    call: OwnerCall,
    conversationStart = false,
  ) {
    return new ManagerHost(
      `suite-embedded:${owner}`,
      call,
      undefined,
      undefined,
      undefined,
      conversationStart ? call : undefined,
      undefined,
      conversationStart ? call : undefined,
    );
  }

  static embedded(owner: string, fd: number, conversationStart = false) {
    const relay = new Socket({ fd, readable: true, writable: true });
    const reader = createInterface({ input: relay });
    const replies = reader[Symbol.asyncIterator]();
    let previous: Promise<void> = Promise.resolve();
    const send: OwnerCall = async (name, args, mutation = false) => {
      try {
        relay.write(`${JSON.stringify({ name, args })}\n`);
        const { done, value } = await replies.next();
        if (!done && Buffer.byteLength(value) <= maxFrame) {
          const reply = replySchema.parse(JSON.parse(value));
          if ("result" in reply) return reply.result;
          throw new ManagerHostError(
            reply.error.code,
            reply.error.message,
            reply.error.uncertain,
          );
        }
      } catch (error) {
        if (error instanceof ManagerHostError) throw error;
      }
      throw new ManagerHostError(
        "host_unavailable",
        "The embedded Suite owner did not confirm the reply.",
        mutation,
      );
    };
    const call: OwnerCall = (name, args, mutation) => {
      const reply = previous.then(() => send(name, args, mutation));
      previous = reply.then(
        () => undefined,
        () => undefined,
      );
      return reply;
    };
    return {
      owner: ManagerHost.embeddedOwner(owner, call, conversationStart),
      request: call,
      close() {
        reader.close();
        relay.destroy();
      },
    };
  }

  static embeddedDelegation(owner: string, fd: number | OwnerCall) {
    const relay =
      typeof fd === "number"
        ? ManagerHost.embedded(owner, fd)
        : {
            owner: ManagerHost.embeddedOwner(owner, fd),
            request: fd,
            close() {},
          };
    return {
      ...relay,
      owner: new ManagerHost(
        relay.owner.routeId,
        relay.request,
        undefined,
        undefined,
        relay.request,
      ),
    };
  }

  listTargets(provider: Provider) {
    return this.call("list_execution_agents", { provider });
  }

  cachedBudgets(input: { provider: string; cwd: string; model?: string }) {
    return this.call("list_budgets", { ...input, cached: true });
  }

  inspectNativeLaunchSettings(input: NativeLaunchTarget) {
    return this.call("inspect_terminal_launch_settings", {
      provider: input.provider,
      profile: input.profile,
      environment_id: input.environmentId,
      cwd: input.cwd,
      model: input.model,
      args: input.args,
    });
  }

  inspectNativeLaunchQuota(input: NativeLaunchTarget & { maxAge: number }) {
    return this.call("inspect_terminal_launch_quota", {
      provider: input.provider,
      profile: input.profile,
      environment_id: input.environmentId,
      cwd: input.cwd,
      model: input.model,
      args: input.args,
      max_age_seconds: input.maxAge,
    });
  }

  inspectConversationInheritance(input: {
    provider: string;
    environment_id: string;
    cwd: string;
    inherited_resources: InheritanceSelection;
  }) {
    return this.call("inspect_conversation_inheritance", input);
  }

  inspectConversationLaunchResources(input: {
    cwd: string;
    resources: JsonValue;
  }) {
    return this.call("inspect_conversation_launch_resources", input);
  }

  inspectConversationLaunchQuota(
    input: ConversationLaunchTarget & { maxAge: number },
  ) {
    return this.call("inspect_conversation_launch_quota", {
      provider: input.provider,
      environment_id: input.environmentId,
      cwd: input.cwd,
      model: input.model,
      owner_context: input.ownerContext,
      codex_server_mode: input.codexServerMode,
      max_age_seconds: input.maxAge,
    });
  }

  start(input: Parameters<ConversationOwner["start"]>[0]) {
    const args = this.conversationStartArguments(input);
    return input.expectedStartRoute
      ? this.dispatchVerifiedStart(
          this.conversationStartCall,
          "start_conversation",
          args,
          input.expectedStartRoute,
        )
      : this.mutate("start_conversation", args);
  }

  cancelPendingConversationStart(
    input: Parameters<
      NonNullable<ConversationOwner["cancelPendingConversationStart"]>
    >[0],
  ) {
    return this.dispatchVerifiedStart(
      this.conversationStartCall,
      "cancel_pending_conversation_start",
      this.conversationStartArguments(input),
      input.expectedStartRoute,
    );
  }

  private conversationStartArguments(
    input: Parameters<ConversationOwner["start"]>[0],
  ) {
    return {
      operation_id: input.operationId,
      provider: input.provider,
      environment_id: input.environmentId,
      cwd: input.cwd,
      title: input.title,
      settings: managedSettings(input),
      resources: input.resources,
      expected_resource_snapshot: input.expectedResourceSnapshot,
      concurrent: input.concurrent,
      owner_context: input.ownerContext,
      codex_server_mode: input.codexServerMode,
      expected_quota: input.expectedQuota,
    };
  }

  async prepareConversationStartRoute(
    input: Parameters<
      NonNullable<ConversationOwner["prepareConversationStartRoute"]>
    >[0],
  ) {
    if (!this.conversationStartCall)
      throw new ManagerHostError(
        "unsupported",
        "The owner cannot verify this conversation provider route.",
      );
    return delegatedProviderStartRoute.parse(
      await this.conversationStartCall(
        input.delegated
          ? "inspect_delegated_start_route"
          : "inspect_conversation_start_route",
        {
          operation_id: input.operationId,
          provider: input.provider,
          environment_id: input.environmentId,
          project_id: input.projectId,
          cwd: input.cwd,
          model: input.model,
          owner_context: input.ownerContext,
          codex_server_mode: input.codexServerMode,
          max_age_seconds: input.maxAge,
        },
      ),
    );
  }

  send(input: Parameters<ConversationOwner["send"]>[0]) {
    return this.mutate("send_conversation_message", {
      operation_id: input.operationId,
      conversation_id: input.conversationId,
      text: input.text,
      expected_model: input.expectedModel,
      expected_quota: input.expectedQuota,
      expected_mcp_snapshot: input.expectedMcpSnapshot,
      expected_mcp_inventory: input.expectedMcpInventory,
      request_wait: input.requestWait,
      expected_native_thread: input.expectedNativeThread,
      expected_turn_payer: input.expectedTurnPayer,
      expected_delegated_spend: input.expectedDelegatedSpend,
    });
  }

  inspectConversationTurnModel(conversationId: string) {
    return this.call("inspect_conversation_turn_model", {
      conversation_id: conversationId,
    });
  }

  inspectConversationMcpReadiness(conversationId: string) {
    return this.call("inspect_conversation_mcp_readiness", {
      conversation_id: conversationId,
    });
  }

  inspectConversationMcpTurnInventory(conversationId: string) {
    return this.call("inspect_conversation_mcp_turn_inventory", {
      conversation_id: conversationId,
    });
  }

  inspectConversationCommandEffect(
    conversationId: string,
    name: string,
    args: string,
  ) {
    return this.call("inspect_conversation_command_effect", {
      conversation_id: conversationId,
      name,
      arguments: args,
    });
  }

  inspectConversationSettingChange(
    conversationId: string,
    name: string,
    value: string | boolean,
  ) {
    return this.call("inspect_conversation_setting_change", {
      conversation_id: conversationId,
      name,
      value,
    });
  }

  inspectConversationResponse(
    conversationId: string,
    requestId: string,
    response: Record<string, JsonValue>,
  ) {
    return this.call("inspect_conversation_response", {
      conversation_id: conversationId,
      request_id: requestId,
      response,
    });
  }

  inspectConversationTurnQuota(conversationId: string, maxAge: number) {
    return this.call("inspect_conversation_turn_quota", {
      conversation_id: conversationId,
      max_age_seconds: maxAge,
    });
  }

  inspectConversationResumeQuota(
    conversationId: string,
    maxAge: number,
    includeProviderRoute = false,
  ) {
    return this.call("inspect_conversation_resume_quota", {
      conversation_id: conversationId,
      max_age_seconds: maxAge,
      ...(includeProviderRoute && { include_provider_route: true }),
    });
  }

  inspectConversationForkQuota(conversationId: string, maxAge: number) {
    return this.call("inspect_conversation_fork_quota", {
      conversation_id: conversationId,
      max_age_seconds: maxAge,
    });
  }

  delegateConversation(
    input: Parameters<DelegationOwner["delegateConversation"]>[0],
  ) {
    const args = {
      ...delegationTaskPayload(input),
      ...(input.requestWait && { request_wait: input.requestWait }),
      operation_id: input.operationId,
      spend_reservation_id: input.spendReservationId,
    };
    if (!input.expectedStartRoute)
      return this.mutate("delegate_conversation_task", args);
    return this.dispatchVerifiedStart(
      this.delegatedStartCall,
      "delegate_conversation_task",
      args,
      input.expectedStartRoute,
    );
  }

  async inspectSuiteDelegationAccess(input: {
    operationId: string;
    conversationId: string;
    previous?: {
      sourceOperationId: string;
      assignmentId: string;
      attemptId: string;
      conversationId: string;
      turnId: string;
    };
  }) {
    if (!this.routeId.startsWith("suite-embedded:") || !this.delegatedStartCall)
      throw new ManagerHostError(
        "unsupported",
        "Use the private Suite Chat delegation owner.",
      );
    const prior = input.previous;
    const args = {
      operation_id: input.operationId,
      conversation_id: input.conversationId,
      ...(prior && {
        previous: {
          source_operation_id: prior.sourceOperationId,
          task_id: prior.assignmentId,
          attempt_id: prior.attemptId,
        },
      }),
    };
    const result = z
      .strictObject({
        operation_id: z.literal(input.operationId),
        conversation_id: z.literal(input.conversationId),
        provider: z.literal("codex"),
        environment_id: z.string().min(1),
        cwd: z.string().refine(isAbsolute),
        parent_mode: codexPermissionMode,
        previous: z
          .strictObject({
            source_operation_id: z.string(),
            task_id: z.string(),
            attempt_id: z.string(),
            conversation_id: z.string(),
            turn_id: z.string(),
            environment_id: z.string().min(1),
            cwd: z.string().refine(isAbsolute),
            mode: codexPermissionMode,
          })
          .optional(),
      })
      .safeParse(
        await this.delegatedStartCall("inspect_suite_delegation_access", args),
      );
    const worker = result.data?.previous;
    if (
      !result.success ||
      (prior
        ? !worker ||
          worker.source_operation_id !== prior.sourceOperationId ||
          worker.task_id !== prior.assignmentId ||
          worker.attempt_id !== prior.attemptId ||
          worker.conversation_id !== prior.conversationId ||
          worker.turn_id !== prior.turnId
        : !!worker)
    )
      throw new ManagerHostError(
        "receipt_mismatch",
        "The Suite access proof belongs to a different assignment.",
      );
    const parent = {
      provider: result.data.provider,
      environmentId: result.data.environment_id,
      cwd: result.data.cwd,
    };
    const parentMode = result.data.parent_mode;
    const modes = codexPermissionMode.options;
    const ceiling =
      worker && modes.indexOf(worker.mode) < modes.indexOf(parentMode)
        ? worker.mode
        : parentMode;
    return {
      parent,
      parentMode,
      ceiling,
      previous: worker && {
        provider: parent.provider,
        environmentId: worker.environment_id,
        cwd: worker.cwd,
        mode: worker.mode,
      },
    };
  }

  async inspectDelegationParentTarget(input: {
    operationId: string;
    conversationId: string;
    forkParentId?: string;
  }) {
    const inspect =
      this.delegatedStartCall ??
      (this.routeId.startsWith("suite-embedded:")
        ? this.conversationStartCall
        : undefined);
    if (!inspect) return undefined;
    const args = {
      operation_id: input.operationId,
      conversation_id: input.conversationId,
      ...(input.forkParentId && { fork_parent_id: input.forkParentId }),
    };
    const result = z
      .strictObject({
        operation_id: z.literal(input.operationId),
        conversation_id: z.literal(input.conversationId),
        ...(input.forkParentId && {
          fork_parent_id: z.literal(input.forkParentId),
        }),
        provider: z.string().min(1),
        environment_id: z.string().min(1),
        cwd: z.string().refine(isAbsolute),
        parent_mode: codexPermissionMode.optional(),
        worker_mode: codexPermissionMode.optional(),
      })
      .safeParse(await inspect("inspect_delegation_parent_target", args));
    if (!result.success)
      throw new ManagerHostError(
        "receipt_mismatch",
        "The owner returned a different parent launch.",
      );
    return {
      provider: result.data.provider,
      environmentId: result.data.environment_id,
      cwd: result.data.cwd,
      ...(result.data.parent_mode && { parentMode: result.data.parent_mode }),
      ...(result.data.worker_mode && { workerMode: result.data.worker_mode }),
    };
  }

  async prepareDelegatedStartRoute(
    input: Parameters<
      NonNullable<DelegationOwner["prepareDelegatedStartRoute"]>
    >[0],
  ) {
    if (!this.delegatedStartCall)
      throw new ManagerHostError(
        "unsupported",
        "The owner does not verify delegated provider routes.",
      );
    return delegatedProviderStartRoute.parse(
      await this.delegatedStartCall("inspect_delegated_start_route", {
        operation_id: input.operationId,
        provider: input.provider ?? "codex",
        model: input.model,
        environment_id: input.environmentId,
        cwd: input.cwd,
        max_age_seconds: input.maxAgeSeconds,
        codex_server_mode: "separate",
      }),
    );
  }

  private async dispatchVerifiedStart(
    call: OwnerCall | undefined,
    name:
      | "start_conversation"
      | "start_terminal_execution"
      | "cancel_pending_conversation_start"
      | "delegate_conversation_task",
    args: Record<string, unknown>,
    route: DelegatedProviderStartRoute,
    fingerprint?: string,
  ) {
    if (!call)
      throw new ManagerHostError(
        "unsupported",
        "The owner does not verify this provider route.",
      );
    const raw = await call(
      name,
      { ...args, expected_start_route: route },
      true,
      undefined,
      fingerprint,
    );
    const parsed = receiptSchema.safeParse(raw);
    if (!parsed.success)
      throw new ManagerHostError(
        "invalid_receipt",
        "The host returned an invalid receipt.",
        true,
      );
    return parsed.data;
  }

  inspectDelegation(assignmentId: string, signal?: AbortSignal) {
    return this.call(
      "get_delegated_task",
      { task_id: assignmentId },
      false,
      signal,
    );
  }

  inspectDelegationBinding(
    input: Parameters<
      NonNullable<DelegationOwner["inspectDelegationBinding"]>
    >[0],
  ) {
    return this.call("inspect_delegated_task_binding", {
      source_operation_id: input.sourceOperationId,
      task_id: input.assignmentId,
      attempt_id: input.attemptId,
    });
  }

  inspectDelegationCapture(
    target: Parameters<
      NonNullable<DelegationOwner["inspectDelegationCapture"]>
    >[0],
  ) {
    return this.call("inspect_delegated_task_spend", {
      capture_target: target,
    });
  }

  inspectDelegationSpend(input?: {
    sourceOperationId: string;
    reservationId: string;
    externalIndex?: number;
  }) {
    return this.call(
      "inspect_delegated_task_spend",
      input
        ? {
            source_operation_id: input.sourceOperationId,
            reservation_id: input.reservationId,
            ...(input.externalIndex !== undefined && {
              external_index: input.externalIndex,
            }),
          }
        : {},
    );
  }

  cancelDelegation(
    input: Parameters<NonNullable<DelegationOwner["cancelDelegation"]>>[0],
  ) {
    return this.mutate("cancel_delegated_task", {
      operation_id: input.operationId,
      task_id: input.assignmentId,
      attempt_id: input.attemptId,
      execution_id: input.conversationId,
      turn_id: input.turnId,
      expected_control_revision: input.expectedControlRevision,
    });
  }

  delegationEvents(assignmentId: string, afterSequence: number, limit: number) {
    return this.call("read_delegated_task_events", {
      task_id: assignmentId,
      after_sequence: afterSequence,
      limit,
    });
  }

  async lookup(operationId: string): Promise<OwnerInspection> {
    return this.lookupDelegation(operationId);
  }

  inspectSharedProcess(conversationId: string) {
    if (!this.sharedProcessCall)
      throw new ManagerHostError(
        "unsupported",
        "This conversation owner cannot inspect a shared process.",
      );
    return this.sharedProcessCall("inspect_shared_conversation_process", {
      conversation_id: conversationId,
    });
  }

  inspectNamedMcpReconnect(conversationId: string, serverName: string) {
    if (!this.sharedProcessCall)
      throw new ManagerHostError(
        "unsupported",
        "This owner cannot inspect a named MCP reconnect.",
      );
    return this.sharedProcessCall("inspect_named_mcp_reconnect", {
      conversation_id: conversationId,
      server_name: serverName,
    });
  }

  reconnectNamedMcpServer(request: NamedMcpReconnect) {
    return this.mutateSharedProcess("reconnect_named_mcp_server", request);
  }

  reloadSharedProcess(request: SharedProcessReload) {
    return this.mutateSharedProcess(
      "reload_shared_conversation_process",
      request,
    );
  }

  stopSharedProcess(request: SharedProcessControl) {
    return this.mutateSharedProcess(
      "stop_shared_conversation_process",
      request,
    );
  }

  restartSharedProcess(request: SharedProcessControl) {
    return this.mutateSharedProcess(
      "restart_shared_conversation_process",
      request,
    );
  }

  continueSharedProcessRestart(request: SharedProcessRestartContinuation) {
    return this.mutateSharedProcess(
      "continue_shared_conversation_restart",
      request,
    );
  }

  private async mutateSharedProcess(
    name:
      | "reload_shared_conversation_process"
      | "stop_shared_conversation_process"
      | "restart_shared_conversation_process"
      | "continue_shared_conversation_restart"
      | "reconnect_named_mcp_server",
    request:
      | SharedProcessControl
      | SharedProcessRestartContinuation
      | NamedMcpReconnect,
  ) {
    if (!this.sharedProcessCall)
      throw new ManagerHostError(
        "unsupported",
        "This conversation owner cannot control a shared process.",
      );
    const raw = await this.sharedProcessCall(name, request, true);
    const parsed = receiptSchema.safeParse(raw);
    if (!parsed.success)
      throw new ManagerHostError(
        "invalid_receipt",
        "The host did not confirm the shared process receipt.",
        true,
      );
    return parsed.data;
  }

  async lookupDelegation(
    operationId: string,
    signal?: AbortSignal,
  ): Promise<OwnerInspection> {
    return inspectionSchema.parse(
      await this.call(
        "inspect_execution_operation",
        {
          operation_id: operationId,
        },
        false,
        signal,
      ),
    );
  }

  capabilities(conversationId: string) {
    return this.call("get_conversation_capabilities", {
      conversation_id: conversationId,
    });
  }

  delivery(conversationId: string, queueId: string, signal?: AbortSignal) {
    return this.call(
      "inspect_conversation_delivery",
      {
        conversation_id: conversationId,
        queue_id: queueId,
      },
      false,
      signal,
    );
  }

  enqueueParentNotification(
    conversationId: string,
    text: string,
    operationId: string,
    signal?: AbortSignal,
  ) {
    return this.enqueueConversationFollowup(
      conversationId,
      text,
      operationId,
      signal,
    );
  }

  enqueueConversationFollowup(
    conversationId: string,
    text: string,
    operationId: string,
    signal?: AbortSignal,
  ) {
    return this.mutate(
      "queue_conversation_followup",
      { conversation_id: conversationId, text, operation_id: operationId },
      signal,
    );
  }

  enqueueGuardedFollowup(
    conversationId: string,
    text: string,
    operationId: string,
    admissionScope: string,
    bindingDigest: string,
    signal?: AbortSignal,
    queuePolicy?: ConversationQueueGrant,
    requiredTurnEvidence?: "data_route",
  ) {
    return this.mutate(
      "queue_conversation_followup",
      {
        conversation_id: conversationId,
        text,
        operation_id: operationId,
        admission_scope: admissionScope,
        followup_binding_digest: bindingDigest,
        required_turn_evidence: requiredTurnEvidence,
        queue_policy: queuePolicy,
      },
      signal,
    );
  }
  control(
    conversationId: string,
    operationId: string,
    command: ConversationControl,
  ) {
    const base = { conversation_id: conversationId, operation_id: operationId };
    switch (command.action) {
      case "resume":
        return this.mutate("resume_conversation", {
          ...base,
          expected_resume: command.expectedResume,
          expected_codex_access: command.expectedCodexAccess,
        });
      case "fork":
        return this.mutate("fork_conversation", {
          ...base,
          expected_fork: command.expectedFork,
          expected_mcp_inventory: command.expectedMcpInventory,
          expected_resource_snapshot: command.expectedResourceSnapshot,
          expected_codex_access: command.expectedCodexAccess,
        });
      case "close":
        return this.mutate("close_conversation", base);
      case "interrupt":
        return this.mutate("cancel_conversation_turn", {
          ...base,
          turn_id: command.turnId,
        });
      case "command":
        return this.mutate("run_conversation_command", {
          ...base,
          name: command.commandName,
          arguments: command.arguments,
          expected_effect: "turn",
          expected_model: command.expectedModel,
          expected_quota: command.expectedQuota,
          expected_mcp_snapshot: command.expectedMcpSnapshot,
          expected_mcp_inventory: command.expectedMcpInventory,
          request_wait: command.requestWait,
          expected_native_thread: command.expectedNativeThread,
          expected_turn_payer: command.expectedTurnPayer,
          expected_delegated_spend: command.expectedDelegatedSpend,
        });
      case "steer":
        return this.mutate("steer_conversation", {
          ...base,
          expected_turn_id: command.turnId,
          text: command.text,
          expected_model: command.expectedModel,
          expected_quota: command.expectedQuota,
          expected_native_thread: command.expectedNativeThread,
          expected_turn_payer: command.expectedTurnPayer,
          expected_steering: command.expectedSteering,
          expected_delegated_spend: command.expectedDelegatedSpend,
        });
      case "queue":
        return this.mutate("queue_conversation_message", {
          ...base,
          expected_turn_id: command.turnId,
          text: command.text,
          mode: command.mode,
          admission_scope: command.admissionScope,
          required_turn_evidence: command.requiredTurnEvidence,
          queue_policy: command.queuePolicy,
        });
      case "answer":
        return this.mutate("answer_conversation_request", {
          ...base,
          request_id: command.requestId,
          response: command.response,
          ...(command.expectedResponse && {
            expected_response: command.expectedResponse,
          }),
        });
    }
  }

  inspectQueueAdmission(conversationId: string, queueId: string) {
    return this.call("inspect_conversation_queue_admission", {
      conversation_id: conversationId,
      queue_id: queueId,
    });
  }

  dispatchQueue(
    input: Parameters<NonNullable<ConversationOwner["dispatchQueue"]>>[0],
  ) {
    return this.mutate("dispatch_conversation_queue", {
      operation_id: input.operationId,
      conversation_id: input.conversationId,
      queue_id: input.queueId,
      expected_revision: input.expectedRevision,
      admission_scope: input.admissionScope,
      expected_model: input.expectedModel,
      expected_quota: input.expectedQuota,
      expected_mcp_snapshot: input.expectedMcpSnapshot,
      expected_mcp_inventory: input.expectedMcpInventory,
      request_wait: input.requestWait,
      tool_completion: input.toolCompletion,
      policy_decision_id: input.policyDecisionId,
      followup_source: input.followupSource,
      expected_native_thread: input.expectedNativeThread,
      expected_turn_payer: input.expectedTurnPayer,
      expected_steering: input.expectedSteering,
      expected_delegated_spend: input.expectedDelegatedSpend,
    });
  }

  private nativeLaunchArgs(
    input: Parameters<ConversationOwner["startNative"]>[0],
  ) {
    return {
      operation_id: input.operationId,
      provider: input.provider,
      profile: input.profile,
      environment_id: input.environmentId,
      cwd: input.cwd,
      model: input.model,
      args: input.args,
      concurrent: input.concurrent,
      quota_evidence: input.quotaEvidence,
      expected_launch_settings: input.expectedLaunchSettings,
    };
  }

  async prepareNativeStartRoute(
    input: Parameters<ConversationOwner["startNative"]>[0],
  ) {
    if (!this.terminalStartCall)
      throw new ManagerHostError(
        "unsupported",
        "This owner cannot verify a terminal payer.",
      );
    return delegatedProviderStartRoute.parse(
      await this.terminalStartCall(
        "inspect_terminal_start_route",
        this.nativeLaunchArgs(input),
      ),
    );
  }

  startNative(input: Parameters<ConversationOwner["startNative"]>[0]) {
    const args = this.nativeLaunchArgs(input);
    return input.expectedStartRoute
      ? this.dispatchVerifiedStart(
          this.terminalStartCall,
          "start_terminal_execution",
          args,
          input.expectedStartRoute,
          input.expectedToolFingerprint,
        )
      : this.mutate(
          "start_terminal_execution",
          args,
          undefined,
          input.expectedToolFingerprint,
        );
  }

  inspectNative(executionId: string, expectedToolFingerprint?: string) {
    return this.call(
      "inspect_terminal_execution",
      {
        execution_id: executionId,
      },
      false,
      undefined,
      expectedToolFingerprint,
    );
  }

  nativeOutput(
    executionId: string,
    fromOffset: number,
    maxBytes = 65536,
    expectedToolFingerprint?: string,
  ) {
    return this.call(
      "read_terminal_output",
      {
        execution_id: executionId,
        from_offset: fromOffset,
        max_bytes: maxBytes,
      },
      false,
      undefined,
      expectedToolFingerprint,
    );
  }

  stopNative(
    executionId: string,
    operationId: string,
    expectedToolFingerprint?: string,
  ) {
    return this.mutate(
      "stop_terminal_execution",
      { execution_id: executionId, operation_id: operationId },
      undefined,
      expectedToolFingerprint,
    );
  }

  inspect(conversationId: string) {
    return this.call("inspect_conversation", {
      conversation_id: conversationId,
    });
  }

  events(conversationId: string, afterSequence: number) {
    return this.call("read_conversation_events", {
      conversation_id: conversationId,
      after_sequence: afterSequence,
    });
  }

  history(
    conversationId: string,
    cursor: number,
    limit: number,
    supervisionEvents = false,
  ) {
    return this.call("read_conversation_history", {
      conversation_id: conversationId,
      cursor,
      limit,
      include_transcript: false,
      ...(supervisionEvents ? { supervision_events: true } : {}),
    });
  }

  continuationUsage(
    conversationId: string,
    turnId: string,
    baseline: string,
    queueId?: string,
  ) {
    return this.call("get_conversation_result", {
      conversation_id: conversationId,
      turn_id: turnId,
      continuation_after: baseline,
      ...(queueId && { continuation_queue_id: queueId }),
    });
  }

  result(conversationId: string, turnId: string) {
    return this.call("get_conversation_result", {
      conversation_id: conversationId,
      turn_id: turnId,
    });
  }

  inspectBackground(conversationId: string, descendant?: BackgroundDescendant) {
    const target = { conversation_id: conversationId };
    if (!descendant)
      return this.call("inspect_conversation_background", target);
    return this.call(`read_conversation_background_${descendant.kind}`, {
      ...target,
      [`${descendant.kind}_id`]: descendant.id,
    });
  }

  async inspectBackgroundStopTarget(conversationId: string, processId: string) {
    if (!this.backgroundStopCall)
      throw new ManagerHostError(
        "unsupported",
        "The owner cannot verify a background process.",
      );
    return backgroundStopTarget.parse(
      await this.backgroundStopCall("inspect_background_stop_target", {
        conversation_id: conversationId,
        process_id: processId,
      }),
    );
  }

  async stopBackgroundProcess(
    conversationId: string,
    processId: string,
    operationId: string,
    expected: BackgroundStopTarget,
  ) {
    if (!this.backgroundStopCall)
      throw new ManagerHostError(
        "unsupported",
        "The owner cannot verify a reviewed stop.",
      );
    const raw = await this.backgroundStopCall(
      "stop_conversation_background_process",
      {
        operation_id: operationId,
        conversation_id: conversationId,
        process_id: processId,
        expected_background_stop: backgroundStopTarget.parse(expected),
      },
      true,
    );
    return this.mutationReceipt(raw);
  }

  private async mutate(
    name: string,
    args: Record<string, unknown>,
    signal?: AbortSignal,
    expectedToolFingerprint?: string,
  ) {
    if (
      expectedToolFingerprint !== undefined &&
      !this.inspectNativeToolFingerprint
    )
      throw new ManagerHostError(
        "unsupported",
        "This owner does not support guarded tool inventory.",
      );
    const raw = await this.call(
      name,
      args,
      true,
      signal,
      expectedToolFingerprint,
    );
    return this.mutationReceipt(raw);
  }

  private mutationReceipt(raw: unknown) {
    const parsed = receiptSchema.safeParse(raw);
    if (!parsed.success) {
      throw new ManagerHostError(
        "invalid_receipt",
        "The host returned an invalid receipt.",
        true,
      );
    }
    return parsed.data;
  }
}

function localProof(
  token: string,
  role: "client" | "server",
  clientNonce: string,
  serverNonce: string,
) {
  return createHmac("sha256", Buffer.from(token, "hex"))
    .update(`aixand.local/2 ${role}\0${clientNonce}${serverNonce}`, "ascii")
    .digest();
}

function socketCall(
  descriptor: HostDescriptor,
  timeoutMs: number,
  method = "tools/call",
): OwnerCall {
  return (name, args, mutation = false, signal, expectedToolFingerprint) => {
    if (signal?.aborted) return Promise.reject(signal.reason);
    const request = {
      protocol,
      token: descriptor.token,
      method:
        method === "tools/call" && expectedToolFingerprint !== undefined
          ? "tools/guarded-call"
          : method === "tools/call" && args.queue_policy !== undefined
            ? "owner/queue"
            : method,
      name,
      arguments: args,
      request_id: randomUUID(),
      expected_tool_fingerprint: expectedToolFingerprint,
    };
    const frame = Buffer.from(`${JSON.stringify(request)}\n`);
    if (frame.length > maxFrame) {
      throw new ManagerHostError(
        "validation",
        "The request exceeds the host frame limit.",
      );
    }

    return new Promise((resolve, reject) => {
      const loopback = descriptor.loopback;
      const socket = loopback
        ? createConnection({ host: "127.0.0.1", port: loopback.port })
        : createConnection(descriptor.socket);
      const clientNonce = loopback ? randomBytes(32).toString("hex") : "";
      const response: Buffer[] = [];
      let size = 0;
      let sent = false;
      const interrupted = () => {
        const uncertain = mutation && sent;
        fail(
          new ManagerHostError(
            uncertain ? "uncertain" : "host_unavailable",
            uncertain
              ? "The host reply is unconfirmed."
              : "The selected host is unavailable.",
            uncertain,
          ),
        );
      };
      const finish = () => {
        clearTimeout(timer);
        signal?.removeEventListener("abort", abort);
        socket.destroy();
      };
      const fail = (error: Error) => {
        finish();
        reject(error);
      };
      const timer = setTimeout(interrupted, timeoutMs);
      const abort = () => fail(signal?.reason);
      signal?.addEventListener("abort", abort, { once: true });
      socket.once("connect", () => {
        if (loopback)
          socket.write(`${JSON.stringify({ nonce: clientNonce })}\n`);
        else {
          sent = true;
          socket.write(frame);
        }
      });
      socket.once("error", interrupted);
      socket.once("end", interrupted);
      socket.on("data", (chunk: Buffer) => {
        size += chunk.length;
        if (size > (loopback && !sent ? 256 : maxFrame)) return interrupted();
        response.push(chunk);
        const end = chunk.indexOf(10);
        if (end < 0) return;
        if (end !== chunk.length - 1) return interrupted();

        try {
          const bytes = Buffer.concat(response, size);
          const message = JSON.parse(bytes.subarray(0, -1).toString("utf8"));
          if (loopback && !sent) {
            const { nonce, proof } = serverProof.parse(message);
            const expected = localProof(
              loopback.token,
              "server",
              clientNonce,
              nonce,
            );
            if (!timingSafeEqual(Buffer.from(proof, "hex"), expected))
              return interrupted();
            const auth = localProof(
              loopback.token,
              "client",
              clientNonce,
              nonce,
            ).toString("hex");
            response.length = 0;
            size = 0;
            sent = true;
            socket.write(
              Buffer.concat([
                Buffer.from(`${JSON.stringify({ proof: auth })}\n`),
                frame,
              ]),
            );
            return;
          }
          const reply = replySchema.parse(message);
          if ("error" in reply) {
            const { code, message, uncertain } = reply.error;
            return fail(
              new ManagerHostError(
                code,
                message,
                uncertain || (mutation && code === "response_limit"),
              ),
            );
          }
          finish();
          resolve(reply.result);
        } catch {
          interrupted();
        }
      });
    });
  };
}
