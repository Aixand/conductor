import { createHash, randomUUID } from "node:crypto";
import { realpath } from "node:fs/promises";
import { isAbsolute, resolve } from "node:path";
import { ConnectConversationOwner } from "@conductor/connect";
import {
  type BackgroundDescendant,
  backgroundStopTarget,
  type ConversationOwner,
  type ConversationTurnPayer,
  type DelegatedProviderStartRoute,
  type GuardedFollowupSource,
  ManagerHost,
  ManagerHostError,
  type NativeInventoryTool,
  nativeLaunchSettingsSchema,
  type OwnerReceipt,
} from "@conductor/manager-suite";
import {
  type AutomationOrigin,
  automationOriginSchema,
  operationPageSchema,
  operationWaitTimeout,
  waitForObservation,
} from "@conductor/operations";
import {
  authorizeReviewedOperation,
  authorizeScopedRead,
  type ConversationQueueGrant,
  type ConversationStartOrigin,
  type ConversationSteering,
  type DelegatedTurnSpend,
  type EstimateSubject,
  type GovernedOperation,
  type OperationPolicy,
  SentinelPolicyError,
} from "@conductor/operations/sentinel";
import { z } from "zod";
import {
  batchSchema,
  controlSchema,
  dispatchQueueSchema,
  id,
  nativeStopSchema,
  provider,
  type ResourceWarning,
  resourceWarning,
  sendConversationSchema,
  startConversationSchema,
  startNativeSchema,
} from "./contracts.js";
import { bindConversationData, requiresDataRoute } from "./data-route.js";
import {
  ConversationJournal,
  type JournalEntry,
  type ProjectQueueTarget,
  type QueueRelease,
} from "./journal.js";
import {
  launchResourceBinding,
  verifiedLaunchSnapshot,
  verifySelection,
} from "./launch-resources.js";
import {
  authorizeMcpReconnectInput,
  authorizeNamedMcpReconnect,
  inspectNamedMcpReconnect,
  mcpReconnectImpactInput,
  mcpReconnectInput,
  reconnectNamedMcpServer,
} from "./mcp-reconnect.js";
import {
  mcpInventoryContext,
  observeMcpToolInventory,
} from "./mcp-turn-inventory.js";
import {
  ConversationProviderStarts,
  type PreparedProviderStart,
  type ProviderLaunch,
  prepareTerminalStart,
  providerStartWaitMessage,
} from "./provider-starts.js";
import {
  QueueEstimateRequired,
  reconcileQueueReleases,
  releaseKey,
} from "./queue-releases.js";
import {
  conversationLaunchQuotaContext,
  forkQuotaContext,
  nativeQuotaContext,
  observeTurnAdmission,
  quotaContext,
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
  assertWithin,
  ConversationError,
  FundedProviderWait,
  hash,
  isWithin,
  openWorkspaceScope,
  queueAdmissionScope,
  requireTurnPolicy,
  resolveWorkspaceDirectory,
  SUPERVISION_OPERATION_PREFIX,
  suiteDelegationScope,
  workerQueueScope,
} from "./scope.js";
import {
  type authorizeSharedProcessInput,
  SharedProcessMaintenance,
  type sharedProcessActionInput,
} from "./shared-process.js";
import { checkedTerminalPage } from "./terminal-page.js";

export {
  batchSchema,
  controlSchema,
  nativeStopSchema,
  sendConversationSchema,
  startConversationSchema,
  startNativeSchema,
} from "./contracts.js";
export { ConversationError, FundedProviderWait } from "./scope.js";

import {
  type ConversationStartFallbacks,
  selectConversationStartTarget,
} from "./start-fallback.js";
import {
  ConversationTurnSpend,
  type ConversationTurnSpendOptions,
  type QueueTurnSpend,
  type TurnSpendBasis,
} from "./turn-spend.js";

const launchResult = z.object({
  conversation_id: id,
  resource_snapshot_ref: id.optional(),
  resource_warnings: z.array(resourceWarning).max(33).optional(),
});
const nativeResult = z.object({ execution_id: id });
const sendEvidence = z.union([
  z.object({
    operation_id: id,
    status: z.enum(["accepted", "completed"]),
    result: z.object({ turn_id: id }),
  }),
  z.object({
    operation_id: id,
    status: z.literal("failed"),
    result: z.object({
      turn_id: id,
      status: z.enum(["cancelled", "failed"]),
      turn_result_ref: id,
    }),
  }),
]);
const queueEvidence = z.object({
  operation_id: id,
  status: z.literal("completed"),
  result: z.object({ items: z.array(z.object({ queue_id: id })) }),
});
const queueAdmission = z.object({
  queue_id: id,
  revision: z.int().positive(),
  ready: z.boolean(),
  status: z
    .enum([
      "queued",
      "dispatching",
      "delivered",
      "removed",
      "expired",
      "uncertain",
      "failed",
    ])
    .optional(),
  admission_scope: id,
  queue_policy_decision_id: id.optional(),
  required_turn_evidence: z
    .enum([
      "mcp_inventory",
      "mcp_inventory_and_quota",
      "data_route",
      "launch_grant",
    ])
    .optional(),
  expires_at: z.iso.datetime({ offset: true }).optional(),
  text_digest: z.string().regex(/^sha256:[0-9a-f]{64}$/u),
  mode: z.enum(["after_turn", "next_tool_completion"]).optional(),
  target_ended: z.boolean().optional(),
  tool_completion: z
    .object({
      turn_id: id,
      tools_digest: z.string().regex(/^sha256:[0-9a-f]{64}$/u),
    })
    .optional(),
});
const controlEvidence = z.object({
  operation_id: id,
  status: z.enum(["accepted", "completed", "failed", "unsupported"]),
  error: z.object({ code: id, message: z.string() }).nullish(),
});
const closeEvidence = controlEvidence.extend({
  status: z.enum(["accepted", "completed"]),
  error: z.null().optional(),
  result: z.object({
    closed: z.boolean(),
    unsubscribed: z.literal(true).optional(),
    session_id: z
      .string()
      .regex(/^[a-f0-9]{32}$/u)
      .optional(),
    conversation_id: id.optional(),
  }),
});
const steeringEvidence = controlEvidence.extend({
  status: z.literal("completed"),
  error: z.null().optional(),
  result: z.object({ turn_id: id, input_id: id, delivery: z.literal("steer") }),
});
const rejectedControl = controlEvidence.extend({
  status: z.enum(["failed", "unsupported"]),
  result: z.null().optional(),
  error: z.object({ code: id, message: z.string() }),
});
const interruptEvidence = controlEvidence.extend({
  status: z.enum(["accepted", "completed", "failed"]),
  result: z.object({ turn_id: id, cancellation_observed: z.boolean() }),
});
const backgroundStopEvidence = z.union([
  controlEvidence.extend({
    status: z.literal("completed"),
    result: z.object({ terminated: z.literal(true) }),
  }),
  controlEvidence.extend({ status: z.enum(["failed", "unsupported"]) }),
]);
const launchEvidence = z.object({
  operation_id: id,
  status: z.literal("completed"),
  result: z.object({ conversation_ref: z.object({}) }),
});
const mcpReadinessSchema = z
  .discriminatedUnion("state", [
    z.object({
      state: z.literal("not_required"),
      required: z.literal(0),
      connected: z.literal(0),
      snapshot: z.string().regex(/^sha256:[a-f0-9]{64}$/u),
    }),
    z.object({
      state: z.enum(["ready", "blocked"]),
      required: z.int().positive(),
      connected: z.int().nonnegative(),
      snapshot: z.string().regex(/^sha256:[a-f0-9]{64}$/u),
    }),
    z.object({
      state: z.literal("unavailable"),
      required: z.int().positive(),
      connected: z.null(),
      snapshot: z.string().regex(/^sha256:[a-f0-9]{64}$/u),
    }),
    z.object({
      state: z.literal("unsupported"),
      required: z.null(),
      connected: z.null(),
      snapshot: z.null(),
    }),
  ])
  .refine(({ state, required, connected }) =>
    state === "ready"
      ? connected === required
      : state !== "blocked" || connected < required,
  );

export type StartConversation = z.infer<typeof startConversationSchema>;
export type SendConversation = z.infer<typeof sendConversationSchema>;

export type FollowupAuthority = (operationId: string) => Promise<{
  queueId: string;
  textDigest: string;
  context: NonNullable<GovernedOperation["context"]>;
  binding: GuardedFollowupSource;
}>;

export type SupervisedQueueAuthority = (operationId: string) => Promise<{
  request: {
    conversationId: string;
    turnId: string;
    text: string;
    mode: "after_turn" | "next_tool_completion";
  };
  context: NonNullable<GovernedOperation["context"]>;
}>;

export type SupervisedStartAuthority = {
  startAuthorityId?: string;
  monitorId: string;
  evaluationId: string;
  revision: number;
  generation: number;
  lineageDigest: string | null;
  automationOrigin?: AutomationOrigin;
  canDispatch: () => boolean;
  authorizeDispatch: () => Promise<boolean>;
};

export type ConversationOperation = Pick<
  JournalEntry,
  | "operationId"
  | "kind"
  | "status"
  | "ownerOperationId"
  | "ownerAttemptId"
  | "launch"
  | "conversationId"
  | "parentConversationId"
  | "executionId"
  | "resourceSnapshotRef"
  | "memberOperationIds"
  | "turnId"
  | "error"
> & {
  automationOrigin?: AutomationOrigin;
  queueId?: string;
  resourceWarnings?: ResourceWarning[];
  policyDecisionId?: string;
  queueRelease?: Pick<
    QueueRelease,
    | "state"
    | "detail"
    | "approvalId"
    | "dispatchKey"
    | "nextCheckAt"
    | "estimateSubject"
  >;
};

type BatchMember = Omit<ConversationOperation, "ownerOperationId"> & {
  ownerOperationId: string | null;
  approvalId?: string;
};

type AuthorizationOptions = Parameters<OperationPolicy["authorize"]>[1];

type SupervisedFollowup = {
  monitorId: string;
  evaluationId: string;
  revision: number;
  generation: number;
  supervisorTurnId: string;
};

function followupContext(actor: SupervisedFollowup, conversationId: string) {
  return {
    source: "supervision",
    followup_kind: "supervision",
    monitor_id: actor.monitorId,
    evaluation_id: actor.evaluationId,
    revision: actor.revision,
    generation: actor.generation,
    supervisor_conversation_id: conversationId,
    supervisor_turn_id: actor.supervisorTurnId,
  };
}

type SupervisorTurnPreview = (
  conversationId: string,
  operationId: string,
  turnId?: string,
) => Promise<
  | (Pick<
      TurnSpendBasis,
      | "native_thread_id"
      | "meter_actor_id"
      | "estimate_tokens"
      | "cost_estimate"
    > & {
      chat_binding: string;
      provider: string;
      steering_origin?: {
        chat_scope: string;
        owner_attempt_id: string;
        turn_id: string;
      };
    })
  | null
>;

type Prepare = Partial<
  Pick<
    JournalEntry,
    | "launch"
    | "conversationId"
    | "parentConversationId"
    | "executionId"
    | "turnId"
  >
> & {
  policyContext?: GovernedOperation["context"];
  policyOperationKey?: string;
  supervisorConversationId?: string | null;
  quota?: GovernedOperation["context"];
  resourceId?: string;
  turnSpendQueue?: QueueTurnSpend;
  turnSpendSteering?: Pick<ConversationSteering, "turn_id" | "tools_digest">;
  turnSpendCommand?: string;
  providerLaunch?: ProviderLaunch;
  projectStartKey?: string;
  projectStopKey?: string;
  preparedContinuation?: PreparedProviderStart;
  checkExhaustion?: () => Promise<() => void>;
  cancelProviderStart?(
    operationId: string,
    route: DelegatedProviderStartRoute,
  ): Promise<OwnerReceipt>;
  dispatch(
    operationId: string,
    policyDecisionId?: string,
    expectedNativeThread?: string,
    expectedTurnPayer?: ConversationTurnPayer,
    expectedStartRoute?: DelegatedProviderStartRoute,
    expectedSteering?: ConversationSteering,
    expectedDelegatedSpend?: DelegatedTurnSpend,
  ): Promise<OwnerReceipt>;
};

type TurnSpendDispatch = {
  basis: TurnSpendBasis;
  queue?: QueueTurnSpend;
  deliveryDigest?: string;
};

// Only final pre-dispatch refusals belong on a batch member. Reviews,
// capacity waits and service failures must remain recoverable.
function batchRejection(error: unknown, approvalId?: string) {
  if (
    error instanceof SentinelPolicyError &&
    error.code === "policy_denied" &&
    error.decision?.effect === "DENY" &&
    error.decision.decision_id &&
    ([
      "deny_rule_matched",
      "no_matching_allow",
      "invalid_request_context",
      "worker_grant_inactive",
    ].includes(error.decision.reason) ||
      (approvalId &&
        error.decision.approval_id === approvalId &&
        [
          "approval_rejected",
          "approval_expired",
          "approval_policy_changed",
          "approval_authority_revoked",
        ].includes(error.decision.reason)))
  )
    return {
      policyDecisionId: error.decision.decision_id,
      error: { code: error.code, message: error.message },
    };
  if (
    error instanceof ConversationError &&
    [
      "workspace_scope",
      "resource_scope",
      "resource_unavailable",
      "validation",
    ].includes(error.code)
  )
    return { error: { code: error.code, message: error.message } };
  if (error instanceof Error && "code" in error && error.code === "ENOENT")
    return {
      error: {
        code: "workspace_scope",
        message: "The launch directory is unavailable.",
      },
    };
}

function operation(entry: JournalEntry): ConversationOperation {
  const {
    operationId,
    kind,
    status,
    ownerOperationId,
    ownerAttemptId,
    launch,
    conversationId,
    parentConversationId,
    executionId,
    resourceSnapshotRef,
    memberOperationIds,
    turnId,
    error,
    policyDecisionId,
  } = entry;
  return {
    operationId,
    kind,
    status,
    ownerOperationId,
    ownerAttemptId,
    launch,
    conversationId,
    parentConversationId,
    executionId,
    resourceSnapshotRef,
    memberOperationIds,
    turnId,
    error,
    ...(policyDecisionId ? { policyDecisionId } : {}),
    ...(entry.automationOrigin
      ? { automationOrigin: entry.automationOrigin }
      : {}),
    ...(entry.resourceWarnings
      ? { resourceWarnings: entry.resourceWarnings }
      : {}),
    ...(kind === "queue" && status === "accepted" && ownerAttemptId
      ? { queueId: ownerAttemptId }
      : {}),
  };
}

type SupervisedChatDispatch = {
  queueId: string;
  expectedRevision: number;
  admissionScope: string;
  supervisionDecisionId: string;
  queuePolicyDecisionId?: string;
};

function conversationPolicyOperation(kind: JournalEntry["kind"]) {
  return kind === "command"
    ? "conversation.send"
    : `conversation.${kind.replaceAll("-", "_")}`;
}

export class ConversationService {
  private queueTimer?: ReturnType<typeof setInterval>;
  private turnSpendTimer?: ReturnType<typeof setInterval>;
  private reconcilingQueue = false;
  private supervisedReceiptCursor = 0;
  private readonly providerStarts?: ConversationProviderStarts;
  private constructor(
    private readonly journal: ConversationJournal,
    private readonly owner: ConversationOwner,
    private readonly workspace: string,
    private readonly scope: string,
    private readonly resourceRoots: string[],
    private readonly scopedConversationOwner: boolean,
    private readonly policy?: OperationPolicy,
    private readonly quotaMaxAge?: number,
    private readonly followupAuthority?: FollowupAuthority,
    private readonly supervisedQueueAuthority?: SupervisedQueueAuthority,
    private readonly accessPolicy?: OperationPolicy,
    private readonly suiteChatContext?: GovernedOperation["context"],
    private readonly turnSpend?: ConversationTurnSpend,
    private readonly nativeToolInventory = false,
    private readonly startFallbacks?: ConversationStartFallbacks,
    private readonly suiteSupervisorStartupKey?: (
      digest: string,
      kind?: "resume" | "turn",
    ) => string,
    private readonly supervisorTurnPreview?: SupervisorTurnPreview,
    private readonly mcpReadiness = false,
    private readonly mcpToolInventory = false,
    private readonly nativeLaunchSettings = false,
    private readonly captureLaunchScope?: string,
    private readonly supervisedChatOperation?: string,
  ) {
    const authority = policy?.enforcementIdentity;
    if (
      authority &&
      policy?.conversationProviderRequirement &&
      owner.prepareConversationStartRoute
    )
      this.providerStarts = new ConversationProviderStarts(
        owner,
        policy,
        authority,
        journal,
        scope,
        workspace,
        quotaMaxAge ?? 120,
        owner instanceof ConnectConversationOwner,
      );
  }

  static async open(options: {
    stateDirectory: string;
    workspace: string;
    owner: ConversationOwner;
    authority?: string;
    resourceRoots?: string[];
    /** The private owner route authorizes every conversation read and mutation. */
    scopedConversationOwner?: boolean;
    policy?: OperationPolicy;
    quotaMaxAge?: number;
    followupAuthority?: FollowupAuthority;
    supervisedQueueAuthority?: SupervisedQueueAuthority;
    accessPolicy?: OperationPolicy;
    turnSpend?: ConversationTurnSpendOptions;
    nativeToolInventory?: boolean;
    nativeLaunchSettings?: boolean;
    mcpReadiness?: boolean;
    mcpToolInventory?: boolean;
    startFallbacks?: ConversationStartFallbacks;
    /** Suite launches use a Chat creation key and replacement attempts use a bare SDK UUID. */
    suiteSupervisorStartupKey?: (
      digest: string,
      kind?: "resume" | "turn",
    ) => string;
    /** The receiving Suite Chat reserves its own turns after supervisor review. */
    supervisorTurnPreview?: SupervisorTurnPreview;
  }) {
    requireTurnPolicy(options);
    if (
      options.nativeLaunchSettings &&
      (!options.policy?.enforcementIdentity ||
        !options.owner.inspectNativeLaunchSettings)
    )
      throw new ConversationError(
        "configuration",
        "Native launch settings require Sentinel enforcement and a compatible Manager host.",
      );
    if (
      options.nativeToolInventory &&
      (!options.policy?.enforcementIdentity ||
        !options.owner.inspectNativeToolFingerprint)
    )
      throw new ConversationError(
        "configuration",
        "Native tool inventory requires enforcing Sentinel and a compatible local broker.",
      );
    if (
      options.mcpToolInventory &&
      (!options.policy?.enforcementIdentity ||
        !options.owner.inspectConversationMcpTurnInventory)
    )
      throw new ConversationError(
        "configuration",
        "Native MCP tool checks require Sentinel enforcement and a compatible owner.",
      );
    const { workspace, scope } = await openWorkspaceScope(
      options.workspace,
      options.authority,
    );
    const turnSpend = options.turnSpend
      ? new ConversationTurnSpend(options.turnSpend, options.owner, hash(scope))
      : undefined;
    if (
      options.startFallbacks &&
      (!options.policy?.enforcementIdentity ||
        options.quotaMaxAge === undefined)
    )
      throw new ConversationError(
        "configuration",
        "Startup fallback requires Sentinel enforcement and quota freshness.",
      );
    const service = new ConversationService(
      new ConversationJournal(options.stateDirectory),
      options.owner,
      workspace,
      scope,
      options.resourceRoots ?? [],
      options.scopedConversationOwner === true,
      options.policy,
      options.quotaMaxAge,
      options.followupAuthority,
      options.supervisedQueueAuthority,
      options.accessPolicy,
      undefined,
      turnSpend,
      options.nativeToolInventory,
      options.startFallbacks,
      options.suiteSupervisorStartupKey,
      options.supervisorTurnPreview,
      options.mcpReadiness,
      options.mcpToolInventory,
      options.nativeLaunchSettings,
    );
    if (turnSpend && !(options.owner instanceof ConnectConversationOwner)) {
      service.turnSpendTimer = setInterval(
        () => void turnSpend.reconcile(),
        2_000,
      );
      service.turnSpendTimer.unref();
    }
    return service;
  }

  static async openSuiteChatControl(options: {
    stateDirectory: string;
    workspace: string;
    paired?: boolean;
    owner: ConversationOwner;
    chatScope: string;
    turnSpend?: ConversationTurnSpendOptions;
    policy?: OperationPolicy;
    quotaMaxAge?: number;
    context: GovernedOperation["context"];
    captureLaunchScope?: string;
    supervisedChatOperation?: string;
    mcpToolInventory?: boolean;
  }) {
    requireTurnPolicy(options);
    // The saved paired owner validates the remote directory before each operation.
    const workspace = options.paired
      ? options.workspace
      : (await openWorkspaceScope(options.workspace)).workspace;
    return new ConversationService(
      new ConversationJournal(options.stateDirectory),
      options.owner,
      workspace,
      `suite-chat:${options.chatScope}`,
      [],
      true,
      options.policy,
      options.quotaMaxAge,
      undefined,
      undefined,
      undefined,
      options.context,
      options.turnSpend
        ? new ConversationTurnSpend(
            options.turnSpend,
            options.owner,
            hash(`suite-chat:${options.chatScope}`),
          )
        : undefined,
      false,
      undefined,
      undefined,
      undefined,
      false,
      options.mcpToolInventory,
      false,
      options.captureLaunchScope,
      options.supervisedChatOperation,
    );
  }

  /** The Suite delegation bridge has already verified the original parent launch. */
  static async openSuiteDelegationQueue(options: {
    stateDirectory: string;
    workspace: string;
    owner: ConversationOwner;
    chatScope: string;
    policy: OperationPolicy;
    quotaMaxAge?: number;
    followupAuthority: FollowupAuthority;
  }) {
    const { workspace } = await openWorkspaceScope(options.workspace);
    return new ConversationService(
      new ConversationJournal(options.stateDirectory),
      options.owner,
      workspace,
      suiteDelegationScope(options.chatScope),
      [],
      false,
      options.policy,
      options.quotaMaxAge,
      options.followupAuthority,
    );
  }

  listTargets(input: z.infer<typeof provider>) {
    const target = provider.parse(input);
    return this.readWithPolicy(
      "list_targets",
      target,
      () => this.owner.listTargets(target),
      { provider: target },
    );
  }

  conversationTemplate(input: Omit<StartConversation, "operationId">) {
    const launch = startConversationSchema
      .omit({ operationId: true })
      .parse(input);
    return {
      scope: hash(this.scope),
      route: this.owner.routeId,
      digest: hash(launch),
      environment: launch.environmentId,
    };
  }

  conversationHandoff(
    input: StartConversation,
    operationKey = input.operationId,
  ) {
    const { operationId: _, ...request } = startConversationSchema.parse(input);
    return {
      ...this.conversationTemplate(request),
      operation_key: operationKey,
    };
  }

  get scheduledRoute() {
    return `conversation:${hash([this.scope, this.owner.routeId])}`;
  }

  isLegacySuiteOperation(operationId: string) {
    const entry = this.journal.get(this.scope, operationId);
    return entry?.kind === "suite-chat" && entry.routeId === this.owner.routeId;
  }

  operationChanges(after: number, limit: number) {
    return this.journal.changes(
      this.scope,
      this.owner.routeId,
      [
        "start",
        "send",
        "resume",
        "fork",
        "close",
        "interrupt",
        "steer",
        "answer",
        "queue",
        "queue-dispatch",
        "native-start",
        "native-stop",
        "batch",
        "suite-chat",
      ],
      after,
      limit,
    );
  }

  start(
    input: StartConversation,
    ownerContext?: string,
    canDispatch?: () => boolean,
    automationOrigin?: AutomationOrigin,
    startAuthorityId?: string,
  ): Promise<ConversationOperation> {
    return this.launchConversation(input, {
      startAuthorityId,
      ownerContext,
      canDispatch,
      automationOrigin,
    });
  }

  // A local cancellation check does not confer supervision authority.
  // Use the direct launch path for policy, resources and provider admission.
  startGuardedDirect(
    input: StartConversation,
    guard: () => boolean,
  ): Promise<ConversationOperation> {
    return this.launchConversation(input, { directGuard: guard });
  }

  startScheduled(
    input: StartConversation,
    canDispatch?: () => boolean,
    automationOrigin?: ConversationOperation["automationOrigin"],
    checkBeforeHandoff?: () => Promise<void>,
    startAuthorityId?: string,
  ): Promise<ConversationOperation> {
    const origin =
      automationOrigin && automationOriginSchema.parse(automationOrigin);
    if (origin && input.operationId !== `automation:${origin.occurrenceId}`)
      throw new ConversationError(
        "conflict",
        "The scheduled start belongs to a different automation occurrence.",
      );
    return this.launchConversation(input, {
      scheduled: true,
      startAuthorityId,
      canDispatch,
      checkBeforeHandoff,
      automationOrigin: origin,
    });
  }

  async revokeScheduledStart(
    input: StartConversation,
    automationOrigin?: ConversationOperation["automationOrigin"],
  ) {
    try {
      const result = await this.startScheduled(
        input,
        () => false,
        automationOrigin,
      );
      const entry = this.journal.get(this.scope, result.operationId);
      return entry ? this.scheduledStartObservation(entry) : result;
    } catch (error) {
      if (
        error instanceof ConversationError &&
        error.code === "authority_revoked"
      )
        return null;
      throw error;
    }
  }

  get supportsSupervisedProviderStarts() {
    return Boolean(
      this.providerStarts &&
        (!this.scopedConversationOwner || this.suiteSupervisorStartupKey) &&
        !this.suiteChatContext,
    );
  }

  startSupervised(
    input: StartConversation,
    {
      canDispatch,
      authorizeDispatch,
      ownerContext,
      automationOrigin,
      startAuthorityId,
      ...supervision
    }: SupervisedStartAuthority & { ownerContext?: string },
  ): Promise<ConversationOperation> {
    const expectedKey = `${SUPERVISION_OPERATION_PREFIX}${hash([
      supervision.monitorId,
      "launch",
      String(supervision.generation),
    ])}`;
    if (
      !this.supportsSupervisedProviderStarts ||
      (ownerContext !== undefined) !==
        Boolean(this.suiteSupervisorStartupKey) ||
      (input.provider !== "codex" &&
        (input.provider !== "opencode" ||
          this.scopedConversationOwner ||
          this.suiteSupervisorStartupKey !== undefined)) ||
      input.operationId !== expectedKey ||
      typeof authorizeDispatch !== "function" ||
      typeof canDispatch !== "function"
    ) {
      throw new ConversationError(
        "authority_required",
        "Use the retained local supervisor launch identity.",
      );
    }
    return this.launchConversation(input, {
      canDispatch,
      authorizeDispatch,
      supervision,
      startAuthorityId,
      ownerContext,
      automationOrigin,
    });
  }

  async reconcileSupervisedStartReceipts() {
    const authority = this.providerStarts?.authority;
    if (!authority || !this.supportsSupervisedProviderStarts) return;
    const candidates = this.journal.supervisedProviderStartReceipts(
      this.scope,
      this.owner.routeId,
      authority,
      this.supervisedReceiptCursor,
    );
    this.supervisedReceiptCursor = candidates.at(-1)?.cursor ?? 0;
    // Revoking a mandate prevents dispatch but does not erase an accepted effect.
    await Promise.allSettled(
      candidates.map(({ entry }) => this.reconcile(entry)),
    );
  }

  private launchConversation(
    input: StartConversation,
    {
      concurrent,
      ownerContext,
      scheduled = false,
      startAuthorityId,
      canDispatch,
      directGuard,
      checkBeforeHandoff,
      providerBatch = false,
      authorization,
      supervision,
      authorizeDispatch,
      automationOrigin,
    }: {
      concurrent?: boolean;
      ownerContext?: string;
      scheduled?: boolean;
      startAuthorityId?: string;
      canDispatch?: () => boolean;
      directGuard?: () => boolean;
      checkBeforeHandoff?: () => Promise<void>;
      providerBatch?: boolean;
      authorization?: AuthorizationOptions;
      supervision?: Omit<
        SupervisedStartAuthority,
        | "canDispatch"
        | "authorizeDispatch"
        | "automationOrigin"
        | "startAuthorityId"
      >;
      authorizeDispatch?: SupervisedStartAuthority["authorizeDispatch"];
      automationOrigin?: ConversationOperation["automationOrigin"];
    },
  ) {
    const request = startConversationSchema.parse(input);
    const projectResources = request.projectResources;
    const companion =
      this.owner instanceof ConnectConversationOwner ? this.owner : undefined;
    if (
      projectResources &&
      (!companion ||
        !this.policy?.enforcementIdentity ||
        (request.provider === "opencode" && projectResources.skills) ||
        request.resources ||
        request.codexServerMode === "shared" ||
        ownerContext ||
        scheduled ||
        canDispatch ||
        providerBatch ||
        concurrent)
    )
      throw new ConversationError(
        "unsupported",
        "Use an enforcing paired project for managed prompts and Codex skills.",
      );
    if (
      request.operationId.startsWith(SUPERVISION_OPERATION_PREFIX) &&
      (!canDispatch || scheduled)
    )
      throw new ConversationError(
        "authority_required",
        "This conversation start requires supervision authority.",
      );
    if (request.provider !== "codex" && request.codexServerMode === "shared")
      throw new ConversationError(
        "unsupported",
        "Shared servers require Codex.",
      );
    if (
      request.allowResourceDelegation &&
      (!request.permissionMode ||
        !(
          request.resources?.instructions || request.resources?.skills?.length
        ) ||
        !(this.owner instanceof ManagerHost) ||
        !this.policy?.enforcementIdentity ||
        this.suiteChatContext)
    )
      throw new ConversationError(
        "validation",
        "Resource delegation requires a managed Codex launch with an approved access preset and resources.",
      );
    const limit = request.maxBackgroundAgents;
    const terminals = request.maxBackgroundProcesses;
    if (
      terminals !== undefined &&
      (limit !== 0 ||
        request.provider !== "codex" ||
        !(this.owner instanceof ManagerHost) ||
        request.codexServerMode === "shared" ||
        !["read-only", "workspace-write"].includes(
          request.permissionMode ?? "",
        ) ||
        scheduled ||
        supervision ||
        this.suiteChatContext ||
        this.suiteSupervisorStartupKey ||
        concurrent !== undefined ||
        ownerContext !== undefined)
    )
      throw new ConversationError(
        "unsupported",
        "A terminal limit requires a direct isolated Codex start, pinned access and zero background agents.",
      );
    if (
      limit !== undefined &&
      (request.provider !== "codex" ||
        !(
          this.owner instanceof ManagerHost ||
          this.owner instanceof ConnectConversationOwner
        ) ||
        !this.policy?.enforcementIdentity ||
        this.suiteChatContext ||
        (this.suiteSupervisorStartupKey && !supervision))
    )
      throw new ConversationError(
        "unsupported",
        "Background agent limits require managed Codex and enforcing Sentinel.",
      );
    if (
      request.permissionMode &&
      (request.provider !== "codex" ||
        !this.policy?.enforcementIdentity ||
        !(
          this.owner instanceof ManagerHost ||
          (this.owner instanceof ConnectConversationOwner &&
            request.permissionMode === "read-only")
        ) ||
        this.suiteChatContext)
    )
      throw new ConversationError(
        "unsupported",
        "Pinned permissions require a managed Codex launch and enforcing Sentinel.",
      );
    if (
      request.permissionMode &&
      this.suiteSupervisorStartupKey &&
      !supervision
    )
      throw new ConversationError(
        "authority_required",
        "Pinned Suite supervisors require a retained monitor evaluation.",
      );
    const startOrigin = scheduled
      ? "scheduled"
      : ownerContext || canDispatch
        ? "supervision"
        : "direct";
    const { cwd, intent } = this.startIntent(request, concurrent, ownerContext);
    if (supervision) {
      const retained = this.journal.get(this.scope, request.operationId);
      // Older supervisor starts keep their original receipt and owner identity.
      if (
        retained?.kind === "start" &&
        retained.digest === hash(["start", intent])
      ) {
        return this.verifyReplayPrincipal(retained, startOrigin).then(() =>
          this.inspectOperation(request.operationId),
        );
      }
      intent.push({ supervision });
    }
    const { startFallbacks, quotaMaxAge } = this;
    const providerGoverned =
      this.providerStarts !== undefined &&
      (request.provider === "codex" ||
        (request.provider === "opencode" &&
          (!this.scopedConversationOwner ||
            this.owner instanceof ConnectConversationOwner))) &&
      (ownerContext === undefined ||
        (supervision && this.suiteSupervisorStartupKey)) &&
      (canDispatch === undefined || scheduled || supervision !== undefined) &&
      (!concurrent || providerBatch) &&
      !this.suiteChatContext;
    const primary = startFallbacks?.[0];
    const fallbacks =
      startFallbacks &&
      quotaMaxAge !== undefined &&
      request.provider === (primary?.provider ?? "codex") &&
      request.codexServerMode !== "shared" &&
      primary?.environmentId === request.environmentId &&
      primary.model === request.model &&
      concurrent === undefined &&
      ownerContext === undefined &&
      !scheduled &&
      !canDispatch
        ? { targets: startFallbacks, maxAge: quotaMaxAge }
        : undefined;
    if (terminals !== undefined && fallbacks)
      throw new ConversationError(
        "unsupported",
        "A terminal limit must stay on the selected Codex worker.",
      );
    return this.mutate(
      "start",
      request.operationId,
      intent,
      async () => {
        const directory = await resolveWorkspaceDirectory(this.workspace, cwd);
        const resources =
          request.resources && (await this.resolveResources(request.resources));
        const managed =
          projectResources && companion
            ? verifySelection(
                await companion.inspectProjectResources(projectResources),
                projectResources,
              )
            : this.policy?.enforcementIdentity &&
                resources &&
                (resources.instructions || resources.skills?.length)
              ? verifySelection(
                  await this.owner.inspectConversationLaunchResources?.({
                    cwd: directory,
                    resources,
                  }),
                  resources,
                )
              : undefined;
        const selected = fallbacks
          ? await selectConversationStartTarget(
              this.owner,
              fallbacks.targets,
              directory,
              fallbacks.maxAge,
            )
          : undefined;
        const transition = selected?.policyContext.startup_transition;
        const provider = selected?.provider ?? request.provider;
        if (
          transition &&
          (!(this.owner instanceof ManagerHost) ||
            !providerGoverned ||
            !this.policy?.enforcementIdentity ||
            !requiresDataRoute("conversation.start"))
        )
          throw new ConversationError(
            "data_classification_denied",
            "Changing startup cost basis requires managed local admission and a workspace destination grant.",
          );
        if (
          provider !== request.provider &&
          (this.turnSpend ||
            request.resources ||
            projectResources ||
            request.allowResourceDelegation ||
            request.permissionMode ||
            limit !== undefined)
        )
          throw new ConversationError(
            "unsupported",
            "Cannot transfer provider-specific permissions, resources or accounting to another provider.",
          );
        const restrictCodex =
          provider === "codex" && request.provider !== provider;
        const effectiveLimit = restrictCodex ? 0 : limit;
        const permissionMode = restrictCodex
          ? "read-only"
          : request.permissionMode;
        const launch = {
          provider,
          environmentId: selected?.environmentId ?? request.environmentId,
          ...(effectiveLimit !== undefined && {
            maxBackgroundAgents: effectiveLimit,
          }),
          ...(terminals !== undefined && { maxBackgroundProcesses: terminals }),
          ...(permissionMode && { permissionMode }),
          cwd: directory,
          ...(selected ? { model: selected.model } : {}),
        };
        const model = selected?.model ?? request.model;
        const codexServerMode =
          provider !== "codex"
            ? undefined
            : selected
              ? "separate"
              : request.codexServerMode;
        const projectOwner =
          this.owner instanceof ConnectConversationOwner &&
          this.owner.projectTarget.provider === "opencode"
            ? this.owner
            : undefined;
        const projectStartKey = projectOwner?.providerOperationId(
          hash([
            this.scope,
            projectOwner.routeId,
            request.operationId,
            hash(["start", intent]),
          ]),
        );
        const quota =
          selected?.quota ??
          (this.policy && this.quotaMaxAge !== undefined
            ? await conversationLaunchQuotaContext(
                projectOwner && projectStartKey
                  ? projectOwner.projectQuotaOwner(projectStartKey)
                  : this.owner,
                {
                  ...launch,
                  ...(this.owner instanceof ConnectConversationOwner && {
                    cwd: this.owner.projectTarget.cwd,
                  }),
                  model,
                  ownerContext,
                  codexServerMode,
                },
                this.quotaMaxAge,
              )
            : undefined);
        if (
          projectOwner &&
          !quota?.evidence &&
          quota?.context.quota_error === "environment-busy"
        )
          throw new ConversationError(
            "environment_busy",
            "The paired OpenCode environment is in use. Continue in the existing session or wait for the environment to be released.",
          );
        if (
          this.owner instanceof ConnectConversationOwner &&
          this.owner.projectTarget.provider &&
          (!quota?.evidence ||
            quota.context.quota_spending_cap_source !==
              "openrouter_current_key" ||
            quota.model !== this.owner.projectTarget.model)
        )
          throw new ConversationError(
            "quota_evidence_changed",
            "The companion could not verify the registered OpenRouter model and key.",
          );
        const startup = {
          ...request,
          ...launch,
          model,
          codexServerMode,
          resources,
          concurrent,
          ownerContext,
        };
        const cancelPendingStart =
          (supervision || scheduled || selected?.checkExhaustion) &&
          this.owner.cancelPendingConversationStart?.bind(this.owner);
        return {
          launch:
            managed && this.policy?.enforcementIdentity
              ? {
                  ...launch,
                  ...(request.allowResourceDelegation && {
                    allowResourceDelegation: true,
                  }),
                  ...(projectResources && {
                    projectResourceSnapshot: managed.snapshot_digest,
                  }),
                  runtimeResourceBinding: launchResourceBinding(
                    this.policy.enforcementIdentity,
                    launch.provider,
                    managed,
                  ),
                }
              : launch,
          conversationId: null,
          ...(supervision && {
            policyOperationKey: `${SUPERVISION_OPERATION_PREFIX}${hash([
              supervision.monitorId,
              "conversation-start",
              String(supervision.generation),
            ])}`,
          }),
          policyContext: {
            ...selected?.policyContext,
            ...(effectiveLimit !== undefined && {
              max_background_agents: effectiveLimit,
            }),
            ...(terminals !== undefined && {
              max_background_processes: terminals,
            }),
            ...(permissionMode && {
              permission_mode: permissionMode,
              codex_access: {
                parent_decision_id: null,
                predecessor_decision_id: null,
              },
            }),
            ...(supervision && {
              monitor_id: supervision.monitorId,
              evaluation_id: supervision.evaluationId,
              revision: supervision.revision,
              generation: supervision.generation,
              lineage_digest: supervision.lineageDigest,
            }),
            model: quota?.model ?? model ?? null,
            ...(codexServerMode ? { codex_server_mode: codexServerMode } : {}),
            concurrent: concurrent ?? false,
            source: startOrigin,
            start_origin: startOrigin,
            ...(startAuthorityId && {
              start_authority_id: startAuthorityId,
              conversation_handoff: this.conversationHandoff(
                request,
                supervision
                  ? `${SUPERVISION_OPERATION_PREFIX}${hash([supervision.monitorId, "conversation-start", String(supervision.generation)])}`
                  : request.operationId,
              ),
            }),
            ...(managed && { managed_resources: managed }),
            ...(request.allowResourceDelegation && {
              allow_resource_delegation: true,
            }),
            instruction_publisher:
              (projectResources ?? resources)?.instructions?.publisher ?? null,
            instruction_package:
              (projectResources ?? resources)?.instructions?.package ?? null,
            instruction_revision:
              (projectResources ?? resources)?.instructions?.revision ?? null,
            mcp_servers:
              resources?.mcp?.map(({ publisher, server, revision }) => ({
                publisher,
                server,
                revision: revision ?? null,
              })) ?? [],
            skill_digests:
              (projectResources ?? resources)?.skills?.map(
                ({ digest }) => digest,
              ) ?? [],
          },
          quota: quota?.context,
          ...(providerGoverned
            ? {
                projectStartKey,
                providerLaunch: {
                  ...launch,
                  ...(this.owner instanceof ConnectConversationOwner && {
                    cwd: this.owner.projectTarget.cwd,
                  }),
                  model,
                  ownerContext,
                  codexServerMode,
                  quotaFingerprint: quota?.evidence?.fingerprint,
                  ...(providerBatch ? { required: true } : {}),
                },
              }
            : {}),
          checkExhaustion: selected?.checkExhaustion,
          cancelProviderStart: cancelPendingStart
            ? (operationId, expectedStartRoute) =>
                cancelPendingStart({
                  ...startup,
                  operationId,
                  ...(managed && {
                    expectedResourceSnapshot: managed.snapshot_digest,
                  }),
                  cwd: expectedStartRoute.cwd,
                  expectedStartRoute,
                })
            : undefined,
          dispatch: (
            operationId,
            decisionId,
            _thread,
            _payer,
            expectedStartRoute,
          ) =>
            this.owner.start({
              ...startup,
              operationId,
              ...(managed && {
                expectedResourceSnapshot: managed.snapshot_digest,
              }),
              ...(expectedStartRoute
                ? { cwd: expectedStartRoute.cwd, expectedStartRoute }
                : {}),
              expectedQuota:
                decisionId && !expectedStartRoute ? quota?.evidence : undefined,
            }),
        };
      },
      {
        startOrigin,
        recoverUnsubmitted: scheduled || providerBatch,
        authorization,
        scheduled,
        canDispatch: directGuard ?? canDispatch,
        checkBeforeHandoff,
        authorizeDispatch,
        requirePolicyDecision:
          fallbacks !== undefined ||
          limit !== undefined ||
          Boolean(
            this.policy?.enforcementIdentity &&
              (projectResources ||
                request.resources?.instructions ||
                request.resources?.skills?.length),
          ),
        automationOrigin,
      },
    );
  }

  private startIntent(
    request: StartConversation,
    concurrent?: boolean,
    ownerContext?: string,
  ) {
    const cwd = resolve(this.workspace, request.cwd);
    assertWithin(this.workspace, cwd);
    // Fields are explicit so the same request hashes identically across clients.
    const intent: unknown[] = [
      request.provider,
      request.environmentId,
      cwd,
      request.title,
      request.model,
    ];
    if (request.maxBackgroundProcesses !== undefined)
      intent.push({ maxBackgroundProcesses: request.maxBackgroundProcesses });
    if (request.maxBackgroundAgents !== undefined)
      intent.push({ maxBackgroundAgents: request.maxBackgroundAgents });
    if (request.permissionMode)
      intent.push({ permissionMode: request.permissionMode });
    if (request.allowResourceDelegation)
      intent.push({ allowResourceDelegation: true });
    if (request.projectResources)
      intent.push({ projectResources: request.projectResources });
    if (request.resources || concurrent)
      intent.push(request.resources, concurrent);
    if (request.codexServerMode)
      intent.push({ codexServerMode: request.codexServerMode });
    if (ownerContext !== undefined)
      intent.push({ ownerContext: id.parse(ownerContext) });
    return { cwd, intent };
  }

  control(
    input: z.infer<typeof controlSchema>,
    authorization?: AuthorizationOptions,
    canDispatch?: () => boolean,
    automationOrigin?: AutomationOrigin,
    supervisorConversationId?: string | null,
    supervisedFollowup?: SupervisedFollowup,
  ) {
    input = controlSchema.parse(input);
    if (input.action === "command")
      return this.runFiniteCommand(
        input,
        authorization,
        canDispatch,
        automationOrigin,
      );
    return this.controlConversation(
      input,
      undefined,
      authorization,
      canDispatch,
      automationOrigin,
      supervisorConversationId,
      supervisedFollowup,
    );
  }

  private runFiniteCommand(
    input: Extract<z.infer<typeof controlSchema>, { action: "command" }>,
    authorization?: AuthorizationOptions,
    canDispatch?: () => boolean,
    automationOrigin?: AutomationOrigin,
  ) {
    const { conversationId, operationId, ...command } = input;
    return this.mutate(
      "command",
      operationId,
      [conversationId, command],
      async () => {
        const funded = this.fundedWorker(conversationId);
        if (!funded) this.requireConversation(conversationId);
        const effect = z
          .object({
            effect: z.literal("turn"),
            quota_route: z.enum(["session", "unsupported"]).optional(),
          })
          .safeParse(
            await this.owner.inspectConversationCommandEffect?.(
              conversationId,
              command.commandName,
              command.arguments ?? "",
            ),
          );
        if (!effect.success)
          throw new ConversationError(
            "turn_meter_unsupported",
            "The native owner did not identify this command as one finite turn.",
          );
        const { quota, model, policyContext, mcpSnapshot, mcpInventory, wait } =
          await this.turnAdmission(
            conversationId,
            effect.data,
            this.mcpToolInventory || Boolean(funded && effect.data.quota_route),
          );
        return {
          conversationId,
          turnSpendCommand: command.commandName,
          quota: quota?.context,
          policyContext: {
            ...policyContext,
            command_name: command.commandName,
            command_effect: "turn",
          },
          dispatch: (
            key,
            decisionId,
            expectedNativeThread,
            expectedTurnPayer,
            _,
            _steering,
            expectedDelegatedSpend,
          ) =>
            this.owner.control(conversationId, key, {
              ...command,
              expectedModel: decisionId ? model : undefined,
              expectedQuota: decisionId ? quota?.evidence : undefined,
              expectedMcpSnapshot: decisionId ? mcpSnapshot : undefined,
              expectedMcpInventory: mcpInventory,
              requestWait: admittedRequestWait(wait, decisionId),
              expectedNativeThread,
              expectedTurnPayer,
              expectedDelegatedSpend,
            }),
        };
      },
      {
        authorization,
        canDispatch,
        automationOrigin,
        requirePolicyDecision: this.mcpToolInventory,
        recoverUnsubmitted: this.turnSpend !== undefined,
      },
    );
  }

  async resumeEvaluation(
    input: {
      operationId: string;
      conversationId: string;
      monitorId: string;
      evaluationId: string;
      revision: number;
      generation: number;
    },
    canDispatch: () => boolean,
    automationOrigin?: AutomationOrigin,
  ): Promise<ConversationOperation | undefined> {
    this.requireConversation(input.conversationId);
    const command = {
      action: "resume" as const,
      conversationId: input.conversationId,
      operationId: input.operationId,
    };
    const context = {
      source: "supervision",
      monitor_id: input.monitorId,
      evaluation_id: input.evaluationId,
      revision: input.revision,
      generation: input.generation,
    };
    if (this.journal.get(this.scope, input.operationId))
      return this.controlConversation(command, {
        context,
        canDispatch,
        automationOrigin,
      });
    if (!canDispatch()) return;
    const reading = await resumeQuotaContext(
      this.owner,
      input.conversationId,
      this.quotaMaxAge ?? 60,
    );
    if (reading.context.resume_mode !== "replacement" || !canDispatch()) return;
    const quota =
      this.quotaMaxAge === undefined
        ? {
            context: {
              resume_mode: "replacement",
              quota_state: "unconfigured",
            },
          }
        : reading;
    return this.controlConversation(command, {
      context,
      quota,
      canDispatch,
      automationOrigin,
    });
  }

  private controlConversation(
    input: z.infer<typeof controlSchema>,
    evaluation?: {
      context: NonNullable<GovernedOperation["context"]>;
      quota?: Awaited<ReturnType<typeof resumeQuotaContext>>;
      canDispatch: () => boolean;
      automationOrigin?: AutomationOrigin;
    },
    authorization?: AuthorizationOptions,
    canDispatch = evaluation?.canDispatch,
    automationOrigin = evaluation?.automationOrigin,
    supervisorConversationId?: string | null,
    supervisedFollowup?: SupervisedFollowup,
  ) {
    const { conversationId, operationId, ...command } =
      controlSchema.parse(input);
    const autoRelease =
      command.action === "queue" && command.autoRelease === true;
    if (
      autoRelease &&
      (command.mode !== "after_turn" ||
        evaluation ||
        !this.projectQueueScope() ||
        operationId.startsWith(SUPERVISION_OPERATION_PREFIX))
    )
      throw new ConversationError(
        "configuration",
        "Automatic delivery requires an enabled paired project and a guarded after-turn message.",
      );
    const attachmentOnly =
      command.action === "resume" && command.resumeMode === "attach";
    return this.mutate(
      command.action,
      operationId,
      [conversationId, command, ...(evaluation ? [evaluation.context] : [])],
      async () => {
        const worker =
          command.action === "steer" || command.action === "queue"
            ? this.fundedWorker(conversationId)
            : undefined;
        if (
          !worker ||
          (command.action === "queue" &&
            command.mode === "next_tool_completion" &&
            worker.launch?.provider !== "codex")
        )
          this.requireConversation(conversationId);
        const queueLaunch =
          command.action === "queue"
            ? this.turnLaunch(conversationId)
            : undefined;
        const queueWait =
          command.action === "queue" && command.mode === "after_turn"
            ? configuredRequestWait(Boolean(this.policy?.enforcementIdentity))
            : undefined;
        let answer: ReturnType<typeof verifiedResponse> | undefined;
        if (
          command.action === "answer" &&
          (this.policy?.enforcementIdentity ||
            process.env.CONDUCTOR_SENTINEL_CANCEL_UNANSWERED_SECONDS !==
              undefined ||
            process.env.CONDUCTOR_SENTINEL_RESPONSE_MAX_AGE_SECONDS !==
              undefined)
        ) {
          if (
            !this.owner.inspectConversationResponse ||
            !this.policy?.enforcementIdentity
          )
            throw new ConversationError(
              "policy_unavailable",
              "An enforcing policy and a worker with response inspection are required.",
            );
          answer = verifiedResponse(
            await this.owner.inspectConversationResponse(
              conversationId,
              command.requestId,
              command.response,
            ),
            command.requestId,
            true,
          );
          if (answer.effect === "model_compaction")
            throw new ConversationError(
              "policy_unavailable",
              "Use the Suite turn admission route for model compaction.",
            );
        }
        // A fork keeps its original launch grant through subsequent forks and restores.
        const guardFork = command.action === "fork" && this.mcpToolInventory;
        const origin =
          command.action === "fork" || command.action === "resume"
            ? this.journal.delegationParentStart(
                this.scope,
                this.owner.routeId,
                conversationId,
                guardFork ? "resources" : "access",
              )
            : undefined;
        const launch = origin?.launch;
        if (guardFork && launch?.provider !== "codex")
          throw new ConversationError(
            "resource_changed",
            "Restore the original managed Codex launch before a guarded fork.",
          );
        const forkInventory = guardFork
          ? await observeMcpToolInventory(this.owner, conversationId)
          : undefined;
        if (
          forkInventory &&
          launch?.runtimeResourceBinding &&
          !forkInventory.runtime_capabilities
        )
          throw new ConversationError(
            "resource_changed",
            "Verify the parent runtime before inheriting managed resources.",
          );
        const forkSnapshot = forkInventory?.runtime_capabilities
          ? verifiedLaunchSnapshot(
              origin,
              this.policy?.enforcementIdentity,
              forkInventory.runtime_capabilities,
            )
          : undefined;
        const limit = launch?.maxBackgroundAgents;
        const access =
          launch && (launch.permissionMode || limit !== undefined)
            ? {
                ...(launch.permissionMode && { mode: launch.permissionMode }),
                ...(limit !== undefined && { max_background_agents: limit }),
                ...(launch.maxBackgroundProcesses !== undefined && {
                  max_background_processes: launch.maxBackgroundProcesses,
                }),
                environment_id: launch.environmentId,
                cwd: launch.cwd,
              }
            : undefined;
        if (
          access &&
          (!this.policy?.enforcementIdentity ||
            !origin?.policyDecisionId ||
            !(this.owner instanceof ManagerHost) ||
            launch?.provider !== "codex")
        )
          throw new ConversationError(
            "authority_required",
            "Restore the enforcing Sentinel policy and the original pinned Codex launch.",
          );
        const continuationKey = () => {
          const digest = hash([
            this.scope,
            this.owner.routeId,
            operationId,
            conversationId,
          ]);
          if (evaluation && this.suiteSupervisorStartupKey)
            return this.suiteSupervisorStartupKey(digest, "resume");
          return `provider-${command.action}-${digest}`;
        };
        const continuation =
          command.action === "fork" ||
          (command.action === "resume" && !attachmentOnly)
            ? await this.providerStarts?.prepareContinuation(
                command.action,
                continuationKey(),
                this.owner,
                conversationId,
                this.journal.get(this.scope, operationId),
              )
            : undefined;
        const steeringAdmission =
          command.action === "steer" && this.policy?.enforcementIdentity
            ? this.quotaMaxAge === undefined
              ? await observeTurnAdmission(
                  this.owner,
                  conversationId,
                  undefined,
                )
              : await this.turnAdmission(
                  conversationId,
                  undefined,
                  false,
                  false,
                )
            : undefined;
        const steeringQuota = steeringAdmission?.quota;
        if (steeringQuota && !steeringQuota.evidence)
          throw new ConversationError(
            "quota_evidence_unavailable",
            "Restore current quota evidence before steering the active turn.",
          );
        const quota =
          steeringQuota ??
          continuation?.quota ??
          evaluation?.quota ??
          (attachmentOnly ||
          ((command.action === "resume" || command.action === "fork") &&
            this.policy &&
            this.quotaMaxAge !== undefined)
            ? await (command.action === "resume"
                ? resumeQuotaContext
                : forkQuotaContext)(
                this.owner,
                conversationId,
                this.quotaMaxAge ?? 60,
              )
            : undefined);
        if (
          access &&
          quota?.target &&
          (quota.target.provider !== "codex" ||
            quota.target.environmentId !== launch?.environmentId ||
            quota.target.cwd !== launch.cwd)
        )
          throw new ConversationError(
            "conflict",
            "The continuation target differs from the pinned Codex launch.",
          );
        if (command.action === "fork" || command.action === "resume")
          this.verifyQuotaTarget(conversationId, quota?.target);
        if (
          attachmentOnly &&
          (quota?.context.resume_mode !== "attach" || !quota.evidence)
        )
          throw new ConversationError(
            "resume_attachment_unavailable",
            "The owner could not verify a live attachment to the saved conversation.",
          );
        return {
          ...(command.action === "fork"
            ? { parentConversationId: conversationId }
            : { conversationId }),
          ...(command.action === "interrupt" || command.action === "steer"
            ? { turnId: command.turnId }
            : {}),
          preparedContinuation: continuation?.start,
          supervisorConversationId,
          policyContext: {
            ...(forkInventory && {
              ...mcpInventoryContext(forkInventory),
              provider: launch?.provider,
              environment_id: launch?.environmentId,
              working_directory: launch && hash(launch.cwd),
            }),
            ...(forkSnapshot && { runtime_launch_snapshot: forkSnapshot }),
            ...((access || continuation?.start || forkInventory) &&
              (command.action === "fork"
                ? { fork_parent_conversation_id: conversationId }
                : { resume_conversation_id: conversationId })),
            turn_id: "turnId" in command ? command.turnId : null,
            request_id: "requestId" in command ? command.requestId : null,
            queue_mode: "mode" in command ? command.mode : null,
            ...(autoRelease && { project_auto_release: true }),
            ...(command.action === "steer" &&
            (steeringAdmission ||
              supervisedFollowup ||
              this.supervisorTurnPreview ||
              this.owner instanceof ConnectConversationOwner)
              ? {
                  steering_text_digest: `sha256:${createHash("sha256").update(command.text).digest("hex")}`,
                }
              : {}),
            ...(command.action === "steer" &&
            (this.turnSpend || this.supervisorTurnPreview)
              ? { turn_budget_conversation_id: conversationId }
              : {}),
            ...(command.action === "steer" &&
              supervisedFollowup &&
              supervisorConversationId && {
                ...followupContext(
                  supervisedFollowup,
                  supervisorConversationId,
                ),
                target_turn_id: command.turnId,
              }),
            ...evaluation?.context,
            ...(answer && responseContext(answer)),
            ...(command.action === "fork" &&
              access &&
              origin?.policyDecisionId && {
                fork_launch_decision_id: origin.policyDecisionId,
              }),
            ...(origin?.forkDecisionId && {
              fork_decision_id: origin.forkDecisionId,
            }),
            ...(access &&
              launch &&
              origin?.policyDecisionId && {
                ...(access.mode && {
                  codex_access: { launch_decision_id: origin.policyDecisionId },
                  permission_mode: access.mode,
                }),
                ...(launch.maxBackgroundProcesses !== undefined && {
                  max_background_processes: launch.maxBackgroundProcesses,
                }),
                ...(limit !== undefined && {
                  max_background_agents: limit,
                  background_agent_grants: { launch: origin.policyDecisionId },
                }),
                provider: "codex",
                environment_id: launch.environmentId,
                working_directory: hash(launch.cwd),
              }),
            ...(steeringAdmission || quota
              ? { model: steeringAdmission?.model ?? quota?.model ?? null }
              : {}),
            ...(quota?.target
              ? {
                  provider: quota.target.provider,
                  environment_id: quota.target.environmentId,
                  working_directory: hash(quota.target.cwd),
                }
              : {}),
          },
          turnSpendSteering:
            command.action === "steer" && this.turnSpend
              ? { turn_id: command.turnId }
              : undefined,
          quota: quota?.context,
          dispatch: async (
            key,
            decisionId,
            expectedNativeThread,
            expectedTurnPayer,
            _,
            expectedSteering,
            expectedDelegatedSpend,
          ) => {
            if (command.action === "answer" && answer) {
              if (!decisionId)
                throw new ManagerHostError(
                  "policy_unavailable",
                  "Sentinel did not confirm the reviewed response.",
                );
              return this.owner.control(conversationId, key, {
                ...command,
                expectedResponse: answer,
              });
            }
            if (command.action === "steer") {
              if (steeringAdmission && !decisionId)
                throw new ManagerHostError(
                  "policy_unavailable",
                  "Steering requires a decision for the observed turn.",
                );
              return this.owner.control(conversationId, key, {
                ...command,
                ...(steeringAdmission?.model && {
                  expectedModel: steeringAdmission.model,
                }),
                ...(steeringQuota?.evidence && {
                  expectedQuota: steeringQuota.evidence,
                }),
                ...(expectedSteering && {
                  expectedSteering,
                  expectedNativeThread,
                  expectedTurnPayer,
                  expectedDelegatedSpend,
                }),
              });
            }
            if (access && !decisionId)
              throw new ManagerHostError(
                "policy_unavailable",
                "Sentinel did not confirm the original Codex grant.",
              );
            if (
              command.action === "resume" &&
              (access || ((attachmentOnly || decisionId) && quota?.evidence))
            )
              return this.owner.control(conversationId, key, {
                action: "resume",
                ...(access && { expectedCodexAccess: access }),
                ...(quota?.evidence && { expectedResume: quota.evidence }),
              });
            if (
              command.action === "fork" &&
              decisionId &&
              (access || quota?.evidence || forkInventory)
            )
              return this.owner.control(conversationId, key, {
                ...command,
                ...(forkInventory && {
                  expectedMcpInventory: forkInventory.digest,
                }),
                ...(forkSnapshot && { expectedResourceSnapshot: forkSnapshot }),
                ...(access && { expectedCodexAccess: access }),
                ...(quota?.evidence && { expectedFork: quota.evidence }),
              });
            if (command.action !== "queue" || !decisionId)
              return this.owner.control(conversationId, key, command);
            let queuePolicy: ConversationQueueGrant | undefined;
            try {
              queuePolicy =
                await this.policy?.inspectConversationQueueGrant?.(decisionId);
            } catch (error) {
              // No message has reached the owner. Preserve a definite refusal
              // so a retry cannot reclassify this key as an unknown delivery.
              throw new ManagerHostError(
                error instanceof SentinelPolicyError
                  ? error.code
                  : "policy_unavailable",
                "Sentinel could not confirm the queue grant before enqueue.",
              );
            }
            if (canDispatch && !canDispatch())
              throw new ManagerHostError(
                "authority_revoked",
                "The queue authority changed during admission.",
              );
            if (
              !queuePolicy &&
              command.mode === "after_turn" &&
              this.quotaMaxAge === undefined &&
              !this.mcpToolInventory &&
              !requiresDataRoute("conversation.queue") &&
              !queueLaunch
            ) {
              if (queueWait || this.turnSpend)
                throw new ManagerHostError(
                  "unsupported",
                  "Guarded after-turn delivery requires a bounded queue, inventory check or provider quota guard.",
                );
              return this.owner.control(conversationId, key, command);
            }
            const scope = this.queueAdmissionScope();
            if (!scope)
              throw new ManagerHostError(
                "unsupported",
                "The policy host cannot identify the guarded queue authority.",
              );
            if (!this.owner.inspectQueueAdmission || !this.owner.dispatchQueue)
              throw new ManagerHostError(
                "unsupported",
                "The conversation owner does not support guarded queue dispatch.",
              );
            const { autoRelease: _autoRelease, ...queued } = command;
            return this.owner.control(conversationId, key, {
              ...queued,
              admissionScope: workerQueueScope(
                scope,
                this.turnSpend?.queueAuthority,
              ),
              ...(!this.mcpToolInventory &&
              !queuePolicy &&
              this.quotaMaxAge === undefined &&
              command.mode === "after_turn" &&
              requiresDataRoute("conversation.queue")
                ? { requiredTurnEvidence: "data_route" as const }
                : !this.mcpToolInventory &&
                    !queuePolicy &&
                    this.quotaMaxAge === undefined &&
                    command.mode === "after_turn" &&
                    queueLaunch
                  ? { requiredTurnEvidence: "launch_grant" as const }
                  : {}),
              ...(this.mcpToolInventory && command.mode === "after_turn"
                ? {
                    requiredTurnEvidence:
                      this.quotaMaxAge === undefined
                        ? "mcp_inventory"
                        : "mcp_inventory_and_quota",
                  }
                : {}),
              ...(queuePolicy
                ? {
                    queuePolicy: {
                      ...queuePolicy,
                      require_quota: this.quotaMaxAge !== undefined,
                    },
                  }
                : {}),
            });
          },
        };
      },
      {
        canDispatch,
        authorization,
        automationOrigin,
        requirePolicyDecision:
          (command.action === "queue" && this.turnSpend !== undefined) ||
          (this.mcpToolInventory &&
            (command.action === "fork" ||
              (command.action === "queue" && command.mode === "after_turn"))),
        recoverUnsubmitted:
          (this.turnSpend !== undefined && command.action === "steer") ||
          (this.suiteChatContext?.source === "suite_chat_tool" &&
            command.action === "queue") ||
          (this.suiteChatContext?.source === "suite_chat_paired" &&
            (command.action === "queue" || command.action === "steer")),
      },
    );
  }

  capabilities(conversationId: string) {
    this.requireConversation(conversationId);
    return this.readWithPolicy("capabilities", conversationId, () =>
      this.owner.capabilities(conversationId),
    );
  }

  startNative(input: z.infer<typeof startNativeSchema>) {
    return this.launchNative(input);
  }

  private async nativeToolFingerprint(tool: NativeInventoryTool) {
    if (!this.nativeToolInventory) return;
    const fingerprint = await this.owner.inspectNativeToolFingerprint?.(tool);
    if (!fingerprint)
      throw new ConversationError(
        "tool_inventory",
        "The local broker could not confirm the active native tool.",
      );
    return fingerprint;
  }

  private launchNative(
    input: z.infer<typeof startNativeSchema>,
    concurrent?: boolean,
    providerBatch = false,
    authorization?: AuthorizationOptions,
  ) {
    const { operationId, ...request } = startNativeSchema.parse(input);
    const cwd = resolve(this.workspace, request.cwd);
    assertWithin(this.workspace, cwd);
    return this.mutate(
      "native-start",
      operationId,
      [{ ...request, cwd, concurrent }],
      async () => {
        const directory = await resolveWorkspaceDirectory(this.workspace, cwd);
        const entry = this.journal.get(this.scope, operationId);
        const key = `provider-terminal-${hash([this.scope, this.owner.routeId, operationId, request, cwd, concurrent])}`;
        const broker =
          this.owner instanceof ManagerHost &&
          !this.scopedConversationOwner &&
          !this.suiteChatContext &&
          (request.provider === "codex" || request.provider === "opencode")
            ? this.owner
            : undefined;
        const requirement = broker
          ? await this.providerStarts?.requirement(key)
          : undefined;
        const guarded = Boolean(
          entry?.providerStartAuthority ||
            requirement?.state === "required" ||
            (providerBatch && broker),
        );
        if (
          entry?.providerStartAuthority &&
          entry.providerStartAuthority !== this.providerStarts?.authority
        )
          throw new ConversationError(
            "authority_changed",
            "Recover the terminal with its original Sentinel authority.",
          );
        const settings =
          this.nativeLaunchSettings || guarded
            ? nativeLaunchSettingsSchema.parse(
                await this.owner.inspectNativeLaunchSettings?.({
                  ...request,
                  cwd: directory,
                }),
              )
            : undefined;
        const tool = "start_terminal_execution";
        const fingerprint = await this.nativeToolFingerprint(tool);
        const preparedQuota =
          this.policy && (this.quotaMaxAge !== undefined || guarded)
            ? await nativeQuotaContext(
                this.owner,
                { ...request, cwd: directory },
                this.quotaMaxAge ?? 120,
              )
            : undefined;
        let preparedContinuation: PreparedProviderStart | undefined;
        if (guarded) {
          if (
            !broker ||
            !settings ||
            !preparedQuota?.evidence ||
            !terminalPayerVerified(request.provider, preparedQuota.context)
          )
            throw new ConversationError(
              "provider_start_unavailable",
              "No verified payer for this terminal.",
            );
          preparedContinuation = await prepareTerminalStart(
            broker,
            {
              ...request,
              cwd: directory,
              concurrent,
              operationId: key,
              expectedLaunchSettings: settings,
              quotaEvidence: preparedQuota.evidence,
            },
            preparedQuota.context.quota_model,
            requirement?.state === "required"
              ? requirement.retained
              : undefined,
          );
        }
        return {
          launch: {
            provider: request.provider,
            environmentId: request.environmentId,
            cwd: directory,
          },
          policyContext: {
            profile: request.profile,
            model:
              preparedContinuation?.executable.model ?? request.model ?? null,
            argument_count: request.args?.length ?? 0,
            ...(settings && {
              source: "manager_sdk",
              native_arguments_digest: settings.arguments,
              native_environment_digest: settings.environment,
              native_launch_digest: settings.launch,
            }),
            concurrent: concurrent ?? false,
            ...(fingerprint && { tool, tool_fingerprint: fingerprint }),
          },
          quota: preparedQuota?.context,
          preparedContinuation,
          dispatch: (
            key,
            policyDecisionId,
            _thread,
            _payer,
            expectedStartRoute,
          ) =>
            this.owner.startNative({
              expectedStartRoute,
              ...request,
              operationId: key,
              cwd: directory,
              concurrent,
              quotaEvidence: policyDecisionId
                ? preparedQuota?.evidence
                : undefined,
              expectedToolFingerprint: fingerprint,
              expectedLaunchSettings: settings,
            }),
        };
      },
      { authorization },
    );
  }

  async inspectNative(executionId: string) {
    this.requireExecution(executionId);
    const tool = "inspect_terminal_execution";
    const fingerprint = this.accessPolicy
      ? await this.nativeToolFingerprint(tool)
      : undefined;
    return this.readWithPolicy(
      "inspect_native",
      executionId,
      () => this.owner.inspectNative(executionId, fingerprint),
      fingerprint ? { tool, tool_fingerprint: fingerprint } : {},
    );
  }

  async nativeOutput(executionId: string, fromOffset = 0, maxBytes = 65536) {
    this.requireExecution(executionId);
    const offset = z.int().nonnegative().parse(fromOffset);
    const limit = z.int().min(1).max(65536).parse(maxBytes);
    const tool = "read_terminal_output";
    const fingerprint = this.accessPolicy
      ? await this.nativeToolFingerprint(tool)
      : undefined;
    const page = await this.readWithPolicy(
      "read_native_output",
      executionId,
      () => this.owner.nativeOutput(executionId, offset, limit, fingerprint),
      {
        from_offset: offset,
        max_bytes: limit,
        ...(fingerprint && { tool, tool_fingerprint: fingerprint }),
      },
    );
    return checkedTerminalPage(page, offset, limit);
  }

  stopNative(input: z.infer<typeof nativeStopSchema>) {
    const { operationId, executionId } = nativeStopSchema.parse(input);
    return this.mutate("native-stop", operationId, [executionId], async () => {
      this.requireExecution(executionId);
      const tool = "stop_terminal_execution";
      const fingerprint = await this.nativeToolFingerprint(tool);
      return {
        executionId,
        policyContext: fingerprint
          ? { tool, tool_fingerprint: fingerprint }
          : undefined,
        dispatch: (key) => this.owner.stopNative(executionId, key, fingerprint),
      };
    });
  }

  async startParallel(input: z.input<typeof batchSchema>) {
    const request = batchSchema.parse(input);
    const digest = hash(["batch", request.concurrency, request.launches]);
    const previousBatch = this.journal.get(this.scope, request.operationId);
    if (previousBatch) {
      this.requireBatch(previousBatch, digest);
      await this.verifyReplayPrincipal(previousBatch);
    }
    const providerBatchKey = `provider-batch-${hash([
      this.scope,
      this.owner.routeId,
      request.operationId,
      digest,
    ])}`;
    const governedMember = ({
      mode,
      provider,
    }: (typeof request.launches)[number]) =>
      mode === "conversation"
        ? provider === "codex" ||
          (provider === "opencode" && !this.scopedConversationOwner)
        : (provider === "codex" || provider === "opencode") &&
          this.owner instanceof ManagerHost &&
          !this.scopedConversationOwner;
    const batchProviderAuthority =
      !previousBatch?.batchProviderAuthority &&
      (!previousBatch || previousBatch.status === "pending") &&
      this.providerStarts &&
      !this.suiteChatContext &&
      request.launches.some(governedMember) &&
      (await this.providerStarts.requirement(providerBatchKey))?.state ===
        "required"
        ? this.providerStarts.authority
        : undefined;
    const authority = this.policy?.enforcementIdentity;
    const review = (approvalId?: string) =>
      this.journal.launchApproval(
        "batch",
        this.scope,
        request.operationId,
        authority,
        hash([this.owner.routeId, digest]),
        approvalId,
      );
    const authorize = async (options?: AuthorizationOptions) =>
      (
        await this.authorize(
          "batch",
          request.operationId,
          digest,
          {
            policyContext: {
              concurrency: request.concurrency,
              count: request.launches.length,
            },
          },
          options,
        )
      ).decisionId;
    // Pending work must still satisfy the project cap. Reading completed
    // receipts must not consume another approval or start any new work.
    const admit = async () => {
      const retained = review();
      return authority
        ? authorizeReviewedOperation(authorize, retained, review)
        : authorize();
    };
    const policyDecisionId =
      !previousBatch || previousBatch.status === "pending"
        ? await admit()
        : undefined;
    if (batchProviderAuthority && !policyDecisionId)
      throw new ConversationError(
        "policy_unavailable",
        "Sentinel did not authorize the provider-governed batch.",
      );
    const ownerOperationId = previousBatch?.ownerOperationId ?? randomUUID();
    const { created, entry: claimed } = this.journal.claim({
      kind: "batch",
      operationId: request.operationId,
      scope: this.scope,
      digest,
      routeId: this.owner.routeId,
      ownerOperationId,
      memberOperationIds: request.launches.map((member, index) => {
        const parent =
          batchProviderAuthority && governedMember(member)
            ? providerBatchKey
            : ownerOperationId;
        return `batch-${hash([parent, index])}`;
      }),
      status: "pending",
      policyDecisionId,
      batchPolicyAuthority: policyDecisionId
        ? this.policy?.enforcementIdentity
        : undefined,
      batchProviderAuthority,
    });
    this.requireBatch(claimed, digest);
    if (
      !created &&
      claimed.policyDecisionId !== previousBatch?.policyDecisionId
    )
      await this.verifyReplayPrincipal(claimed);
    const reviews = this.journal.batchReviews(claimed, authority);
    const entry =
      batchProviderAuthority &&
      policyDecisionId &&
      !claimed.batchProviderAuthority
        ? this.journal.pinBatchProviderAuthority(
            claimed,
            batchProviderAuthority,
            policyDecisionId,
          )
        : claimed;
    if (entry !== claimed) this.requireBatch(entry, digest);
    const memberKeys = entry.memberOperationIds;
    if (!memberKeys || memberKeys.length !== request.launches.length) {
      throw new ConversationError(
        "operation_state",
        "The recorded batch is missing its member keys.",
      );
    }

    const members: BatchMember[] = [];
    // Advance a wave only once its accepted or rejected receipts are confirmed.
    // Concurrent callers therefore share the same bounded set of child keys.
    for (
      let offset = 0;
      offset < request.launches.length;
      offset += request.concurrency
    ) {
      if (offset > 0 && authority && entry.status === "pending") await admit();
      // A caller can close the journal immediately on failure. Finish every
      // dispatch already started in this wave before returning an error.
      const results = await Promise.allSettled(
        request.launches
          .slice(offset, offset + request.concurrency)
          .map(async ({ mode, ...launch }, index): Promise<BatchMember> => {
            const operationId = memberKeys[offset + index];
            if (!operationId)
              throw new ConversationError(
                "operation_state",
                "The recorded batch member key is missing.",
              );
            const rejectedDigest = hash(["rejected-batch-member", launch]);
            const previous = this.journal.get(this.scope, operationId);
            if (previous?.digest === rejectedDigest) return operation(previous);
            if (previous?.providerStartAuthority) {
              const withdrawn =
                await this.providerStarts?.withdrawBatchMember(previous);
              if (withdrawn) return operation(withdrawn);
            }
            const approvalId = reviews.get(operationId);
            const authorization = approvalId
              ? {
                  recoverApproval: { approvalId, revalidate: true },
                  onApproved: (confirmed: string) => {
                    if (confirmed !== approvalId)
                      throw new ConversationError(
                        "authority_changed",
                        "Recover the original batch member approval.",
                      );
                  },
                }
              : undefined;
            try {
              if (mode === "conversation") {
                return await this.launchConversation(
                  startConversationSchema.parse({ ...launch, operationId }),
                  {
                    concurrent: true,
                    providerBatch: Boolean(entry.batchProviderAuthority),
                    authorization,
                  },
                );
              }
              return await this.launchNative(
                startNativeSchema.parse({ ...launch, operationId }),
                true,
                Boolean(entry.batchProviderAuthority),
                authorization,
              );
            } catch (error) {
              if (
                authority &&
                error instanceof SentinelPolicyError &&
                error.code === "policy_approval_required" &&
                error.decision?.effect === "REQUIRE_APPROVAL" &&
                error.decision.approval_id &&
                (error.decision.decision_id ||
                  error.decision.approval_id === approvalId)
              ) {
                const review = error.decision.approval_id;
                this.journal.retainBatchReview(
                  entry,
                  operationId,
                  authority,
                  review,
                );
                return {
                  operationId,
                  kind: mode === "native" ? "native-start" : "start",
                  status: "pending",
                  approvalId: review,
                  ownerOperationId: previous?.ownerOperationId ?? null,
                  ownerAttemptId: null,
                  launch: null,
                  conversationId: null,
                  parentConversationId: null,
                  executionId: null,
                  resourceSnapshotRef: null,
                  memberOperationIds: null,
                  turnId: null,
                  error: {
                    code: error.code,
                    message:
                      "Sentinel is waiting for this batch member's review.",
                  },
                };
              }
              const rejection = batchRejection(error, approvalId);
              if (previous && rejection?.policyDecisionId) {
                const withdrawn =
                  await this.providerStarts?.withdrawBatchMember(
                    previous,
                    rejection.policyDecisionId,
                  );
                if (withdrawn) return operation(withdrawn);
              }
              if (!previous && rejection) {
                return operation(
                  this.journal.claim({
                    operationId,
                    scope: this.scope,
                    digest: rejectedDigest,
                    ...rejection,
                    kind: mode === "native" ? "native-start" : "start",
                    routeId: this.owner.routeId,
                    ownerOperationId: randomUUID(),
                    status: "failed",
                  }).entry,
                );
              }
              throw error;
            }
          }),
      );
      const wave = results.map((result) => {
        if (result.status === "rejected") throw result.reason;
        return result.value;
      });
      members.push(...wave);
      if (
        wave.some(
          (member) =>
            member.status === "pending" || member.status === "uncertain",
        )
      ) {
        return { batch: operation(entry), members };
      }
    }
    return {
      batch: operation(this.journal.finish(entry, { status: "completed" })),
      members,
    };
  }

  send(
    input: SendConversation,
    canDispatch?: () => boolean,
    automationOrigin?: AutomationOrigin,
    supervisorConversationId?: string | null,
    supervisedFollowup?: SupervisedFollowup,
  ): Promise<ConversationOperation> {
    const request = sendConversationSchema.parse(input);
    return this.mutate(
      "send",
      request.operationId,
      [request.conversationId, request.text],
      async () => {
        if (!this.fundedWorker(request.conversationId))
          this.requireConversation(request.conversationId);
        const { quota, model, policyContext, mcpSnapshot, mcpInventory, wait } =
          await this.turnAdmission(request.conversationId);
        return {
          launch: null,
          conversationId: request.conversationId,
          supervisorConversationId,
          policyContext:
            supervisedFollowup && supervisorConversationId
              ? {
                  ...policyContext,
                  ...followupContext(
                    supervisedFollowup,
                    supervisorConversationId,
                  ),
                  followup_text_digest: `sha256:${createHash("sha256").update(request.text).digest("hex")}`,
                }
              : policyContext,
          quota: quota?.context,
          dispatch: (
            operationId,
            decisionId,
            expectedNativeThread,
            expectedTurnPayer,
            _,
            _steering,
            expectedDelegatedSpend,
          ) =>
            this.owner.send({
              ...request,
              operationId,
              ...(model && decisionId ? { expectedModel: model } : {}),
              ...(quota?.evidence && decisionId
                ? { expectedQuota: quota.evidence }
                : {}),
              ...(mcpSnapshot && decisionId
                ? { expectedMcpSnapshot: mcpSnapshot }
                : {}),
              ...(mcpInventory ? { expectedMcpInventory: mcpInventory } : {}),
              ...(wait && {
                requestWait: admittedRequestWait(wait, decisionId),
              }),
              ...(expectedNativeThread ? { expectedNativeThread } : {}),
              ...(expectedTurnPayer ? { expectedTurnPayer } : {}),
              ...(expectedDelegatedSpend ? { expectedDelegatedSpend } : {}),
            }),
        };
      },
      {
        canDispatch,
        automationOrigin,
        recoverUnsubmitted: this.turnSpend !== undefined,
        requirePolicyDecision: this.mcpToolInventory,
      },
    );
  }

  dispatchQueue(input: z.infer<typeof dispatchQueueSchema>) {
    return this.releaseQueue(input);
  }

  dispatchDelegationQueue(input: z.infer<typeof dispatchQueueSchema>) {
    return this.dispatchFollowupQueue("delegation", input);
  }

  dispatchSupervisedQueue(input: z.infer<typeof dispatchQueueSchema>) {
    return this.dispatchFollowupQueue("supervision", input);
  }

  private async dispatchFollowupQueue(
    kind: "delegation" | "supervision",
    input: z.infer<typeof dispatchQueueSchema>,
  ) {
    const request = dispatchQueueSchema.parse(input);
    const queued = this.journal.get(this.scope, request.queueOperationId);
    if (
      !queued ||
      queued.routeId !== this.owner.routeId ||
      queued.conversationId !== request.conversationId ||
      (kind === "supervision"
        ? !this.supervisedQueueAuthority ||
          queued.kind !== "queue" ||
          !request.queueOperationId.startsWith(SUPERVISION_OPERATION_PREFIX)
        : !this.followupAuthority ||
          (queued.kind !== "peer-message" &&
            queued.kind !== "parent-notification"))
    )
      throw new ConversationError(
        "not_found",
        kind === "supervision"
          ? "No supervised follow-up in this conversation scope."
          : "No delegated follow-up in this conversation scope.",
      );
    return this.releaseQueue(request);
  }

  // The supervision journal owns the enqueue. This host can only charge and
  // deliver the particular release that the monitor already authorized.
  dispatchSupervisedChatQueue(
    input: SupervisedChatDispatch & {
      conversationId: string;
      operationId: string;
    },
  ) {
    const { conversationId, operationId, ...handoff } = input;
    if (
      !this.turnSpend ||
      this.suiteChatContext?.source !== "suite_chat" ||
      this.supervisedChatOperation !== operationId
    )
      throw new ConversationError(
        "unsupported",
        "Use the original local metered supervision route.",
      );
    return this.releaseQueue(
      {
        conversationId,
        operationId,
        queueOperationId: `supervision:${hash(handoff)}`,
      },
      undefined,
      handoff,
    );
  }

  private async queueSource(
    conversationId: string,
    queueOperationId: string,
    automatic?: QueueRelease,
  ) {
    const scope = this.queueAdmissionScope();
    if (!scope)
      throw new ConversationError(
        "unsupported",
        "Guarded queue dispatch requires the original Sentinel configuration.",
      );
    let enqueue = this.journal.get(this.scope, queueOperationId);
    if (
      !enqueue ||
      enqueue.routeId !== this.owner.routeId ||
      enqueue.conversationId !== conversationId
    )
      throw new ConversationError(
        "not_found",
        "No accepted queue operation in this conversation scope.",
      );
    this.requireQueueMeter(enqueue);
    const workerScope = workerQueueScope(scope, enqueue.queueMeterAuthority);
    const followup =
      enqueue.kind === "peer-message" || enqueue.kind === "parent-notification";
    if (enqueue.kind !== "queue" && (!followup || !this.followupAuthority))
      throw new ConversationError(
        "not_found",
        "No guarded follow-up in this conversation scope.",
      );
    if (!followup && !this.fundedWorker(conversationId))
      this.requireConversation(conversationId);
    const verifyFollowup = followup ? this.followupAuthority : undefined;
    const source = await verifyFollowup?.(queueOperationId);
    const supervised =
      enqueue.kind === "queue" &&
      queueOperationId.startsWith(SUPERVISION_OPERATION_PREFIX);
    const verifySupervisor = supervised
      ? this.supervisedQueueAuthority
      : undefined;
    if (supervised && !verifySupervisor)
      throw new ConversationError(
        "unsupported",
        "Use the Conductor host that can verify the original supervision action.",
      );
    if (
      !source &&
      automatic &&
      (enqueue.status === "pending" || enqueue.status === "uncertain")
    ) {
      enqueue = await this.reconcile(enqueue);
      if (enqueue.status === "pending" || enqueue.status === "uncertain")
        throw new ConversationError(
          "queue_enqueue_unconfirmed",
          "The original enqueue has no confirmed receipt yet.",
        );
    }
    const queueId = source?.queueId ?? enqueue.ownerAttemptId;
    if (!queueId || (!source && enqueue.status !== "accepted"))
      throw new ConversationError(
        "not_found",
        "No accepted queue operation in this conversation scope.",
      );
    const supervision = await verifySupervisor?.(queueOperationId);
    if (supervision) {
      const { conversationId: target, ...request } = supervision.request;
      const digest = hash(["queue", [target, { action: "queue", ...request }]]);
      if (digest !== enqueue.digest || target !== conversationId)
        throw new ConversationError(
          "authority_revoked",
          "The queued operation no longer matches the original supervision action.",
        );
    }
    return {
      queueId,
      workerScope,
      enqueueDecisionId: enqueue.policyDecisionId,
      source,
      supervision,
      verifyFollowup,
      verifySupervisor,
    };
  }

  private releaseQueue(
    input: z.infer<typeof dispatchQueueSchema>,
    automatic?: QueueRelease,
    handoff?: SupervisedChatDispatch,
  ) {
    const { conversationId, operationId, queueOperationId } =
      dispatchQueueSchema.parse(input);
    const queued = this.journal.get(this.scope, queueOperationId);
    const automationOrigin =
      queued?.kind === "queue" &&
      queued.routeId === this.owner.routeId &&
      queued.conversationId === conversationId
        ? (queued.automationOrigin ?? undefined)
        : undefined;
    return this.mutate(
      "queue-dispatch",
      operationId,
      [conversationId, queueOperationId],
      async () => {
        const {
          queueId,
          workerScope,
          enqueueDecisionId,
          source,
          supervision,
          verifyFollowup,
          verifySupervisor,
        } = handoff
          ? {
              queueId: handoff.queueId,
              workerScope: handoff.admissionScope,
              enqueueDecisionId: handoff.queuePolicyDecisionId ?? null,
              source: undefined,
              supervision: undefined,
              verifyFollowup: undefined,
              verifySupervisor: undefined,
            }
          : await this.queueSource(conversationId, queueOperationId, automatic);
        const owner = this.owner;
        if (!owner.inspectQueueAdmission || !owner.dispatchQueue)
          throw new ConversationError(
            "unsupported",
            "The conversation owner does not support guarded queue dispatch.",
          );
        const parsed = queueAdmission.safeParse(
          await owner.inspectQueueAdmission(conversationId, queueId),
        );
        if (!parsed.success)
          throw new ConversationError(
            "receipt_mismatch",
            "The owner did not return valid queue admission evidence.",
          );
        const ready = parsed.data;
        if (
          handoff &&
          (ready.revision !== handoff.expectedRevision ||
            ready.queue_policy_decision_id !== handoff.queuePolicyDecisionId)
        )
          throw new ConversationError(
            "queue_changed",
            "The supervised queue changed before Chat admission.",
          );
        const dispatchQueued = owner.dispatchQueue.bind(owner);
        if (ready.queue_id !== queueId || ready.admission_scope !== workerScope)
          throw new ConversationError(
            "unauthorized",
            "The queue belongs to a different admission authority.",
          );
        const textDigest =
          source?.textDigest ?? (supervision && hash(supervision.request.text));
        if (textDigest && ready.text_digest !== `sha256:${textDigest}`)
          throw new ConversationError(
            "authority_revoked",
            "The queued message no longer matches the authorized follow-up.",
          );
        if (ready.status === "delivered" || ready.status === "removed")
          throw new ConversationError(
            "queue_settled",
            "The guarded queue item is already settled.",
          );
        if (ready.status === "expired")
          throw new ConversationError(
            "queue_expired",
            "The queued message expired before delivery.",
          );
        if (
          ready.required_turn_evidence === "data_route" &&
          !requiresDataRoute("conversation.queue_dispatch")
        )
          throw new ConversationError(
            "policy_unavailable",
            "Restore conversation data routes before releasing this queue.",
          );
        if (
          ready.required_turn_evidence === "launch_grant" &&
          !this.turnLaunch(conversationId)
        )
          throw new ConversationError(
            "authority_required",
            "Restore the original launch grant to release this queue.",
          );
        const bounded = ready.queue_policy_decision_id !== undefined;
        if (bounded && ready.queue_policy_decision_id !== enqueueDecisionId)
          throw new ConversationError(
            "receipt_mismatch",
            "The owner returned a different queue policy decision.",
          );
        const steering = ready.mode === "next_tool_completion";
        const toolCompletion = steering ? ready.tool_completion : undefined;
        if (
          supervision &&
          (ready.mode ?? "after_turn") !== supervision.request.mode
        )
          throw new ConversationError(
            "authority_revoked",
            "The queued delivery mode changed after supervision admission.",
          );
        if (steering && !toolCompletion)
          throw new ConversationError(
            "receipt_mismatch",
            "The owner did not identify the captured tool completion.",
          );
        if (ready.target_ended)
          throw new ConversationError(
            "queue_target_ended",
            "The original guidance turn has ended.",
          );
        if (!ready.ready)
          throw new ConversationError(
            steering ? "queue_waiting_tools" : "busy",
            "The guarded queue item is not ready for dispatch.",
          );
        const fundedFollowup = source?.context.delegation_funded === true;
        if (fundedFollowup && !this.turnSpend)
          throw new ConversationError(
            "turn_budget_unavailable",
            "Configure the original project's conversation turn meter to release funded guidance.",
          );
        if (
          ready.required_turn_evidence === "mcp_inventory_and_quota" &&
          this.quotaMaxAge === undefined
        )
          throw new ConversationError(
            "quota_evidence_unavailable",
            "Restore quota freshness checks before reviewing this queued turn.",
          );
        if (
          !steering &&
          !bounded &&
          this.quotaMaxAge === undefined &&
          !this.mcpToolInventory &&
          ready.required_turn_evidence === undefined
        )
          throw new ConversationError(
            "unsupported",
            "After-turn delivery requires the original quota configuration.",
          );
        const { quota, model, policyContext, mcpSnapshot, mcpInventory, wait } =
          await this.turnAdmission(
            conversationId,
            undefined,
            !steering &&
              (this.mcpToolInventory ||
                ready.required_turn_evidence === "mcp_inventory" ||
                ready.required_turn_evidence === "mcp_inventory_and_quota"),
            !steering,
          ).catch((error: unknown) => {
            if (error instanceof FundedProviderWait && ready.expires_at)
              throw new FundedProviderWait(
                error.retryAfterSeconds,
                Date.parse(ready.expires_at),
              );
            throw error;
          });
        if (
          this.suiteChatContext?.source === "suite_chat_paired" &&
          this.suiteChatContext.provider === "opencode" &&
          (steering ||
            !quota?.target ||
            !quota.evidence ||
            quota.context.quota_spending_cap_source !==
              "openrouter_current_key")
        )
          throw new ConversationError(
            "quota_evidence_unavailable",
            "The paired queue requires the current OpenRouter key and session.",
          );
        const turnSpendQueue = this.turnSpend
          ? { queue_id: queueId, queue_revision: ready.revision }
          : undefined;
        return {
          conversationId,
          resourceId: queueId,
          supervisorConversationId: supervision
            ? typeof supervision.context.supervisor_conversation_id === "string"
              ? supervision.context.supervisor_conversation_id
              : null
            : undefined,
          turnSpendQueue,
          turnSpendSteering: this.turnSpend ? toolCompletion : undefined,
          policyContext: {
            ...policyContext,
            queue_id: queueId,
            queue_revision: ready.revision,
            queue_text_digest: ready.text_digest,
            queue_policy_decision_id: enqueueDecisionId,
            ...(automatic &&
              this.owner instanceof ConnectConversationOwner && {
                project_auto_release: true,
              }),
            ...(turnSpendQueue || (supervision && this.supervisorTurnPreview)
              ? {
                  queue_mode: steering ? "next_tool_completion" : "after_turn",
                  turn_budget_conversation_id: conversationId,
                }
              : {}),
            ...(ready.expires_at ? { queue_expires_at: ready.expires_at } : {}),
            ...(toolCompletion
              ? {
                  queue_mode: ready.mode,
                  turn_id: toolCompletion.turn_id,
                  queue_tools_digest: toolCompletion.tools_digest,
                }
              : {}),
            ...source?.context,
            ...supervision?.context,
          },
          quota: quota?.context,
          dispatch: async (
            key,
            decisionId,
            expectedNativeThread,
            expectedTurnPayer,
            _,
            expectedSteering,
            expectedDelegatedSpend,
          ) => {
            if (
              !decisionId ||
              (this.quotaMaxAge !== undefined && !quota?.evidence)
            )
              throw new ManagerHostError(
                "quota_evidence_unavailable",
                "The queued turn requires verified quota and an enforced policy decision.",
              );
            if (verifyFollowup || verifySupervisor) {
              try {
                if (
                  (verifyFollowup &&
                    hash(await verifyFollowup(queueOperationId)) !==
                      hash(source)) ||
                  (verifySupervisor &&
                    hash(await verifySupervisor(queueOperationId)) !==
                      hash(supervision))
                )
                  throw new ConversationError(
                    "state_changed",
                    "Follow-up authority changed during dispatch admission.",
                  );
              } catch (error) {
                if (error instanceof ConversationError)
                  throw new ManagerHostError(error.code, error.message);
                if (error instanceof ManagerHostError && !error.uncertain)
                  throw error;
                throw new ManagerHostError(
                  "host_unavailable",
                  "Follow-up authority could not be confirmed.",
                );
              }
            }
            return dispatchQueued({
              conversationId,
              queueId,
              operationId: key,
              expectedRevision: ready.revision,
              admissionScope: workerScope,
              ...(model && { expectedModel: model }),
              expectedQuota: quota?.evidence,
              expectedMcpSnapshot: mcpSnapshot,
              expectedMcpInventory: mcpInventory,
              requestWait: admittedRequestWait(wait, decisionId),
              toolCompletion,
              policyDecisionId: decisionId,
              followupSource: source?.binding,
              expectedNativeThread,
              expectedTurnPayer,
              expectedSteering,
              expectedDelegatedSpend,
            });
          },
        };
      },
      {
        automationOrigin,
        recoverUnsubmitted:
          automatic !== undefined || this.turnSpend !== undefined,
        authorization: automatic?.approvalId
          ? {
              recoverApproval: {
                approvalId: automatic.approvalId,
                revalidate: true,
              },
            }
          : undefined,
      },
    );
  }

  private projectQueueScope() {
    if (
      !(this.owner instanceof ConnectConversationOwner) ||
      process.env.SUITE_CONDUCTOR_PROJECT_AUTO_RELEASE !== "1" ||
      this.quotaMaxAge === undefined
    )
      return;
    return this.queueAdmissionScope();
  }

  nextProjectQueue() {
    const admission = this.projectQueueScope();
    if (!admission)
      throw new ConversationError(
        "configuration",
        "Enable guarded paired project queues before scanning.",
      );
    return (
      this.journal.nextProjectQueue(
        this.scope,
        this.owner.routeId,
        admission,
        Date.now(),
        this.turnSpend?.queueAuthority,
      ) ?? null
    );
  }

  reconcileQueue(project?: ProjectQueueTarget) {
    return this.reconcileEligibleQueue(project, false);
  }

  reconcileSupervisedQueue() {
    return this.reconcileEligibleQueue(undefined, true);
  }

  private async reconcileEligibleQueue(
    project: ProjectQueueTarget | undefined,
    supervisionOnly: boolean,
  ) {
    if (supervisionOnly && !this.supervisedQueueAuthority)
      return { checked: 0 };
    const scope =
      this.owner instanceof ConnectConversationOwner
        ? project && this.projectQueueScope()
        : !project && this.queueAdmissionScope();
    if (
      !scope ||
      !this.policy ||
      !this.owner.inspectQueueAdmission ||
      !this.owner.dispatchQueue
    )
      return { checked: 0 };
    if (this.reconcilingQueue) return { checked: 0 };
    this.reconcilingQueue = true;
    try {
      return await reconcileQueueReleases(
        this.journal,
        this.scope,
        this.owner.routeId,
        scope,
        this.policy,
        { ...this.queueAuthorities(), project, supervisionOnly },
        (release) =>
          this.releaseQueue(
            {
              conversationId: release.conversationId,
              operationId: release.dispatchKey,
              queueOperationId: release.queueOperationId,
            },
            release,
          ),
        async (release) => {
          const enqueue = this.journal.get(
            this.scope,
            release.queueOperationId,
          );
          if (!enqueue?.ownerAttemptId || !enqueue.conversationId) return;
          try {
            const observation = queueAdmission.safeParse(
              await this.owner.inspectQueueAdmission?.(
                enqueue.conversationId,
                enqueue.ownerAttemptId,
              ),
            );
            if (
              observation.success &&
              observation.data.queue_id === enqueue.ownerAttemptId &&
              observation.data.admission_scope ===
                workerQueueScope(scope, enqueue.queueMeterAuthority)
            ) {
              if (observation.data.status === "expired") return "expired";
              if (observation.data.mode === "next_tool_completion")
                return observation.data.target_ended ? "ended" : "active";
            }
          } catch {
            // Keep the approval when the companion or the worker is unavailable.
          }
        },
      );
    } finally {
      this.reconcilingQueue = false;
    }
  }

  nextQueueCheck() {
    if (this.owner instanceof ConnectConversationOwner) return null;
    const scope = this.queueAdmissionScope();
    if (
      !scope ||
      !this.owner.inspectQueueAdmission ||
      !this.owner.dispatchQueue
    )
      return null;
    return this.journal.nextQueueCheck(
      this.scope,
      this.owner.routeId,
      scope,
      this.queueAuthorities(),
    );
  }

  queueReviews() {
    const scope = this.queueAdmissionScope();
    return scope
      ? this.journal.queueReviews(this.scope, this.owner.routeId, scope)
      : [];
  }

  private requireQueueMeter(entry: JournalEntry) {
    if (
      (entry.queueMeterAuthority != null ||
        (this.owner instanceof ConnectConversationOwner &&
          (entry.kind === "queue" || entry.kind === "queue-dispatch"))) &&
      (entry.queueMeterAuthority ?? undefined) !==
        this.turnSpend?.queueAuthority
    )
      throw new ConversationError(
        "turn_budget_unavailable",
        "Restore the original turn meter and estimates to release this message.",
      );
  }

  private queueAuthorities() {
    return {
      delegation: Boolean(this.followupAuthority),
      supervision: Boolean(this.supervisedQueueAuthority),
      meter: this.turnSpend?.queueAuthority,
    };
  }

  startQueueReconciler() {
    if (
      this.queueTimer ||
      !this.queueAdmissionScope() ||
      !this.owner.inspectQueueAdmission ||
      !this.owner.dispatchQueue
    )
      return;
    const tick = () => {
      const next = this.nextQueueCheck();
      if (next === null || next > Date.now()) return;
      void this.reconcileQueue().catch(() => {
        // The journal retains the attempt for retry on the next poll.
      });
    };
    this.queueTimer = setInterval(tick, 500);
    this.queueTimer.unref();
    tick();
  }

  private queueAdmissionScope() {
    return queueAdmissionScope(
      this.policy?.enforcementIdentity,
      this.scope,
      this.owner.routeId,
    );
  }

  private verifyQuotaTarget(
    conversationId: string,
    target?: { provider: string; environmentId: string; cwd: string },
  ) {
    // Companion paths belong to the remote workspace. Suite Chat uses
    // its own captured launch identity. Compare only local journal origins.
    if (
      !target ||
      !this.policy?.enforcementIdentity ||
      this.suiteChatContext ||
      this.owner instanceof ConnectConversationOwner
    )
      return;
    const original = this.journal.delegationParentStart(
      this.scope,
      this.owner.routeId,
      conversationId,
      "quota",
    );
    if (!original && this.scopedConversationOwner) return;
    const launch = original?.launch;
    if (
      !launch ||
      target.provider !== launch.provider ||
      target.environmentId !== launch.environmentId ||
      target.cwd !== launch.cwd
    )
      throw new ConversationError(
        "quota_evidence_changed",
        "The live quota target does not match the original provider, environment and workspace.",
      );
  }

  private async turnAdmission(
    conversationId: string,
    command?: { quota_route?: "session" | "unsupported" },
    verifyToolInventory = this.mcpToolInventory,
    startsTurn = true,
  ) {
    const wait = startsTurn
      ? configuredRequestWait(Boolean(this.policy?.enforcementIdentity))
      : undefined;
    const [admission, mcp, inventory] = await Promise.all([
      this.policy
        ? observeTurnAdmission(this.owner, conversationId, this.quotaMaxAge)
        : { model: undefined, quota: undefined },
      this.policy && this.mcpReadiness
        ? this.observeMcpReadiness(conversationId)
        : undefined,
      verifyToolInventory
        ? observeMcpToolInventory(this.owner, conversationId)
        : undefined,
    ]);
    const pairedLaunch =
      this.suiteChatContext?.source === "suite_chat_paired" && startsTurn
        ? this.journal.pairedChatLaunch(
            this.scope,
            this.owner.routeId,
            conversationId,
            Boolean(inventory?.runtime_capabilities),
          )
        : undefined;
    const launchSnapshot = inventory?.runtime_capabilities
      ? verifiedLaunchSnapshot(
          this.suiteChatContext
            ? (pairedLaunch ??
                this.journal.suiteChatLaunch(
                  this.scope,
                  this.owner.routeId,
                  conversationId,
                ))
            : this.journal.delegationParentStart(
                this.scope,
                this.owner.routeId,
                conversationId,
                "resources",
              ),
          this.policy?.enforcementIdentity,
          inventory.runtime_capabilities,
          this.suiteChatContext,
        )
      : undefined;
    let { quota, model } = admission;
    this.verifyQuotaTarget(conversationId, quota?.target);
    if (
      this.owner instanceof ConnectConversationOwner &&
      this.owner.projectTarget.provider
    ) {
      const project = this.owner.projectTarget;
      if (
        !quota?.evidence ||
        quota.context.quota_spending_cap_source !== "openrouter_current_key" ||
        !quota.target ||
        quota.target.provider !== project.provider ||
        quota.target.environmentId !== project.environmentId ||
        quota.target.cwd !== project.cwd ||
        model !== project.model
      )
        throw new ConversationError(
          "quota_evidence_changed",
          "The paired project model or OpenRouter evidence changed.",
        );
    }
    if (
      this.suiteChatContext?.source === "suite_chat_paired" &&
      quota?.target &&
      (quota.target.provider !== this.suiteChatContext.provider ||
        quota.target.environmentId !== this.suiteChatContext.environment_id ||
        hash(quota.target.cwd) !== this.suiteChatContext.working_directory)
    )
      throw new ConversationError(
        "conflict",
        "The live turn evidence does not match the saved companion conversation.",
      );
    if (
      command &&
      command.quota_route !== "session" &&
      quota?.target?.provider === "opencode"
    ) {
      quota = { target: quota.target, context: { quota_state: "unsupported" } };
      model = undefined;
    }
    return {
      model,
      quota,
      wait,
      mcpSnapshot: mcp?.snapshot ?? undefined,
      mcpInventory: inventory?.digest,
      policyContext: {
        model: model ?? null,
        ...(wait && { cancel_unanswered_seconds: wait }),
        provider:
          quota?.target?.provider ??
          inventory?.runtime_capabilities?.provider ??
          null,
        environment_id: quota?.target?.environmentId ?? null,
        working_directory: quota?.target ? hash(quota.target.cwd) : null,
        ...(mcp && {
          mcp_readiness: mcp.state,
          mcp_required_servers: mcp.required,
          mcp_connected_servers: mcp.connected,
          mcp_snapshot_digest: mcp.snapshot,
        }),
        ...(inventory && mcpInventoryContext(inventory)),
        ...(launchSnapshot && { runtime_launch_snapshot: launchSnapshot }),
      },
    };
  }

  private async observeMcpReadiness(conversationId: string) {
    const unavailable = {
      state: "unavailable",
      required: null,
      connected: null,
      snapshot: null,
    } as const;
    if (!this.owner.inspectConversationMcpReadiness)
      return { ...unavailable, state: "unsupported" } as const;
    try {
      return mcpReadinessSchema.parse(
        await this.owner.inspectConversationMcpReadiness(conversationId),
      );
    } catch (error) {
      return error instanceof ManagerHostError && error.code === "unsupported"
        ? ({ ...unavailable, state: "unsupported" } as const)
        : unavailable;
    }
  }

  async inspectOperation(operationId: string): Promise<ConversationOperation> {
    const entry = this.requireOperation(operationId);
    await this.authorizeRead("inspect_operation", entry.operationId, {
      operation_kind: entry.kind,
    });
    return this.observeOperation(entry);
  }

  operationOrigin(operationId: string) {
    const entry = this.journal.get(this.scope, id.parse(operationId));
    return entry?.routeId === this.owner.routeId
      ? (entry.automationOrigin ??
          this.journal.legacyQueueDispatchOrigin(entry))
      : undefined;
  }

  async waitOperation(operationId: string, timeoutMs: number) {
    const entry = this.requireOperation(operationId);
    const timeout = operationWaitTimeout.parse(timeoutMs);
    await this.authorizeRead("wait_operation", entry.operationId, {
      operation_kind: entry.kind,
      timeout_ms: timeout,
    });
    return waitForObservation(
      () => this.observeOperation(this.requireOperation(operationId)),
      ({ kind, status }) =>
        (kind !== "interrupt" && kind !== "close" && status === "accepted") ||
        ["completed", "failed", "unsupported"].includes(status),
      timeout,
    );
  }

  private requireOperation(operationId: string) {
    const entry = this.journal.get(this.scope, id.parse(operationId));
    if (
      !entry ||
      entry.kind === "delegate" ||
      entry.kind === "delegate-cancel" ||
      entry.kind === "delegation-group" ||
      entry.kind === "parent-notification" ||
      entry.kind === "peer-message"
    )
      throw new ConversationError(
        "not_found",
        "No operation in this scope has that key.",
      );
    this.requireRoute(entry);
    return entry;
  }

  private async observeOperation(entry: JournalEntry) {
    if (!entry.automationOrigin) {
      const origin = this.journal.legacyQueueDispatchOrigin(entry);
      if (origin) entry = this.journal.retainAutomationOrigin(entry, origin);
    }
    const value = operation(await this.reconcile(entry));
    const admissionScope =
      entry.kind === "queue" && value.status !== "failed"
        ? this.queueAdmissionScope()
        : undefined;
    const release = admissionScope
      ? this.journal.queueRelease(
          entry.scope,
          entry.routeId,
          admissionScope,
          entry.operationId,
        )
      : undefined;
    if (release) {
      const {
        state,
        detail,
        approvalId,
        dispatchKey,
        nextCheckAt,
        estimateSubject,
      } = release;
      // The paired operation relay cannot inspect a payer. Its authenticated
      // payer-estimates command lists requests for the current revision.
      let currentEstimate = estimateSubject;
      if (estimateSubject && release.estimatePayerRevision != null) {
        const payer =
          this.owner instanceof ConnectConversationOwner
            ? undefined
            : await this.turnSpend
                ?.inspectPayer(release.conversationId)
                .catch(() => undefined);
        if (payer?.payer_revision !== release.estimatePayerRevision)
          currentEstimate = undefined;
      }
      value.queueRelease = {
        state,
        detail,
        approvalId,
        dispatchKey,
        nextCheckAt,
        ...(currentEstimate ? { estimateSubject: currentEstimate } : {}),
      };
    }
    return value;
  }

  async listOperations(input: { after?: number; limit?: number } = {}) {
    const { after, limit } = operationPageSchema.parse(input);
    await this.authorizeRead("list_operations", "scope", { after, limit });
    const page = this.journal.list(
      this.scope,
      this.owner.routeId,
      after,
      limit,
    );
    return {
      nextAfter: page.nextAfter,
      operations: page.records.map(({ entry }) => operation(entry)),
    };
  }

  async inspectScheduledStart(
    operationId: string,
    automation?: { input: StartConversation; origin: AutomationOrigin },
  ): Promise<ConversationOperation | null> {
    let entry = this.journal.get(this.scope, id.parse(operationId));
    if (!entry) return null;
    await this.verifyReplayPrincipal(entry, "scheduled");
    if (entry.kind !== "start")
      throw new ConversationError(
        "conflict",
        "The operation key belongs to a different operation.",
      );
    if (automation) {
      const input = startConversationSchema.parse(automation.input);
      const { intent } = this.startIntent(input);
      if (
        input.operationId !== operationId ||
        operationId !== `automation:${automation.origin.occurrenceId}` ||
        entry.digest !== hash(["start", intent])
      )
        throw new ConversationError(
          "conflict",
          "The scheduled receipt belongs to a different conversation start.",
        );
      entry = this.journal.retainAutomationOrigin(entry, automation.origin);
    }
    const observed = await this.reconcile(entry, true);
    return observed.error?.code === "owner_operation_missing"
      ? null
      : this.scheduledStartObservation(observed);
  }

  private scheduledStartObservation(entry: JournalEntry) {
    const observed = operation(entry);
    return entry.providerStartUnsubmitted && !entry.providerStartReported
      ? {
          ...observed,
          status: "uncertain" as const,
          error: {
            code: "provider_start_settlement_pending",
            message: "Sentinel has yet to settle the revoked provider start.",
          },
        }
      : observed;
  }

  inspect(conversationId: string) {
    this.requireConversation(conversationId);
    return this.readWithPolicy("inspect", conversationId, () =>
      this.owner.inspect(conversationId),
    );
  }

  delegationLaunch(conversationId: string): {
    provider: "codex" | "opencode";
    environmentId: string;
    cwd: string;
  } {
    const launch = this.journal.conversationStart(
      this.scope,
      this.owner.routeId,
      id.parse(conversationId),
    );
    if (
      !launch ||
      (launch.provider !== "codex" && launch.provider !== "opencode")
    )
      throw new ConversationError(
        "assignment_not_ready",
        "Use a supervisor with a retained Conductor conversation start.",
      );
    return {
      provider: launch.provider,
      environmentId: launch.environmentId,
      cwd: launch.cwd,
    };
  }

  inspectSharedProcess(conversationId: string) {
    return this.releaseImpact(
      "inspect_shared_process_impact",
      conversationId,
      () => this.sharedProcessMaintenance().preview(conversationId),
      (impact) => ({
        members: impact.conversations,
        count: impact.conversations.length,
      }),
    );
  }

  inspectNamedMcpReconnect(value: z.infer<typeof mcpReconnectImpactInput>) {
    const input = mcpReconnectImpactInput.parse(value);
    this.requireConversation(input.conversationId, false);
    return this.releaseImpact(
      "inspect_mcp_reconnect_impact",
      input.conversationId,
      () =>
        inspectNamedMcpReconnect(
          this.owner,
          input,
          this.mcpReconnectAuthority(),
        ),
      (impact) => ({
        members: impact.affected_conversation_scopes ?? [],
        count: impact.affected_conversation_ids?.length ?? 1,
        server: impact.server_name,
      }),
    );
  }

  private async releaseImpact<T extends { impact_digest: string }>(
    action: "inspect_shared_process_impact" | "inspect_mcp_reconnect_impact",
    anchor: string,
    inspect: () => Promise<T>,
    describe: (impact: T) => {
      members: { scope?: string; project_id?: string }[];
      count: number;
      server?: string;
    },
  ) {
    // The owner verifies the anchor, local membership and enrolled scopes
    // before classification. Only counts and digests go to the read policy.
    const impact = await inspect();
    if (!this.accessPolicy) return impact;
    const { members, count, server } = describe(impact);
    const scopes = new Set(members.map((member) => member.scope)).size || 1;
    const identities = new Set(members.map((member) => member.project_id));
    const projects = identities.size || 1;
    if (
      projects > 1 &&
      (identities.has(undefined) ||
        !this.accessPolicy.enforcementProject ||
        !identities.has(this.accessPolicy.enforcementProject))
    )
      throw new ConversationError(
        "workspace_scope",
        "Every affected project must be identified before releasing the roster.",
      );
    const revision = hash(impact);
    await this.authorizeRead(action, anchor, {
      read_phase: "release",
      roster_class:
        projects > 1 ? "cross_project" : scopes > 1 ? "cross_scope" : "local",
      affected_count: count,
      scope_count: scopes,
      project_count: projects,
      ...(projects > 1 && {
        impact_project_digests: Array.from(identities, (project) =>
          createHash("sha256")
            .update(project ?? "")
            .digest("hex"),
        ).sort(),
      }),
      impact_digest: impact.impact_digest,
      roster_revision: revision,
      ...(server && { server_name: server }),
    });
    if (hash(await inspect()) !== revision)
      throw new ConversationError(
        "state_changed",
        "The affected roster changed during read authorization. Request a fresh preview.",
      );
    return impact;
  }

  authorizeNamedMcpReconnect(
    value: z.infer<typeof authorizeMcpReconnectInput>,
  ) {
    const input = authorizeMcpReconnectInput.parse(value);
    this.requireConversation(input.conversationId, false);
    return authorizeNamedMcpReconnect(
      this.owner,
      this.mcpReconnectAuthority(),
      input,
    );
  }

  reconnectNamedMcpServer(value: z.infer<typeof mcpReconnectInput>) {
    const input = mcpReconnectInput.parse(value);
    this.requireConversation(input.conversationId, false);
    return reconnectNamedMcpServer(
      this.owner,
      this.mcpReconnectAuthority(),
      input,
    );
  }

  private mcpReconnectAuthority() {
    return {
      scope: hash(this.scope),
      policy: this.policy,
      requireConversation: (id: string) => this.requireConversation(id, false),
    };
  }

  reloadSharedProcess(request: z.infer<typeof sharedProcessActionInput>) {
    return this.sharedProcessMaintenance().perform("reload", request);
  }

  stopSharedProcess(request: z.infer<typeof sharedProcessActionInput>) {
    return this.sharedProcessMaintenance().perform("stop", request);
  }

  restartSharedProcess(request: z.infer<typeof sharedProcessActionInput>) {
    return this.sharedProcessMaintenance().perform("restart", request);
  }

  authorizeSharedProcess(request: z.infer<typeof authorizeSharedProcessInput>) {
    return this.sharedProcessMaintenance().authorizeParticipant(request);
  }

  private sharedProcessMaintenance() {
    return new SharedProcessMaintenance(
      this.owner,
      this.policy,
      hash(this.scope),
      (conversationId, enrolled) =>
        this.requireConversation(conversationId, !enrolled),
    );
  }

  async projectPayerEstimates(conversationId: string, after?: string) {
    const authority = this.policy?.enforcementIdentity;
    if (!authority || !(this.owner instanceof ConnectConversationOwner))
      throw new ConversationError(
        "configuration",
        "Restore the paired project authority.",
      );
    return this.managedTurnPayer(conversationId).readPayerEstimates(
      conversationId,
      this.accessPolicy,
      after,
      (revision) =>
        this.journal.suiteEstimates(
          this.scope,
          this.owner.routeId,
          authority,
          conversationId,
          after,
          revision,
        ),
    );
  }

  describeProjectPayer(conversationId: string) {
    if (!(this.owner instanceof ConnectConversationOwner))
      throw new ConversationError(
        "configuration",
        "Select a paired project owner.",
      );
    return this.managedTurnPayer(conversationId).describePayer(
      conversationId,
      this.accessPolicy,
    );
  }

  enrollTurnPayer(conversationId: string, operatorToken: string) {
    return this.managedTurnPayer(conversationId).enroll(
      conversationId,
      operatorToken,
      this.turnLaunch(conversationId)?.turn_launch_decision_id ??
        this.journal.delegationParentStart(
          this.scope,
          this.owner.routeId,
          conversationId,
          "lineage",
        )?.policyDecisionId ??
        undefined,
    );
  }

  inspectTurnPayer(conversationId: string) {
    return this.managedTurnPayer(conversationId).readPayerStatus(
      conversationId,
      this.accessPolicy,
    );
  }

  transferProjectPayer(
    request: Parameters<ConversationTurnSpend["transferSuitePayer"]>[0],
    operator?: string,
  ) {
    if (!(this.owner instanceof ConnectConversationOwner))
      throw new ConversationError(
        "configuration",
        "Select a paired project owner.",
      );
    return this.managedTurnPayer(request.conversationId).transferSuitePayer(
      request,
      operator,
    );
  }

  proposeTurnPayerTransfer(
    conversationId: string,
    request: Parameters<ConversationTurnSpend["proposePayerTransfer"]>[1],
  ) {
    return this.managedTurnPayer(conversationId).proposePayerTransfer(
      conversationId,
      request,
    );
  }

  applyTurnPayerTransfer(
    conversationId: string,
    request: Parameters<ConversationTurnSpend["applyPayerTransfer"]>[1],
    operatorToken: string,
  ) {
    return this.managedTurnPayer(conversationId).applyPayerTransfer(
      conversationId,
      request,
      operatorToken,
    );
  }

  async reconcileProjectContinuations(after = "") {
    if (!(this.owner instanceof ConnectConversationOwner) || !this.turnSpend)
      return { after: "" };
    return this.turnSpend.reconcileProjectContinuations(after);
  }

  async reconcileProjectTurns(after = "", foreground = false) {
    if (!(this.owner instanceof ConnectConversationOwner) || !this.turnSpend)
      return { pending: false };
    return (
      (await this.turnSpend.reconcile({
        after,
        limit: foreground ? 1 : 8,
      })) ?? { pending: true }
    );
  }

  private managedTurnPayer(conversationId: string) {
    this.requireConversation(conversationId);
    if (!this.turnSpend)
      throw new ConversationError(
        "configuration",
        "Configure managed turn spending before enrolling a payer.",
      );
    return this.turnSpend;
  }

  events(conversationId: string, afterSequence = 0) {
    this.requireConversation(conversationId);
    const after = z.int().nonnegative().parse(afterSequence);
    return this.readWithPolicy(
      "read_events",
      conversationId,
      () => this.owner.events(conversationId, after),
      { after_sequence: after },
    );
  }

  result(conversationId: string, turnId: string) {
    this.requireConversation(conversationId);
    const turn = id.parse(turnId);
    return this.readWithPolicy(
      "read_result",
      conversationId,
      () => this.owner.result(conversationId, turn),
      { turn_id: turn },
    );
  }

  history(
    conversationId: string,
    cursor = 0,
    limit = 50,
    supervisionEvents = false,
  ) {
    this.requireConversation(conversationId);
    const readHistory = this.owner.history?.bind(this.owner);
    if (!readHistory)
      throw new ConversationError(
        "unsupported",
        "This owner has no retained conversation history route.",
      );
    const after = z.int().nonnegative().parse(cursor);
    const count = z.int().min(1).max(500).parse(limit);
    return this.readWithPolicy(
      supervisionEvents ? "read_supervision_history" : "read_history",
      conversationId,
      () => readHistory(conversationId, after, count, supervisionEvents),
      { cursor: after, limit: count },
    );
  }

  delivery(conversationId: string, queueId: string) {
    this.requireConversation(conversationId);
    const queue = id.parse(queueId);
    return this.readWithPolicy(
      "inspect_delivery",
      conversationId,
      () => this.owner.delivery(conversationId, queue),
      { queue_id: queue },
    );
  }

  async turnAutomationOrigin(conversationId: string, turnId: string) {
    const key = [
      this.scope,
      this.owner.routeId,
      id.parse(conversationId),
      id.parse(turnId),
    ] as const;
    // The owner may publish history before our original dispatch returns.
    // Look up its retained receipt without resubmitting the operation.
    for (const row of this.journal.unresolvedTurnOrigins(...key))
      await this.reconcile(row);
    return this.journal.turnAutomationOrigin(...key);
  }

  queueDeliveryOrigin(conversationId: string, queueId: string) {
    return this.journal.queueDeliveryOrigin(
      this.scope,
      this.owner.routeId,
      id.parse(conversationId),
      id.parse(queueId),
    );
  }

  async inspectBackground(
    conversationId: string,
    descendant?: BackgroundDescendant,
  ) {
    this.requireConversation(conversationId);
    if (!this.policy?.enforcementIdentity)
      throw new ConversationError(
        "policy_required",
        "Background inspection requires Sentinel enforcement.",
      );
    const inspect = this.owner.inspectBackground?.bind(this.owner);
    if (!inspect)
      throw new ConversationError(
        "unsupported",
        "This host has no background inspection route.",
      );
    const paired =
      this.owner instanceof ConnectConversationOwner
        ? this.owner.projectTarget
        : undefined;
    const operation = descendant
      ? `conversation.read_background_${descendant.kind}`
      : "conversation.inspect_background";
    await authorizeScopedRead(
      this.policy,
      {
        operation,
        scope: hash(this.scope),
        route: this.owner.routeId,
        target: conversationId,
      },
      {
        ...(paired && {
          source: "suite_connect_project",
          provider: paired.provider ?? "codex",
          device_id: paired.deviceId,
          device_instance_id: paired.deviceInstanceId,
          environment_id: paired.environmentId,
          working_directory: hash(paired.cwd),
        }),
        ...(descendant && { [`${descendant.kind}_id`]: descendant.id }),
      },
    );
    return inspect(conversationId, descendant);
  }

  async stopBackgroundProcess(input: {
    conversationId: string;
    processId: string;
    operationId: string;
  }) {
    const { conversationId, operationId, processId } = input;
    this.requireConversation(conversationId);
    if (!this.policy?.enforcementIdentity)
      throw new ConversationError(
        "policy_required",
        "Stopping a background process requires Sentinel enforcement.",
      );
    const inspect = this.owner.inspectBackgroundStopTarget?.bind(this.owner);
    const stop = this.owner.stopBackgroundProcess?.bind(this.owner);
    if (!stop || !inspect)
      throw new ConversationError(
        "unsupported",
        "This host has no background process control route.",
      );
    return this.mutate(
      "background-stop",
      operationId,
      [conversationId, processId],
      async () => {
        const target = backgroundStopTarget.parse(
          await inspect(conversationId, processId),
        );
        if (
          target.conversation_id !== conversationId ||
          target.process_id !== processId
        )
          throw new ConversationError(
            "conflict",
            "The owner selected another background process.",
          );
        const paired =
          this.owner instanceof ConnectConversationOwner
            ? this.owner.projectTarget
            : undefined;
        if (
          paired &&
          (paired.cwd !== target.cwd ||
            paired.environmentId !== target.environment_id ||
            (paired.provider ?? "codex") !== target.provider)
        )
          throw new ConversationError(
            "conflict",
            "The paired project worker changed.",
          );
        const cwd =
          paired?.cwd ??
          (await resolveWorkspaceDirectory(this.workspace, target.cwd));
        return {
          conversationId,
          ...(this.owner instanceof ConnectConversationOwner && {
            projectStopKey: this.owner.backgroundStopKey(
              this.scope,
              operationId,
              conversationId,
              processId,
              target.conversation_reference_digest,
              target.process_revision,
            ),
          }),
          quota: { quota_state: "not_required" },
          policyContext: {
            source: "manager_sdk",
            execution_mode: "conversation",
            tool: "stop_conversation_background_process",
            tool_fingerprint: target.tool_fingerprint,
            provider: target.provider,
            environment_id: target.environment_id,
            working_directory: hash(cwd),
            process_id: processId,
            process_revision: target.process_revision,
            conversation_reference_digest: target.conversation_reference_digest,
          },
          dispatch: (key, decision) =>
            stop(conversationId, processId, key, target, decision),
        };
      },
      {
        requirePolicyDecision: true,
        authorization: { recoverApproval: { revalidate: true } },
      },
    );
  }

  close() {
    if (this.queueTimer) clearInterval(this.queueTimer);
    if (this.turnSpendTimer) clearInterval(this.turnSpendTimer);
    this.journal.close();
  }

  private readWithPolicy<T>(
    action: string,
    target: string,
    read: () => Promise<T>,
    query: NonNullable<GovernedOperation["context"]> = {},
  ) {
    if (!this.accessPolicy) return read();
    return this.authorizeRead(action, target, query).then(read);
  }

  private authorizeRead(
    action: string,
    target: string,
    query: NonNullable<GovernedOperation["context"]> = {},
  ) {
    return authorizeScopedRead(
      this.accessPolicy,
      {
        operation: `conversation.${action}`,
        scope: hash(this.scope),
        route: this.owner.routeId,
        target,
      },
      query,
    );
  }

  private fundedWorker(conversationId: string) {
    const authority = this.policy?.enforcementIdentity;
    if (
      !this.turnSpend ||
      !authority ||
      !(this.owner instanceof ManagerHost) ||
      this.suiteChatContext
    )
      return;
    const worker = this.journal.fundedWorker(
      this.scope,
      this.owner.routeId,
      conversationId,
      authority,
    );
    if (
      worker?.delegationRouteAuthority ===
      (requiresDataRoute("delegation.assign") ? authority : null)
    )
      return worker;
  }

  private requireConversation(conversationId: string, allowScopedOwner = true) {
    const reference = id.parse(conversationId);
    if (
      !(allowScopedOwner && this.scopedConversationOwner) &&
      !this.journal.ownsConversation(this.scope, this.owner.routeId, reference)
    ) {
      throw new ConversationError(
        "not_found",
        "No conversation on this host belongs to this scope.",
      );
    }
  }

  private requireExecution(executionId: string) {
    if (
      !this.journal.ownsExecution(
        this.scope,
        this.owner.routeId,
        id.parse(executionId),
      )
    ) {
      throw new ConversationError(
        "not_found",
        "No execution on this host belongs to this scope.",
      );
    }
  }

  private async resolveResources(
    resources: NonNullable<StartConversation["resources"]>,
  ) {
    const roots = [
      this.workspace,
      ...(await Promise.all(this.resourceRoots.map((root) => realpath(root)))),
    ];
    const resolvePath = async (path: string) => {
      if (!isAbsolute(path)) {
        throw new ConversationError(
          "validation",
          "Choose an absolute resource path.",
        );
      }
      if (!roots.some((root) => isWithin(root, path))) {
        throw new ConversationError(
          "resource_scope",
          "The resource is outside the authorized roots.",
        );
      }
      let location: string;
      try {
        location = await realpath(path);
      } catch (error) {
        if (
          error instanceof Error &&
          "code" in error &&
          error.code === "ENOENT"
        ) {
          throw new ConversationError(
            "resource_unavailable",
            "The selected resource location is unavailable.",
          );
        }
        throw error;
      }
      if (!roots.some((root) => isWithin(root, location))) {
        throw new ConversationError(
          "resource_scope",
          "The resource is outside the authorized roots.",
        );
      }
      return location;
    };
    const { instructions, mcp, skills } = resources;
    return {
      ...(instructions
        ? {
            instructions: {
              ...instructions,
              store: await resolvePath(instructions.store),
            },
          }
        : {}),
      ...(mcp
        ? {
            mcp: await Promise.all(
              mcp.map(async (entry) => ({
                ...entry,
                store: await resolvePath(entry.store),
              })),
            ),
          }
        : {}),
      ...(skills
        ? {
            skills: await Promise.all(
              skills.map(async (entry) => ({
                ...entry,
                export: await resolvePath(entry.export),
              })),
            ),
          }
        : {}),
    };
  }

  private async mutate(
    kind: JournalEntry["kind"],
    operationId: string,
    intent: unknown[],
    prepare: () => Prepare | Promise<Prepare>,
    options: {
      recoverUnsubmitted?: boolean;
      startOrigin?: ConversationStartOrigin;
      scheduled?: boolean;
      authorization?: AuthorizationOptions;
      canDispatch?: () => boolean;
      checkBeforeHandoff?: () => Promise<void>;
      authorizeDispatch?: () => Promise<boolean>;
      requirePolicyDecision?: boolean;
      automationOrigin?: ConversationOperation["automationOrigin"];
    } = {},
  ) {
    const {
      recoverUnsubmitted,
      scheduled,
      authorization,
      canDispatch,
      checkBeforeHandoff,
      authorizeDispatch,
      automationOrigin,
    } = options;
    const digest = hash([kind, intent]);
    const existing = this.journal.get(this.scope, operationId);
    if (existing)
      return this.repeat(
        existing,
        digest,
        recoverUnsubmitted || existing.providerStartAuthority
          ? prepare
          : undefined,
        authorization,
        canDispatch,
        authorizeDispatch,
        scheduled,
        automationOrigin,
        checkBeforeHandoff,
        options.startOrigin,
      );

    if (scheduled) this.requireDispatchAuthority(canDispatch);
    if (authorizeDispatch)
      await this.authorizeDispatch(authorizeDispatch, canDispatch);
    const {
      dispatch,
      policyContext,
      policyOperationKey,
      quota,
      resourceId,
      turnSpendQueue,
      turnSpendSteering,
      turnSpendCommand,
      providerLaunch,
      projectStartKey,
      projectStopKey,
      preparedContinuation,
      checkExhaustion,
      cancelProviderStart,
      ...target
    } = await prepare();
    const providerDigest = providerLaunch
      ? hash([
          this.scope,
          this.owner.routeId,
          operationId,
          digest,
          ...(policyContext?.startup_transition
            ? [providerLaunch.provider]
            : []),
          providerLaunch.environmentId,
          providerLaunch.cwd,
          providerLaunch.model,
          providerLaunch.codexServerMode,
        ])
      : undefined;
    const candidateProviderKey =
      projectStartKey ??
      (providerDigest
        ? providerLaunch?.ownerContext && this.suiteSupervisorStartupKey
          ? this.suiteSupervisorStartupKey(providerDigest)
          : this.owner instanceof ConnectConversationOwner
            ? this.owner.providerOperationId(providerDigest)
            : `provider-start-${providerDigest}`
        : undefined);
    const providerStart =
      preparedContinuation ??
      (providerLaunch && candidateProviderKey
        ? await this.providerStarts?.prepare(
            candidateProviderKey,
            providerLaunch,
          )
        : undefined);
    const ownerOperationId =
      preparedContinuation?.executable.operation_id ??
      projectStopKey ??
      projectStartKey ??
      (this.supervisorTurnPreview &&
      (kind === "send" || kind === "steer" || kind === "queue-dispatch")
        ? this.suiteSupervisorStartupKey?.(
            hash([this.scope, this.owner.routeId, kind, operationId, digest]),
            "turn",
          )
        : undefined) ??
      (this.supervisedChatOperation === operationId &&
      (kind === "steer" || kind === "queue-dispatch")
        ? operationId
        : undefined) ??
      (providerStart && candidateProviderKey
        ? candidateProviderKey
        : candidateProviderKey &&
            this.suiteSupervisorStartupKey &&
            providerLaunch?.ownerContext &&
            (target.launch?.permissionMode ||
              target.launch?.maxBackgroundAgents !== undefined)
          ? candidateProviderKey.slice("suite-create:".length)
          : this.suiteChatContext?.source === "suite_chat_tool" &&
              (kind === "queue" || kind === "steer")
            ? operationId
            : this.turnSpend &&
                (kind === "send" ||
                  turnSpendQueue ||
                  turnSpendSteering ||
                  turnSpendCommand)
              ? `turn-${hash([this.scope, this.owner.routeId, operationId, digest])}`
              : randomUUID());
    const spend = await this.captureTurnSpend(
      kind,
      target.conversationId,
      ownerOperationId,
      digest,
      turnSpendQueue,
      turnSpendSteering,
      turnSpendCommand,
    );
    const estimateConversation =
      spend?.basis.estimate_source &&
      (((kind === "send" || kind === "steer") &&
        this.owner instanceof ConnectConversationOwner) ||
        (kind === "steer" && this.suiteChatContext)) &&
      target.conversationId;
    const recordEstimate = (reason?: string, subject?: EstimateSubject) => {
      if (estimateConversation)
        this.journal.recordSuiteEstimate(
          this.scope,
          this.owner.routeId,
          this.policy?.enforcementIdentity,
          estimateConversation,
          operationId,
          reason,
          subject,
          spend.basis.payer_revision,
        );
    };
    const { decisionId: policyDecisionId, checkDataRoute } =
      await this.authorize(
        kind,
        policyOperationKey ?? operationId,
        digest,
        {
          ...target,
          policyContext: this.withProviderStart(
            kind,
            await this.turnSpendContext(
              kind,
              { ...target, policyContext },
              ownerOperationId,
              spend,
            ),
            ownerOperationId,
            providerStart,
          ),
          quota,
          resourceId,
        },
        authorization,
        spend,
      ).catch((error: unknown) => {
        if (error instanceof SentinelPolicyError)
          recordEstimate(
            error.decision?.reason,
            error.decision?.estimate_subject,
          );
        throw error;
      });
    if (policyDecisionId) recordEstimate("authorized");
    if ((options.requirePolicyDecision || providerStart) && !policyDecisionId)
      throw new ConversationError(
        "policy_unavailable",
        "Sentinel did not authorize the requested operation.",
      );
    this.requireDispatchAuthority(canDispatch);
    const claim = {
      operationId,
      scope: this.scope,
      digest,
      kind,
      routeId: this.owner.routeId,
      ownerOperationId,
      status: "pending" as const,
      policyDecisionId,
      queueMeterAuthority:
        kind === "queue" || kind === "queue-dispatch"
          ? this.turnSpend?.queueAuthority
          : undefined,
      providerStartAuthority: providerStart
        ? this.providerStarts?.authority
        : undefined,
      automationOrigin,
      ...target,
      ...(kind === "start" &&
        policyDecisionId &&
        target.launch &&
        this.policy?.enforcementIdentity &&
        !this.suiteChatContext &&
        !(this.owner instanceof ConnectConversationOwner) &&
        !target.launch.permissionMode &&
        target.launch.maxBackgroundAgents === undefined && {
          launch: {
            ...target.launch,
            lineageAuthority: this.policy.enforcementIdentity,
          },
        }),
    };
    const enrollment =
      kind === "queue" && policyContext?.project_auto_release === true
        ? this.projectQueueScope()
        : undefined;
    if (
      kind === "queue" &&
      policyContext?.project_auto_release &&
      (!enrollment || !policyDecisionId)
    )
      throw new ConversationError(
        "policy_unavailable",
        "Automatic project delivery requires an authorized enqueue.",
      );
    const { created, entry } = enrollment
      ? this.journal.claimProjectQueue(claim, enrollment, releaseKey(true))
      : providerStart
        ? this.journal.claimProviderStart(
            claim,
            providerStart.binding.proof_digest,
            JSON.stringify(providerStart.executable),
          )
        : this.journal.claim(claim);
    if (!created)
      return this.repeat(
        entry,
        digest,
        recoverUnsubmitted || entry.providerStartAuthority
          ? prepare
          : undefined,
        authorization,
        canDispatch,
        authorizeDispatch,
        scheduled,
        automationOrigin,
        checkBeforeHandoff,
        options.startOrigin,
      );
    return this.dispatch(
      entry,
      dispatch,
      canDispatch,
      spend,
      providerStart,
      cancelProviderStart,
      checkBeforeHandoff,
      checkDataRoute,
      checkExhaustion,
    );
  }

  private withProviderStart(
    kind: JournalEntry["kind"],
    context: Prepare["policyContext"],
    key: string,
    providerStart?: PreparedProviderStart,
  ) {
    if (
      kind === "start" &&
      this.suiteSupervisorStartupKey &&
      context?.source === "supervision" &&
      (context.codex_access || context.max_background_agents !== undefined)
    ) {
      // Suite uses the UUID inside the SDK creation key as this Chat's
      // delegation scope. Supervisor tools cannot create ordinary children.
      const chat = z.uuid().parse(key.replace(/^suite-create:/u, ""));
      const scopes = { delegation: hash(suiteDelegationScope(chat)) };
      context = {
        ...context,
        ...(context.codex_access && { codex_child_scopes: scopes }),
        ...(context.max_background_agents !== undefined && {
          background_agent_scopes: scopes,
        }),
      };
    }
    return providerStart
      ? {
          ...context,
          conversation_provider_operation_id: key,
          conversation_provider_start: providerStart.binding,
        }
      : context;
  }

  private async captureTurnSpend(
    kind: JournalEntry["kind"],
    conversationId: string | null | undefined,
    ownerOperationId: string,
    digest: string,
    queue?: QueueTurnSpend,
    steering?: Prepare["turnSpendSteering"],
    commandName?: string,
  ): Promise<TurnSpendDispatch | undefined> {
    if (
      !this.turnSpend ||
      (kind !== "send" && !queue && !steering && !commandName)
    )
      return;
    if (!conversationId)
      throw new ConversationError(
        "turn_budget_unavailable",
        "The turn lacks a conversation binding.",
      );
    const basis = await this.turnSpend.capture(
      conversationId,
      ownerOperationId,
      queue,
      steering
        ? {
            target: steering,
            parentOperation: (ownerAttemptId, assignmentPrompt) => {
              if (assignmentPrompt) {
                const worker = this.fundedWorker(conversationId);
                return worker?.turnId === steering.turn_id
                  ? assignmentPrompt
                  : undefined;
              }
              return this.journal.turnOrigin(
                this.scope,
                this.owner.routeId,
                conversationId,
                steering.turn_id,
                ownerAttemptId,
              )?.ownerOperationId;
            },
          }
        : undefined,
      commandName,
    );
    if (
      (kind === "send" ||
        kind === "command" ||
        kind === "steer" ||
        kind === "queue-dispatch") &&
      !this.scopedConversationOwner &&
      !this.journal.ownsConversation(
        this.scope,
        this.owner.routeId,
        conversationId,
      )
    ) {
      const worker = this.fundedWorker(conversationId);
      if (
        !worker ||
        worker.assignmentId !== basis.delegation?.assignment_id ||
        worker.assignmentAttemptId !== basis.delegation?.assignment_attempt_id
      )
        throw new ConversationError(
          "delegation_spend_required",
          "The funded assignment no longer matches the retained worker.",
        );
    }
    return {
      basis,
      queue,
      deliveryDigest: basis.delegation && !queue ? digest : undefined,
    };
  }

  private async turnSpendContext(
    kind: JournalEntry["kind"],
    target: Omit<Prepare, "dispatch">,
    operationId: string,
    spend?: TurnSpendDispatch,
  ) {
    const context = target.policyContext;
    if (spend) return { ...context, conversation_turn_basis: spend.basis };
    if (
      this.supervisorTurnPreview &&
      target.conversationId &&
      (kind === "send" || kind === "steer" || kind === "queue-dispatch")
    ) {
      const steering =
        kind === "steer" ||
        (kind === "queue-dispatch" &&
          context?.queue_mode === "next_tool_completion");
      const turnId = steering ? id.parse(context?.turn_id) : undefined;
      const preview = await this.supervisorTurnPreview(
        target.conversationId,
        operationId,
        turnId,
      );
      // The extra binding makes this review basis distinct from a reservable Chat turn.
      if (preview) {
        const { provider, steering_origin: origin, ...basis } = preview;
        let parent: TurnSpendBasis["steering"];
        if (turnId) {
          // The receiving Chat owns the original send. A monitor's own
          // journal scope cannot prove which attempt is still active.
          const receipt =
            origin && provider === "codex" && origin.turn_id === turnId
              ? this.journal.turnOrigin(
                  `suite-chat:${origin.chat_scope}`,
                  this.owner.routeId,
                  target.conversationId,
                  turnId,
                  origin.owner_attempt_id,
                )
              : undefined;
          if (!origin || !receipt)
            throw new ConversationError(
              "turn_budget_unavailable",
              "Restore the receiving Chat's original turn receipt before steering.",
            );
          parent = {
            parent_owner_operation_id: receipt.ownerOperationId,
            owner_attempt_id: origin.owner_attempt_id,
            turn_id: turnId,
            ...(kind === "queue-dispatch" && {
              tools_digest: id.parse(context?.queue_tools_digest),
            }),
          };
        }
        return {
          ...context,
          source: "supervision",
          provider,
          conversation_turn_basis: {
            ...basis,
            owner_operation_id: operationId,
            ...(parent && { steering: parent }),
          },
        };
      }
    }
    return context;
  }

  private async authorizeDispatch(
    authorize: () => Promise<boolean>,
    canDispatch?: () => boolean,
  ) {
    this.requireDispatchAuthority(canDispatch);
    const authorized = await authorize();
    this.requireDispatchAuthority(
      () => authorized && (canDispatch?.() ?? true),
    );
  }

  private requireDispatchAuthority(canDispatch?: () => boolean) {
    if (canDispatch && !canDispatch())
      throw new ConversationError(
        "authority_revoked",
        "The conversation operation lost authority before owner dispatch.",
      );
  }

  private turnLaunch(conversationId: string) {
    return this.journal.turnLaunch(
      this.scope,
      this.owner.routeId,
      conversationId,
      this.policy?.enforcementIdentity,
      Boolean(this.suiteChatContext),
      this.captureLaunchScope,
    );
  }

  private async authorize(
    kind: JournalEntry["kind"],
    operationKey: string,
    digest: string,
    target: Omit<Prepare, "dispatch">,
    authorization?: AuthorizationOptions,
    spend?: TurnSpendDispatch,
  ) {
    const operation = conversationPolicyOperation(kind);
    const turnLaunch =
      target.conversationId &&
      [
        "send",
        "command",
        "steer",
        "queue",
        "queue-dispatch",
        "answer",
      ].includes(kind)
        ? this.turnLaunch(target.conversationId)
        : undefined;
    const classified = requiresDataRoute(operation);
    if (classified && !this.policy?.enforcementIdentity)
      throw new ConversationError(
        "policy_unavailable",
        "Conversation data routes require enforcing Sentinel policy.",
      );
    const launch = target.launch;
    const paired =
      this.owner instanceof ConnectConversationOwner
        ? this.owner.projectTarget
        : undefined;
    const subject = target.conversationId ?? target.parentConversationId;
    const origin =
      subject &&
      !paired &&
      !this.suiteChatContext &&
      [
        "fork",
        "resume",
        "queue",
        "queue-dispatch",
        "steer",
        "send",
        "command",
      ].includes(kind)
        ? this.journal.delegationParentStart(
            this.scope,
            this.owner.routeId,
            subject,
            "lineage",
          )
        : undefined;
    const original = origin?.launch;
    if (
      original &&
      original.lineageAuthority !== this.policy?.enforcementIdentity &&
      !(
        this.policy?.enforcementIdentity &&
        (spend?.basis.payer_owner_id || (kind === "queue" && this.turnSpend))
      )
    )
      throw new ConversationError(
        "authority_required",
        "Restore the enforcing project and actor of the original launch.",
      );
    if (!this.policy)
      return { decisionId: undefined, checkDataRoute: undefined };
    const lineage =
      original && origin?.policyDecisionId
        ? {
            continuity_launch_id: origin.policyDecisionId,
            ...(origin.forkDecisionId && {
              continuity_fork_id: origin.forkDecisionId,
            }),
          }
        : undefined;
    const model = target.policyContext?.model;
    // The payer reservation can wait after an approval has been redeemed.
    const recoverProviderApproval =
      (kind === "start" ||
        kind === "fork" ||
        kind === "resume" ||
        kind === "native-start") &&
      target.policyContext?.conversation_provider_start;
    const quota =
      target.quota ??
      (launch && this.quotaMaxAge !== undefined && kind !== "native-start"
        ? await quotaContext(
            this.owner,
            launch,
            typeof model === "string" ? model : undefined,
            this.quotaMaxAge,
          )
        : { quota_state: "unconfigured" });
    const request: GovernedOperation = {
      operation,
      operationKey,
      scope: hash(this.scope),
      route: this.owner.routeId,
      target:
        target.resourceId ??
        target.conversationId ??
        target.parentConversationId ??
        target.executionId ??
        launch?.environmentId ??
        operationKey,
      intentDigest: hash([
        digest,
        launch,
        this.suiteChatContext
          ? { ...this.suiteChatContext, ...target.policyContext }
          : target.policyContext,
        ...(turnLaunch ? [turnLaunch] : []),
        ...(lineage ? [lineage] : []),
      ]),
      parameters: spend?.deliveryDigest
        ? { native_delivery_digest: spend.deliveryDigest }
        : kind === "native-start" && target.policyContext?.native_launch_digest
          ? {
              native_launch_digest:
                target.policyContext?.native_launch_digest ?? null,
            }
          : undefined,
      context: {
        ...this.suiteChatContext,
        ...target.policyContext,
        ...turnLaunch,
        ...lineage,
        ...(kind === "start" &&
          launch &&
          this.policy.enforcementIdentity &&
          !paired &&
          !this.suiteChatContext &&
          !launch.permissionMode &&
          launch.maxBackgroundAgents === undefined && {
            continuity_version: 1,
          }),
        ...quota,
        ...(paired && {
          source: "suite_connect_project",
          device_id: paired.deviceId,
          device_instance_id: paired.deviceInstanceId,
          permission_mode:
            paired.provider === "opencode" ? "deny" : "read-only",
        }),
        provider:
          launch?.provider ??
          (paired && (paired.provider ?? "codex")) ??
          target.policyContext?.provider ??
          this.suiteChatContext?.provider ??
          turnLaunch?.provider ??
          original?.provider ??
          null,
        environment_id:
          launch?.environmentId ??
          paired?.environmentId ??
          target.policyContext?.environment_id ??
          this.suiteChatContext?.environment_id ??
          turnLaunch?.environment_id ??
          original?.environmentId ??
          null,
        working_directory: paired
          ? hash(paired.cwd)
          : launch
            ? hash(launch.cwd)
            : (target.policyContext?.working_directory ??
              this.suiteChatContext?.working_directory ??
              turnLaunch?.working_directory ??
              (original && hash(original.cwd)) ??
              null),
      },
    };
    const policy = this.policy;
    const conversation = target.conversationId ?? target.parentConversationId;
    const retained =
      classified && conversation && !this.suiteChatContext && !paired
        ? this.journal.delegationParentStart(
            this.scope,
            this.owner.routeId,
            conversation,
            "resources",
          )?.launch
        : undefined;
    if (classified && target.supervisorConversationId !== undefined) {
      const sender = target.supervisorConversationId;
      const source =
        typeof sender === "string" && sender !== conversation
          ? this.journal.delegationParentStart(
              this.scope,
              this.owner.routeId,
              sender,
              "resources",
            )?.launch
          : undefined;
      if (!source || !sender || !request.context)
        throw new ConversationError(
          "data_classification_denied",
          "The supervisor has no confirmed source workspace.",
        );
      request.context.followup_kind = "supervision";
      request.context.supervisor_conversation_id = sender;
      request.context.followup_sender_directory = hash(source.cwd);
    }
    const verify = await bindConversationData(
      request,
      policy,
      retained ?? undefined,
    );
    const checked = async (pending: Promise<string | undefined>) => {
      const decisionId = await pending.catch((error: unknown) => {
        if (
          kind === "queue-dispatch" &&
          spend?.basis.payer_revision &&
          error instanceof SentinelPolicyError &&
          error.decision?.estimate_subject?.operation ===
            "conversation.queue_dispatch"
        )
          throw new QueueEstimateRequired(error, spend.basis.payer_revision);
        throw error;
      });
      const checkDataRoute = verify ? () => verify(decisionId) : undefined;
      await checkDataRoute?.();
      return { decisionId, checkDataRoute };
    };
    if (
      (kind === "start" ||
        kind === "resume" ||
        kind === "steer" ||
        kind === "send") &&
      request.context?.source === "supervision" &&
      request.context.monitor_id &&
      policy.enforcementIdentity
    ) {
      const authority = policy.enforcementIdentity;
      const review = (approvalId?: string) =>
        this.journal.launchApproval(
          "supervised",
          this.scope,
          operationKey,
          authority,
          hash([request.route, request.intentDigest]),
          approvalId,
        );
      return checked(
        authorizeReviewedOperation(
          (options) => policy.authorize(request, options),
          review(),
          review,
        ),
      );
    }
    return checked(
      policy.authorize(
        request,
        recoverProviderApproval || quota.quota_payer_state === "changed"
          ? {
              recoverApproval: {
                ...authorization?.recoverApproval,
                revalidate: true,
              },
            }
          : authorization,
      ),
    );
  }

  private async cancelReservedStart(
    entry: JournalEntry,
    start: PreparedProviderStart,
    cancel: Prepare["cancelProviderStart"],
    reason?: { code: string; message: string },
  ) {
    if (!cancel || !this.providerStarts) return;
    // Another dispatcher may already own this attempt. Only a confirmed
    // refusal can return its slot to the shared window.
    let receipt: OwnerReceipt;
    try {
      receipt = await cancel(entry.ownerOperationId, start.executable);
    } catch (error) {
      if (!(error instanceof ManagerHostError)) throw error;
      return;
    }
    if (
      reason &&
      receipt.provider_start === "unsubmitted" &&
      receipt.error?.code === "authority_revoked"
    )
      receipt = { ...receipt, error: reason };
    return this.providerStarts.report(this.observe(entry, receipt));
  }

  private async dispatch(
    entry: JournalEntry,
    dispatch: Prepare["dispatch"],
    canDispatch?: () => boolean,
    spend?: TurnSpendDispatch,
    providerStart?: PreparedProviderStart,
    cancelProviderStart?: Prepare["cancelProviderStart"],
    checkBeforeHandoff?: () => Promise<void>,
    checkDataRoute?: () => Promise<void>,
    checkExhaustion?: Prepare["checkExhaustion"],
  ) {
    let expectedNativeThread: string | undefined;
    let expectedTurnPayer: ConversationTurnPayer | undefined;
    let dispatchDecision = entry.policyDecisionId ?? undefined;
    if (this.turnSpend && spend) {
      if (!entry.conversationId || !entry.policyDecisionId)
        throw new ConversationError(
          "turn_budget_unavailable",
          "The turn lacks an enforced admission decision.",
        );
      const reservation = await this.turnSpend.reserve(
        entry.conversationId,
        entry.policyDecisionId,
        spend.basis,
        spend.queue,
        spend.deliveryDigest,
      );
      expectedNativeThread = reservation.native_thread_id;
      expectedTurnPayer = this.turnSpend.payerProof(spend.basis);
      dispatchDecision = reservation.decision_id;
      this.requireDispatchAuthority(canDispatch);
    }
    if (providerStart && this.providerStarts) {
      const reservation = await this.providerStarts.reserveWithDetails(
        entry,
        providerStart,
      );
      if (reservation.state === "waiting")
        return operation(
          this.journal.finish(entry, {
            status: "pending",
            error: {
              code: "provider_start_waiting",
              message: providerStartWaitMessage(reservation),
            },
          }),
        );
      if (reservation.state !== "reserved")
        return operation(await this.reconcile(entry));
      if (canDispatch && !canDispatch()) {
        await this.cancelReservedStart(
          entry,
          providerStart,
          cancelProviderStart,
        );
        throw new ConversationError(
          "authority_revoked",
          "The conversation start lost authority before owner dispatch.",
        );
      }
    }
    try {
      const requireFresh = checkExhaustion
        ? await checkExhaustion()
        : undefined;
      if (checkExhaustion) {
        if (!dispatchDecision || !this.policy?.checkConversationFallback)
          throw new ConversationError(
            "policy_unavailable",
            "The original backup grant must be checked before launch.",
          );
        const state = await this.policy.checkConversationFallback(
          dispatchDecision,
          {
            scope: hash(entry.scope),
            route: entry.routeId,
          },
        );
        if (state !== "ready")
          throw new ConversationError(
            state === "budget_changed"
              ? "startup_budget_changed"
              : "authority_revoked",
            state === "budget_changed"
              ? "The project no longer has budget headroom for the backup launch."
              : "The backup launch grant is inactive.",
          );
      }
      if (checkBeforeHandoff) {
        this.requireDispatchAuthority(canDispatch);
        await checkBeforeHandoff();
        this.requireDispatchAuthority(canDispatch);
      }
      if (checkDataRoute) {
        await checkDataRoute();
        this.requireDispatchAuthority(canDispatch);
      }
      requireFresh?.();
    } catch (error) {
      if (!checkExhaustion) throw error;
      const reason =
        error instanceof ConversationError ||
        error instanceof SentinelPolicyError
          ? { code: error.code, message: error.message }
          : {
              code: "startup_quota_unavailable",
              message: "An earlier startup target could not be verified.",
            };
      if (!providerStart)
        return operation(
          this.journal.finish(entry, { status: "failed", error: reason }),
        );
      const observed = await this.cancelReservedStart(
        entry,
        providerStart,
        cancelProviderStart,
        reason,
      );
      if (observed) return operation(observed);
      return operation(
        this.journal.finish(entry, {
          status: "uncertain",
          error: {
            code: "uncertain",
            message:
              "The backup cancellation could not be confirmed. Inspect this operation.",
          },
        }),
      );
    }
    let receipt: OwnerReceipt;
    try {
      receipt = await dispatch(
        entry.ownerOperationId,
        dispatchDecision,
        expectedNativeThread,
        expectedTurnPayer,
        providerStart?.executable,
        spend?.basis.steering,
        spend?.basis.delegation,
      );
    } catch (error) {
      const confirmedFailure =
        !providerStart && error instanceof ManagerHostError && !error.uncertain;
      return operation(
        this.journal.finish(entry, {
          status: confirmedFailure
            ? error.code === "unsupported"
              ? "unsupported"
              : "failed"
            : "uncertain",
          error: confirmedFailure
            ? { code: error.code, message: error.message }
            : {
                code: "uncertain",
                message:
                  "The owner receipt could not be confirmed. Inspect this operation.",
              },
        }),
      );
    }
    const observed = this.observe(entry, receipt);
    return operation((await this.providerStarts?.report(observed)) ?? observed);
  }

  private async verifyReplayPrincipal(
    entry: JournalEntry,
    startOrigin?: ConversationStartOrigin,
  ) {
    this.requireRoute(entry);
    if (!entry.policyDecisionId) return;
    if (!this.policy?.verifyDecisionPrincipal)
      throw new ConversationError(
        "policy_unavailable",
        "Restore the original Sentinel client to recover this operation.",
      );
    await this.policy.verifyDecisionPrincipal(
      entry.withdrawnGrantId ?? entry.policyDecisionId,
      {
        scope: hash(this.scope),
        route: this.owner.routeId,
        operation: conversationPolicyOperation(entry.kind),
        startOrigin,
      },
    );
  }

  private async repeat(
    entry: JournalEntry,
    digest: string,
    recover?: () => Prepare | Promise<Prepare>,
    authorization?: AuthorizationOptions,
    canDispatch?: () => boolean,
    authorizeDispatch?: () => Promise<boolean>,
    scheduled?: boolean,
    automationOrigin?: ConversationOperation["automationOrigin"],
    checkBeforeHandoff?: () => Promise<void>,
    startOrigin?: ConversationStartOrigin,
  ) {
    if (entry.digest !== digest) {
      throw new ConversationError(
        "conflict",
        "This operation key already names a different request.",
      );
    }
    await this.verifyReplayPrincipal(entry, startOrigin);
    if (automationOrigin) {
      entry = this.journal.retainAutomationOrigin(entry, automationOrigin);
    }
    const observed = await this.reconcile(entry, recover !== undefined);
    if (recover && observed.error?.code === "owner_operation_missing") {
      this.requireQueueMeter(observed);
      if (
        observed.kind === "queue" &&
        !observed.queueMeterAuthority &&
        this.turnSpend
      )
        throw new ConversationError(
          "turn_budget_unavailable",
          "An unconfirmed enqueue must be retried with its original admission settings.",
        );
      if (authorizeDispatch)
        await this.authorizeDispatch(authorizeDispatch, canDispatch);
      const {
        dispatch,
        turnSpendQueue,
        turnSpendSteering,
        turnSpendCommand,
        providerLaunch,
        preparedContinuation,
        checkExhaustion,
        cancelProviderStart,
        policyOperationKey,
        ...target
      } = await recover();
      // A waiting start already has an owner operation and a journaled
      // destination. Fresh selection must never retarget that operation.
      if (
        entry.kind === "start" &&
        entry.launch &&
        target.launch &&
        (entry.launch.provider !== target.launch.provider ||
          entry.launch.environmentId !== target.launch.environmentId ||
          entry.launch.cwd !== target.launch.cwd ||
          entry.launch.model !== target.launch.model)
      )
        throw new ConversationError(
          "startup_target_changed",
          "The selected startup target changed. Recover the original target before retrying this operation.",
        );
      if (scheduled && canDispatch && !canDispatch())
        return this.sealRevokedScheduledStart(observed, cancelProviderStart);
      const providerStart =
        preparedContinuation ??
        (providerLaunch
          ? await this.providerStarts?.prepare(
              entry.ownerOperationId,
              providerLaunch,
              entry,
            )
          : undefined);
      const spend = await this.captureTurnSpend(
        entry.kind,
        target.conversationId,
        entry.ownerOperationId,
        digest,
        turnSpendQueue,
        turnSpendSteering,
        turnSpendCommand,
      );
      const { decisionId: decision, checkDataRoute } = await this.authorize(
        entry.kind,
        policyOperationKey ?? entry.operationId,
        digest,
        {
          ...target,
          policyContext: this.withProviderStart(
            entry.kind,
            await this.turnSpendContext(
              entry.kind,
              target,
              entry.ownerOperationId,
              spend,
            ),
            entry.ownerOperationId,
            providerStart,
          ),
        },
        authorization,
        spend,
      );
      if (scheduled && canDispatch && !canDispatch())
        return this.sealRevokedScheduledStart(observed, cancelProviderStart);
      this.requireDispatchAuthority(canDispatch);
      if (observed.queueMeterAuthority && !decision)
        throw new ConversationError(
          "policy_unavailable",
          "Sentinel did not authorize the queued operation.",
        );
      if (providerStart && !decision)
        throw new ConversationError(
          "provider_start_unavailable",
          "Sentinel did not authorize the verified provider start.",
        );
      if (observed.providerStartAuthority && !providerStart)
        return operation(observed);
      const authorized = decision
        ? this.journal.recordDispatchDecision(
            observed,
            decision,
            providerStart && this.providerStarts
              ? {
                  authority: this.providerStarts.authority,
                  digest: providerStart.binding.proof_digest,
                  proof: JSON.stringify(providerStart.executable),
                }
              : undefined,
          )
        : observed;
      if (authorized.error?.code === "owner_operation_missing") {
        if (authorized.providerStartAuthority && !providerStart)
          return operation(authorized);
        return this.dispatch(
          authorized,
          dispatch,
          canDispatch,
          spend,
          providerStart,
          cancelProviderStart,
          checkBeforeHandoff,
          checkDataRoute,
          checkExhaustion,
        );
      }
      return operation(authorized);
    }
    return operation(observed);
  }

  private async sealRevokedScheduledStart(
    entry: JournalEntry,
    cancel?: Prepare["cancelProviderStart"],
  ) {
    const starts = this.providerStarts;
    if (entry.providerStartAuthority && !starts)
      throw new ConversationError(
        "provider_start_unavailable",
        "Use the original Sentinel authority to reconcile the scheduled start.",
      );
    const proof =
      entry.providerStartAuthority &&
      (await starts?.pendingScheduledProof(entry));
    if (!proof)
      throw new ConversationError(
        "authority_revoked",
        "The scheduled start has been revoked.",
      );
    if (!starts || !cancel)
      throw new ConversationError(
        "provider_start_unavailable",
        "The owner cannot seal the revoked scheduled start.",
      );
    return operation(
      await starts.report(
        this.observe(entry, await cancel(entry.ownerOperationId, proof)),
      ),
    );
  }

  private requireBatch(entry: JournalEntry, digest: string) {
    if (entry.kind !== "batch" || entry.digest !== digest)
      throw new ConversationError(
        "conflict",
        "This operation key already names a different request.",
      );
    this.requireRoute(entry);
    if (
      (entry.batchPolicyAuthority &&
        entry.batchPolicyAuthority !== this.policy?.enforcementIdentity) ||
      (entry.batchProviderAuthority &&
        entry.batchProviderAuthority !== this.providerStarts?.authority)
    )
      throw new ConversationError(
        "authority_changed",
        "The batch belongs to a different Sentinel authority.",
      );
  }

  private requireRoute(entry: JournalEntry) {
    if (entry.routeId !== this.owner.routeId) {
      throw new ConversationError(
        "owner_changed",
        "Recover this operation on its original manager host.",
      );
    }
  }

  private async reconcile(
    entry: JournalEntry,
    distinguishMissingSubmission = false,
  ) {
    this.requireRoute(entry);
    if (entry.kind === "batch") return entry;
    if (
      entry.status !== "uncertain" &&
      entry.status !== "pending" &&
      !(
        (entry.kind === "interrupt" || entry.kind === "close") &&
        entry.status === "accepted"
      )
    )
      return (await this.providerStarts?.report(entry)) ?? entry;
    let receipt: Awaited<ReturnType<ConversationOwner["lookup"]>>;
    try {
      receipt = await this.owner.lookup(entry.ownerOperationId, entry);
    } catch (error) {
      if (error instanceof ManagerHostError && error.code === "not_found") {
        if (
          !distinguishMissingSubmission &&
          entry.status === "pending" &&
          entry.error?.code === "provider_start_waiting"
        )
          return entry;
        return this.journal.finish(entry, {
          status: "uncertain",
          error: {
            code:
              distinguishMissingSubmission &&
              (entry.kind === "start" ||
                ((entry.kind === "fork" ||
                  entry.kind === "resume" ||
                  entry.kind === "native-start") &&
                  entry.providerStartAuthority) ||
                entry.kind === "queue-dispatch" ||
                (this.turnSpend !== undefined &&
                  (entry.kind === "send" ||
                    entry.kind === "steer" ||
                    entry.kind === "command")) ||
                (this.suiteChatContext?.source === "suite_chat_paired" &&
                  (entry.kind === "queue" || entry.kind === "steer"))) &&
              !entry.ownerAttemptId
                ? "owner_operation_missing"
                : "uncertain",
            message: "The owner has no confirmed receipt for this operation.",
          },
        });
      }
      if (
        error instanceof ManagerHostError &&
        error.code === "host_unavailable"
      ) {
        return this.journal.finish(entry, {
          status: "uncertain",
          error: { code: error.code, message: error.message },
        });
      }
      throw error;
    }
    const observed = this.observe(
      entry,
      receipt.operation,
      receipt.sdk_evidence,
    );
    return (await this.providerStarts?.report(observed)) ?? observed;
  }

  private observe(
    entry: JournalEntry,
    receipt: OwnerReceipt,
    evidence?: unknown,
  ) {
    const providerStart =
      (entry.kind === "start" ||
        entry.kind === "fork" ||
        entry.kind === "resume" ||
        entry.kind === "native-start") &&
      entry.providerStartAuthority;
    if (
      receipt.operation_id !== entry.ownerOperationId ||
      (providerStart &&
        (entry.kind === "fork"
          ? receipt.tool !== "fork_conversation" ||
            receipt.target_id !== entry.parentConversationId
          : entry.kind === "resume"
            ? receipt.tool !== "resume_conversation" ||
              receipt.target_id !== entry.conversationId ||
              !receipt.child_operation_id ||
              receipt.child_operation_id === entry.conversationId ||
              receipt.provider_start_execution !== undefined ||
              (receipt.provider_start &&
                receipt.status !== "failed" &&
                receipt.status !== "unsupported")
            : entry.kind === "native-start"
              ? receipt.tool !== "start_terminal_execution" ||
                !receipt.child_operation_id ||
                receipt.provider_start_execution !== undefined ||
                (receipt.provider_start &&
                  receipt.status !== "failed" &&
                  receipt.status !== "unsupported")
              : receipt.tool !== "start_conversation")) ||
      (entry.ownerAttemptId &&
        receipt.child_operation_id !== entry.ownerAttemptId) ||
      (entry.kind === "command" &&
        (receipt.tool !== "run_conversation_command" ||
          receipt.target_id !== entry.conversationId)) ||
      (entry.kind === "close" &&
        ((receipt.tool !== undefined &&
          receipt.tool !== "close_conversation") ||
          (receipt.target_id !== undefined &&
            receipt.target_id !== entry.conversationId))) ||
      (entry.kind === "steer" &&
        ((receipt.tool !== undefined &&
          receipt.tool !== "steer_conversation") ||
          (receipt.target_id !== undefined &&
            receipt.target_id !== entry.conversationId))) ||
      (entry.kind === "interrupt" &&
        ((receipt.tool !== undefined &&
          receipt.tool !== "cancel_conversation_turn") ||
          (receipt.target_id !== undefined &&
            receipt.target_id !== entry.conversationId))) ||
      (entry.kind === "background-stop" &&
        (receipt.tool !== "stop_conversation_background_process" ||
          receipt.target_id !== entry.conversationId))
    ) {
      throw new ConversationError(
        "receipt_mismatch",
        "The receipt does not match the recorded operation.",
      );
    }
    const ownerAttemptId = receipt.child_operation_id;
    if (
      (entry.kind === "interrupt" || entry.kind === "steer") &&
      entry.status !== "accepted"
    ) {
      // A failed host receipt can carry the SDK rejection only in its result.
      const rejected = rejectedControl.safeParse(evidence ?? receipt.result);
      if (rejected.success && rejected.data.operation_id === ownerAttemptId)
        return this.journal.finish(entry, {
          status: rejected.data.status,
          ownerAttemptId,
          error: rejected.data.error,
        });
    }
    if (
      entry.kind === "interrupt" &&
      (receipt.status === "completed" ||
        receipt.status === "uncertain" ||
        entry.status === "accepted")
    ) {
      // Manager's outer receipt can stay completed with an accepted SDK result.
      // The worker reports observed cancellation separately, even after restart.
      const proof = interruptEvidence.safeParse(evidence ?? receipt.result);
      if (proof.success) {
        const { operation_id, result, status, error } = proof.data;
        const turnId = result.turn_id;
        const matches = entry.turnId
          ? entry.turnId === turnId
          : entry.digest ===
            hash([
              "interrupt",
              [entry.conversationId, { action: "interrupt", turnId }],
            ]);
        if (
          operation_id === ownerAttemptId &&
          matches &&
          result.cancellation_observed === (status === "completed") &&
          (status === "failed" || !error)
        )
          return this.journal.finish(entry, {
            status,
            ownerAttemptId,
            turnId,
            error: error ?? null,
          });
      }
      return this.journal.finish(entry, {
        status: "uncertain",
        ownerAttemptId,
        error: {
          code: "uncertain",
          message:
            "The owner has not confirmed the requested turn cancellation.",
        },
      });
    }
    if (
      receipt.status === "completed" &&
      ["start", "fork", "resume"].includes(entry.kind)
    ) {
      const result = launchResult.safeParse(receipt.result);
      if (result.success) {
        if (
          (providerStart &&
            entry.kind !== "resume" &&
            result.data.conversation_id !== ownerAttemptId) ||
          (entry.kind === "resume" &&
            result.data.conversation_id !== entry.conversationId) ||
          (entry.kind === "fork" &&
            result.data.conversation_id === entry.parentConversationId)
        ) {
          throw new ConversationError(
            "receipt_mismatch",
            "The owner returned a different conversation binding than requested.",
          );
        }
        return this.journal.finish(entry, {
          status: "completed",
          ownerAttemptId,
          conversationId: result.data.conversation_id,
          resourceSnapshotRef: result.data.resource_snapshot_ref,
          resourceWarnings: result.data.resource_warnings,
          error: null,
        });
      }
    }
    if (receipt.status === "completed" && entry.kind === "native-start") {
      const result = nativeResult.safeParse(receipt.result);
      if (
        providerStart &&
        (!result.success || result.data.execution_id !== ownerAttemptId)
      )
        throw new ConversationError(
          "receipt_mismatch",
          "The terminal receipt names a different execution.",
        );
      if (result.success)
        return this.journal.finish(entry, {
          status: "completed",
          ownerAttemptId,
          executionId: result.data.execution_id,
          error: null,
        });
    }
    if (receipt.status === "completed" && entry.kind === "native-stop") {
      return this.journal.finish(entry, {
        status: "completed",
        ownerAttemptId,
        error: null,
      });
    }
    if (receipt.status === "completed" || receipt.status === "uncertain") {
      // Conversation Manager retains the exact send receipt independently of the host wrapper.
      const candidate =
        receipt.status === "completed" ? receipt.result : evidence;
      const sent = sendEvidence.safeParse(candidate);
      if (
        (entry.kind === "send" ||
          entry.kind === "queue-dispatch" ||
          entry.kind === "command") &&
        sent.success &&
        sent.data.operation_id === ownerAttemptId
      ) {
        return this.journal.finish(entry, {
          status: "accepted",
          ownerAttemptId,
          turnId: sent.data.result.turn_id,
          error: null,
        });
      }
      if (entry.kind === "queue") {
        const queued = queueEvidence.safeParse(candidate);
        if (
          queued.success &&
          queued.data.operation_id === ownerAttemptId &&
          queued.data.result.items.some(
            ({ queue_id }) => queue_id === ownerAttemptId,
          )
        ) {
          return this.journal.finish(entry, {
            status: "accepted",
            ownerAttemptId,
            error: null,
          });
        }
      }
      if (entry.kind === "close") {
        const proof = closeEvidence.safeParse(evidence ?? receipt.result);
        if (
          proof.success &&
          proof.data.operation_id === ownerAttemptId &&
          proof.data.result.closed === (proof.data.status === "completed") &&
          (!entry.closeSessionId ||
            (proof.data.result.session_id === entry.closeSessionId &&
              proof.data.result.unsubscribed)) &&
          (proof.data.status !== "accepted" ||
            (proof.data.result.unsubscribed && proof.data.result.session_id)) &&
          (!(this.owner instanceof ConnectConversationOwner) ||
            (proof.data.result.session_id &&
              proof.data.result.conversation_id === entry.conversationId &&
              (!this.owner.requiresThreadUnload ||
                proof.data.result.unsubscribed)))
        )
          return this.journal.finish(entry, {
            status: proof.data.status,
            ownerAttemptId,
            closeSessionId: proof.data.result.session_id ?? null,
            error: null,
          });
      } else if (entry.kind === "steer") {
        const proof = steeringEvidence.safeParse(candidate);
        if (
          proof.success &&
          proof.data.operation_id === ownerAttemptId &&
          proof.data.result.input_id === ownerAttemptId &&
          proof.data.result.turn_id === entry.turnId
        )
          return this.journal.finish(entry, {
            status: "completed",
            ownerAttemptId,
            error: null,
          });
      } else if (["answer", "background-stop"].includes(entry.kind)) {
        const control = (
          entry.kind === "background-stop"
            ? backgroundStopEvidence
            : controlEvidence
        ).safeParse(candidate);
        if (control.success && control.data.operation_id === ownerAttemptId) {
          return this.journal.finish(entry, {
            status: control.data.status,
            ownerAttemptId,
            error: control.data.error ?? null,
          });
        }
      }
      // A startup receipt alone cannot recreate a binding. The host repairs the
      // binding on lookup and returns its conversation ID in the outer result.
      const confirmedLaunch =
        entry.kind === "start" && launchEvidence.safeParse(evidence).success;
      return this.journal.finish(entry, {
        status: "uncertain",
        ownerAttemptId,
        error: {
          code: "uncertain",
          message: confirmedLaunch
            ? "Startup evidence exists, but the owner has not confirmed a conversation binding."
            : "The operation has no confirmed result yet.",
        },
      });
    }
    return this.journal.finish(entry, {
      status:
        receipt.error?.code === "unsupported" ? "unsupported" : receipt.status,
      ownerAttemptId,
      ...(providerStart && receipt.provider_start === "unsubmitted"
        ? { providerStartUnsubmitted: true }
        : {}),
      error: receipt.error ?? {
        code: receipt.status,
        message: "The owner declined the operation.",
      },
    });
  }
}
