import { randomUUID } from "node:crypto";
import { isAbsolute, resolve } from "node:path";
import { requiresDataRoute } from "@conductor/conversation/data-route";
import {
  ConversationJournal,
  type JournalEntry,
  type UnsubmittedDelegationReason,
} from "@conductor/conversation/journal";
import type { ConversationTurnSpendOptions } from "@conductor/conversation/local";
import {
  ConversationProviderStarts,
  providerStartWaitMessage,
} from "@conductor/conversation/provider-starts";
import {
  conversationLaunchQuotaContext,
  fundedOpenRouterLimits,
} from "@conductor/conversation/quota";
import {
  admittedRequestWait,
  configuredRequestWait,
} from "@conductor/conversation/response-admission";
import {
  assertWithin,
  ConversationError,
  hash,
  isWithin,
  openWorkspaceScope,
  queueAdmissionScope,
  queueMeterAuthority,
  requireTurnPolicy,
  resolveWorkspaceDirectory,
  suiteDelegationScope,
} from "@conductor/conversation/scope";
import {
  type DelegatedProviderStartRoute,
  type DelegationOwner,
  delegatedProviderStartRoute,
  delegationTaskPayload,
  type JsonValue,
  ManagerHost,
  ManagerHostError,
  type OwnerReceipt,
} from "@conductor/manager-suite";
import {
  type AutomationOrigin,
  automationOriginSchema,
  combineAutomationOrigins,
} from "@conductor/operations";
import {
  authorizeScopedRead,
  type GovernedOperation,
  type OperationPolicy,
  SentinelPolicyError,
} from "@conductor/operations/sentinel";
import { z } from "zod";

import { readAssignmentTask } from "./assignment-observation.js";
import { AssignmentCancellation } from "./cancellation.js";
import {
  type AssignmentIntent,
  type acknowledgmentReview,
  assignedTurnResult,
  assignmentInput,
  delegationAdoptionInput,
  delegationCancellationInput,
  delegationCollectionInput,
  delegationEventsInput,
  delegationGroupIdInput,
  delegationGroupInput,
  delegationGroupWaitInput,
  delegationReassignmentInput,
  delegationWaitInput,
  eventsPage,
  evidenceSchema,
  id,
  missingRecordedTask,
  peerMessageIdInput,
  peerMessageInput,
  reservedReplacementEvidence,
  retainedDelegationBinding,
  task as taskSchema,
  type taskWithResult,
} from "./contracts.js";
import { ParentNotifications } from "./parent-notification.js";
import { PeerMessaging } from "./peer-messaging.js";
import {
  DelegationPolicy,
  delegationActionReview,
  delegationPolicyOperationKey,
  verifyDelegationReplay,
} from "./policy.js";
import { QueuedDelivery } from "./queued-delivery.js";
import { inheritedResources } from "./resources.js";
import { DelegationSpend, type DelegationSpendOptions } from "./spend.js";
import { readUntilAborted, waitUntil } from "./waiting.js";

export {
  assignmentInput,
  delegationAdoptionInput,
  delegationCancellationInput,
  delegationCollectionInput,
  delegationEventsInput,
  delegationGroupIdInput,
  delegationGroupInput,
  delegationGroupWaitInput,
  delegationIdInput,
  delegationOperationInput,
  delegationReassignmentInput,
  delegationWaitInput,
  peerMessageIdInput,
  peerMessageInput,
} from "./contracts.js";

function admission(entry: JournalEntry) {
  return {
    operationId: entry.operationId,
    status: entry.status,
    assignmentId: entry.assignmentId,
    attemptId: entry.assignmentAttemptId,
    parentConversationId: entry.parentConversationId,
    childConversationId: entry.conversationId,
    turnId: entry.turnId,
    error: entry.error,
    ...(entry.automationOrigin
      ? { automationOrigin: entry.automationOrigin }
      : {}),
    ...(entry.policyDecisionId
      ? { policyDecisionId: entry.policyDecisionId }
      : {}),
  };
}

function assignmentStatus(
  entry: JournalEntry,
  task: z.infer<typeof taskWithResult>,
) {
  const carrierReceipt = task.carrier_receipt;
  return {
    assignmentId: task.task_id,
    attemptId: task.attempt_id,
    parentConversationId: entry.parentConversationId,
    childConversationId: task.execution_id,
    turnId: task.turn_id,
    status: task.status,
    executionOutcome: task.execution_outcome ?? null,
    ...(task.turn_failure &&
      task.status === "failed" &&
      task.failure_source === "execution" &&
      task.execution_outcome === "failed" &&
      task.turn_id &&
      task.turn_id === entry.turnId &&
      !task.result &&
      !task.carrier_receipt && {
        turnFailure: {
          code: task.turn_failure.code,
          ...(task.turn_failure.retry_after_ms !== undefined &&
            task.turn_failure.code.startsWith("provider_") && {
              retryAfterMs: task.turn_failure.retry_after_ms,
            }),
        },
      }),
    reportAccepted: task.result !== null && carrierReceipt !== undefined,
    carrierMessageId: carrierReceipt?.message_id ?? null,
    reportAcknowledged: carrierReceipt?.acknowledged ?? null,
    ...(carrierReceipt?.acknowledgment_review && {
      reportAcknowledgmentReview: acknowledgmentReviewView(
        carrierReceipt.acknowledgment_review,
      ),
    }),
    ...(task.report_refusal && {
      reportRefusal: {
        attemptId: task.report_refusal.attempt_id,
        decisionId: task.report_refusal.decision_id,
      },
    }),
  };
}

function acknowledgmentReviewView(
  review: z.infer<typeof acknowledgmentReview>,
) {
  return {
    status: review.status,
    decisionId: review.decision_id,
    ...(review.approval_id && { approvalId: review.approval_id }),
    ...(review.reason && { reason: review.reason }),
  };
}

function acceptedReport(task: z.infer<typeof taskWithResult>) {
  if (!task.result || !task.carrier_receipt) return null;
  return {
    outcome: task.result.outcome,
    report: task.result.report,
    artifacts: task.result.artifacts,
    carrierMessageId: task.carrier_receipt.message_id,
    acknowledged: task.carrier_receipt.acknowledged,
  };
}

type MemberObservation = {
  admission: ReturnType<typeof admission>;
  assignment: ReturnType<typeof assignmentStatus> | null;
  result: ReturnType<typeof acceptedReport>;
  observationError: { code: string; message: string } | null;
};

function observation(entry: JournalEntry): MemberObservation {
  return {
    admission: admission(entry),
    assignment: null,
    result: null,
    observationError: null,
  };
}

function settled(member: MemberObservation) {
  return member.assignment
    ? member.assignment.reportAccepted ||
        ["failed", "cancelled"].includes(member.assignment.status)
    : ["failed", "unsupported"].includes(member.admission.status);
}

function isAdmissionOpen(entry: JournalEntry) {
  return ["queued", "pending", "uncertain"].includes(entry.status);
}

function needsPreDispatchSeal(entry: JournalEntry) {
  return (
    entry.groupCapacityState !== "released" &&
    entry.delegationFunded !== false &&
    entry.status === "failed" &&
    (entry.delegationHandoff === "pending" ||
      Boolean(
        entry.delegationRouteAuthority && !entry.delegationRouteStarted,
      )) &&
    entry.error?.code === "authority_revoked"
  );
}

function targetComparison(
  parent: JournalEntry["launch"] | undefined,
  launch: NonNullable<JournalEntry["launch"]>,
) {
  return {
    verified: Boolean(parent),
    same_provider: parent?.provider === launch.provider,
    same_environment: parent?.environmentId === launch.environmentId,
    within_directory: Boolean(parent && isWithin(parent.cwd, launch.cwd)),
  };
}

function assignmentDigest(
  intent: AssignmentIntent,
  cwd: string,
  parentConversationId?: string,
  notifyParent?: boolean,
) {
  return hash([
    "delegate",
    {
      ...intent,
      cwd,
      parentConversationId,
      ...(notifyParent ? { notifyParent } : {}),
    },
  ]);
}

export class DelegationService {
  private readonly notifications: ParentNotifications;
  private readonly peerMessaging: PeerMessaging;
  private readonly cancellation: AssignmentCancellation;
  private readonly policy?: DelegationPolicy;
  private readonly providerStarts?: ConversationProviderStarts;
  private readonly spend?: DelegationSpend;
  private spendTimer?: ReturnType<typeof setInterval>;

  private constructor(
    private readonly owner: DelegationOwner,
    private readonly journal: ConversationJournal,
    private readonly workspace: string,
    private readonly scope: string,
    private readonly suiteParent?: string,
    policy?: OperationPolicy,
    private readonly quotaMaxAge?: number,
    private readonly accessPolicy?: OperationPolicy,
    spend?: DelegationSpendOptions,
    queueMeter?: string,
    private readonly suiteGrant?: JournalEntry,
    private readonly suiteStartup?: string,
    private readonly verifyWorkerAccess = false,
  ) {
    this.policy =
      policy && new DelegationPolicy(policy, journal, scope, owner.routeId);
    const prepare = owner.prepareDelegatedStartRoute?.bind(owner);
    if (policy?.enforcementIdentity && policy.conversationProviderRequirement)
      this.providerStarts = new ConversationProviderStarts(
        {
          routeId: owner.routeId,
          prepareConversationStartRoute: prepare
            ? ({ operationId, provider, environmentId, cwd, model, maxAge }) =>
                prepare({
                  operationId,
                  provider,
                  environmentId,
                  cwd,
                  model,
                  maxAgeSeconds: maxAge,
                })
            : undefined,
        },
        policy,
        policy.enforcementIdentity,
        journal,
        scope,
        workspace,
        quotaMaxAge ?? 120,
      );
    if (spend) {
      const meter = new DelegationSpend(owner, scope, spend, async () => {
        for (const attempt of journal.pendingDelegationSeals(
          scope,
          owner.routeId,
        ))
          await this.reportCapacity(attempt);
      });
      this.spend = meter;
      this.spendTimer = setInterval(() => void meter.reconcile(), 2_000);
      this.spendTimer.unref();
    }
    const quotaAdmission =
      quotaMaxAge === undefined &&
      !queueMeter &&
      !policy?.inspectConversationQueueGrant &&
      !requiresDataRoute("conversation.queue")
        ? undefined
        : {
            policy,
            quota: quotaMaxAge !== undefined,
            meter: queueMeter,
            scope: queueAdmissionScope(
              policy?.enforcementIdentity,
              scope,
              owner.routeId,
            ),
          };
    const delivery = new QueuedDelivery(
      owner,
      journal,
      quotaAdmission,
      async (id) => {
        if (this.suiteParent && this.suiteParent !== id) return undefined;
        const origin = this.suiteParent
          ? this.suiteGrant
          : journal.delegationParentStart(
              scope,
              owner.routeId,
              id,
              "resources",
            );
        return origin?.launch ?? this.unpinnedParentTarget(id);
      },
    );
    this.notifications = new ParentNotifications(
      owner,
      journal,
      scope,
      (id) => this.ownsParent(id),
      delivery,
      suiteParent ? "the Suite Chat delegation result command" : undefined,
      this.policy,
      quotaAdmission?.scope,
    );
    this.peerMessaging = new PeerMessaging(
      owner,
      journal,
      delivery,
      this.policy,
    );
    this.cancellation = new AssignmentCancellation(owner, journal, this.policy);
  }

  static async openSuiteChat(options: {
    owner: DelegationOwner;
    stateDirectory: string;
    workspace: string;
    chatScope: string;
    startupOperation: string;
    conversationId: string;
    verifyWorkerAccess?: boolean;
    retainedStart?: OwnerReceipt;
    policy?: OperationPolicy;
    accessPolicy?: OperationPolicy;
    quotaMaxAge?: number;
  }) {
    const { workspace } = await openWorkspaceScope(options.workspace);
    const journal = new ConversationJournal(options.stateDirectory);
    try {
      const supervisor = journal.suiteSupervisorLaunch(
        options.owner.routeId,
        options.chatScope,
        options.startupOperation,
        options.conversationId,
      );
      const launch =
        supervisor ??
        journal.get(
          `suite-chat:${options.chatScope}`,
          options.startupOperation,
        );
      const retained = options.retainedStart;
      const retainedResult = z
        .object({ conversation_id: id })
        .safeParse(retained?.result);
      const launchedThroughConductor =
        supervisor !== undefined ||
        (launch?.kind === "suite-chat" &&
          launch.routeId === options.owner.routeId &&
          launch.status === "completed" &&
          launch.ownerAttemptId === options.conversationId);
      const launchedThroughSuite =
        retained?.tool === "start_conversation" &&
        retained.status === "completed" &&
        retained.operation_id === options.startupOperation &&
        retained.child_operation_id === options.conversationId &&
        retainedResult.data?.conversation_id === options.conversationId;
      if (!launchedThroughConductor && !launchedThroughSuite) {
        throw new ConversationError(
          "not_found",
          "The parent does not match a completed Suite Chat launch.",
        );
      }
      return new DelegationService(
        options.owner,
        journal,
        workspace,
        suiteDelegationScope(options.chatScope),
        options.conversationId,
        options.policy,
        options.quotaMaxAge,
        options.accessPolicy,
        undefined,
        undefined,
        launchedThroughConductor &&
          (launch?.launch?.permissionMode ||
            launch?.launch?.maxBackgroundAgents !== undefined)
          ? launch
          : undefined,
        options.startupOperation,
        options.verifyWorkerAccess,
      );
    } catch (error) {
      journal.close();
      throw error;
    }
  }

  static async open(options: {
    owner: DelegationOwner;
    stateDirectory: string;
    workspace: string;
    authority?: string;
    policy?: OperationPolicy;
    quotaMaxAge?: number;
    accessPolicy?: OperationPolicy;
    spend?: DelegationSpendOptions;
    turnSpend?: ConversationTurnSpendOptions;
  }) {
    requireTurnPolicy(options);
    const { workspace, scope } = await openWorkspaceScope(
      options.workspace,
      options.authority,
    );
    return new DelegationService(
      options.owner,
      new ConversationJournal(options.stateDirectory),
      workspace,
      scope,
      undefined,
      options.policy,
      options.quotaMaxAge,
      options.accessPolicy,
      options.spend,
      options.turnSpend && queueMeterAuthority(options.turnSpend),
    );
  }

  confirmUnsubmittedAssignment(
    operationId: string,
    reason?: UnsubmittedDelegationReason,
  ) {
    return this.journal.confirmUnsubmittedDelegation(
      this.scope,
      this.owner.routeId,
      id.parse(operationId),
      reason,
    );
  }

  async sealUnsubmittedAssignment(
    operationId: string,
    reason: UnsubmittedDelegationReason,
  ) {
    if (!this.confirmUnsubmittedAssignment(operationId, reason)) return false;
    const closed = this.journal.get(this.scope, operationId);
    if (closed?.providerStartUnsubmitted)
      await this.providerStarts?.report(closed);
    return true;
  }

  private assignmentAuthority() {
    if (!requiresDataRoute("delegation.assign")) return null;
    const authority = this.policy?.enforcementIdentity;
    if (!authority)
      throw new ConversationError(
        "policy_unavailable",
        "Classified delegation requires enforcing Sentinel.",
      );
    return authority;
  }

  async assign(
    input: z.infer<typeof assignmentInput>,
    canDispatch?: () => boolean,
    automationOrigin?: AutomationOrigin,
    checkBudgetBeforeHandoff?: (ownerOperationId?: string) => Promise<void>,
    meteredWork = false,
  ) {
    const { operationId, parentConversationId, notifyParent, ...intent } =
      assignmentInput.parse(input);
    const cwd = resolve(this.workspace, intent.cwd);
    assertWithin(this.workspace, cwd);
    const assignment = assignmentDigest(
      intent,
      cwd,
      parentConversationId,
      notifyParent,
    );
    const digest = meteredWork
      ? hash(["metered-work", assignment])
      : assignment;
    const origin =
      automationOrigin && automationOriginSchema.parse(automationOrigin);
    const previous = this.journal.get(this.scope, operationId);
    if (previous)
      return this.repeat(
        previous,
        digest,
        async () => {
          this.checkParent(parentConversationId, notifyParent);
          const directory = await resolveWorkspaceDirectory(
            this.workspace,
            cwd,
          );
          return this.dispatch(
            previous,
            { ...intent, cwd: directory },
            undefined,
            undefined,
            canDispatch,
            checkBudgetBeforeHandoff,
          );
        },
        origin,
      );

    this.checkParent(parentConversationId, notifyParent);
    const directory = await resolveWorkspaceDirectory(this.workspace, cwd);
    if (canDispatch?.() === false)
      throw new ConversationError(
        "authority_revoked",
        "The delegation's dispatch authority has elapsed.",
      );
    const claim: Parameters<ConversationJournal["claim"]>[0] = {
      kind: "delegate",
      scope: this.scope,
      routeId: this.owner.routeId,
      operationId,
      ownerOperationId: randomUUID(),
      status: "pending",
      ...(canDispatch && { delegationHandoff: "pending" }),
      delegationPolicyAuthority: this.policy?.enforcementIdentity,
      delegationRouteAuthority: this.assignmentAuthority(),
      digest,
      automationOrigin: origin,
      parentConversationId,
      notifyParent,
    };
    const { created, entry } = meteredWork
      ? await this.claimMeteredWork(claim, canDispatch)
      : this.journal.claim(claim);
    if (!created)
      return this.repeat(
        entry,
        digest,
        () =>
          this.dispatch(
            entry,
            { ...intent, cwd: directory },
            undefined,
            undefined,
            canDispatch,
            checkBudgetBeforeHandoff,
          ),
        origin,
      );
    return admission(
      await this.dispatch(
        entry,
        { ...intent, cwd: directory },
        undefined,
        undefined,
        canDispatch,
        checkBudgetBeforeHandoff,
      ),
    );
  }

  // Native delegation spend is owned by a group. Keep one private group per
  // metered Work attempt, with its original operation key and handoff guard.
  private async claimMeteredWork(
    member: Parameters<ConversationJournal["claim"]>[0],
    canDispatch?: () => boolean,
  ) {
    if (
      !this.spend ||
      !this.policy?.capacityAuthority ||
      member.parentConversationId ||
      member.notifyParent
    )
      throw new ConversationError(
        "delegation_spend_required",
        "A metered Work assignment needs a managed delegation meter and isolated group.",
      );
    const key = `work-meter-${hash([member.operationId])}`;
    const digest = hash(["work-meter", member.operationId, member.digest]);
    const authorization = await this.policy.admitGroup(key, key, digest, {
      parent_conversation_id: null,
      assignment_count: 1,
      concurrency: 1,
      peer_messaging: false,
      notify_parent: false,
    });
    if (!authorization.capacityAuthority || !authorization.decisionId)
      throw new ConversationError(
        "delegation_spend_required",
        "Sentinel must enroll capacity and spending for this Work assignment.",
      );
    if (canDispatch?.() === false)
      throw new ConversationError(
        "authority_revoked",
        "The Work assignment has stopped.",
      );
    const group = this.journal.claimGroup(
      {
        kind: "delegation-group",
        scope: this.scope,
        routeId: this.owner.routeId,
        operationId: key,
        ownerOperationId: randomUUID(),
        status: "pending",
        digest,
        memberOperationIds: [member.operationId],
        delegationPolicyAuthority: this.policy.enforcementIdentity,
        policyDecisionId: authorization.decisionId,
        groupPolicyAuthority: authorization.capacityAuthority,
      },
      [member],
    );
    const entry = this.journal.get(this.scope, member.operationId);
    if (
      group.kind !== "delegation-group" ||
      group.digest !== digest ||
      !entry ||
      entry.groupOperationId !== key
    )
      throw new ConversationError(
        "conflict",
        "The retained assignment has a different Work meter.",
      );
    return {
      created: entry.ownerOperationId === member.ownerOperationId,
      entry,
    };
  }

  async adopt(input: z.input<typeof delegationAdoptionInput>) {
    const request = delegationAdoptionInput.parse(input);
    const { operationId, sourceOperationId, assignmentId, attemptId } = request;
    const digest = hash([
      "adopt",
      sourceOperationId,
      assignmentId,
      attemptId,
      this.suiteParent,
    ]);
    const accept = async (entry: JournalEntry, admitted?: string) => {
      if (
        entry.kind !== "delegate" ||
        entry.scope !== this.scope ||
        entry.routeId !== this.owner.routeId ||
        entry.operationId !== operationId ||
        entry.digest !== digest
      )
        throw new ConversationError(
          "conflict",
          "The operation key or owner assignment already has a binding in this journal.",
        );
      if (!admitted || entry.policyDecisionId !== admitted)
        await verifyDelegationReplay(this.policy, entry, "adopt");
      return admission(entry);
    };
    const existing = this.journal.get(this.scope, operationId);
    if (existing) return accept(existing);
    if (!this.owner.inspectDelegationBinding)
      throw new ConversationError(
        "unsupported",
        "This owner cannot verify retained delegation bindings.",
      );
    const proof = retainedDelegationBinding.safeParse(
      await this.owner.inspectDelegationBinding(request),
    );
    if (
      !proof.success ||
      proof.data.source_operation_id !== sourceOperationId ||
      proof.data.task_id !== assignmentId ||
      proof.data.attempt_id !== attemptId ||
      !isAbsolute(proof.data.cwd)
    )
      throw new ConversationError(
        "receipt_mismatch",
        "The owner returned a different assignment binding.",
      );
    assertWithin(this.workspace, proof.data.cwd);
    const grant = this.suiteGrant;
    const captured = grant?.launch?.capturedScope
      ? this.journal.get(
          `suite-chat:${grant.launch.capturedScope}`,
          sourceOperationId,
        )
      : undefined;
    if (
      grant &&
      (!this.policy?.enforcing ||
        !grant.policyDecisionId ||
        !captured?.launch ||
        (grant.launch?.permissionMode && !captured.launch.permissionMode) ||
        captured.launch.maxBackgroundAgents !==
          grant.launch?.maxBackgroundAgents ||
        !captured.policyDecisionId ||
        captured.kind !== "suite-chat" ||
        captured.routeId !== this.owner.routeId ||
        captured.ownerAttemptId !== assignmentId ||
        captured.launch.cwd !== proof.data.cwd ||
        !["completed", "failed"].includes(captured.status))
    )
      throw new ConversationError(
        "authority_changed",
        "Restore the pinned Suite task's original captured launch.",
      );
    const access = await this.suiteWorkerAccess({
      sourceOperationId,
      assignmentId,
      attemptId,
      conversationId: proof.data.conversation_id,
      turnId: proof.data.turn_id,
    });
    if (
      access &&
      (access.previous?.cwd !== proof.data.cwd ||
        access.previous.mode !== access.ceiling)
    )
      throw new ConversationError(
        "authority_changed",
        "The adopted worker exceeds its parent access or has a different workspace.",
      );
    const policyDecisionId = await this.policy?.evaluate(
      "adopt",
      operationId,
      assignmentId,
      hash([digest, proof.data, ...(access ? [access] : [])]),
      {
        assignment_id: assignmentId,
        attempt_id: attemptId,
        parent_conversation_id: this.suiteParent ?? null,
        delegation_tree_key: sourceOperationId,
        ...(this.suiteParent &&
          proof.data.reviewed_model && { model: proof.data.reviewed_model }),
        ...(access?.previous && {
          provider: access.previous.provider,
          environment_id: access.previous.environmentId,
          working_directory: hash(access.previous.cwd),
          permission_mode: access.previous.mode,
          parent_target: targetComparison(access.parent, access.previous),
          suite_delegation_access: {
            parent_mode: access.parentMode,
            predecessor_mode: access.previous.mode,
          },
        }),
        ...(grant &&
          captured?.launch && {
            provider: captured.launch.provider,
            environment_id: captured.launch.environmentId,
            working_directory: hash(captured.launch.cwd),
          }),
        ...(grant &&
          captured?.launch?.maxBackgroundAgents !== undefined && {
            max_background_agents: captured.launch.maxBackgroundAgents,
            background_agent_grants: {
              parent: grant.policyDecisionId,
              predecessor: captured.policyDecisionId,
            },
          }),
        ...(grant &&
          captured?.launch?.permissionMode && {
            permission_mode: captured.launch.permissionMode,
            parent_target: targetComparison(grant.launch, captured.launch),
            predecessor_target: targetComparison(
              captured.launch,
              captured.launch,
            ),
            codex_access: {
              parent_decision_id: grant.policyDecisionId,
              predecessor_decision_id: captured.policyDecisionId,
            },
          }),
        child_conversation_id: proof.data.conversation_id,
        turn_id: proof.data.turn_id,
      },
    );
    return accept(
      this.journal.claimAdoption({
        kind: "delegate",
        scope: this.scope,
        routeId: this.owner.routeId,
        operationId,
        ownerOperationId: sourceOperationId,
        ownerAttemptId: assignmentId,
        ...(captured?.launch && { launch: captured.launch }),
        status: "completed",
        digest,
        assignmentId,
        assignmentAttemptId: attemptId,
        conversationId: proof.data.conversation_id,
        turnId: proof.data.turn_id,
        parentConversationId: this.suiteParent,
        policyDecisionId,
        delegationPolicyAuthority: this.policy?.enforcementIdentity,
      }),
      policyDecisionId,
    );
  }

  private async suiteWorkerAccess(
    previous?: Parameters<
      ManagerHost["inspectSuiteDelegationAccess"]
    >[0]["previous"],
  ) {
    if (!this.verifyWorkerAccess) return undefined;
    if (
      !this.policy?.enforcing ||
      !(this.owner instanceof ManagerHost) ||
      !this.suiteParent ||
      !this.suiteStartup ||
      this.suiteGrant?.launch?.permissionMode
    )
      throw new ConversationError(
        "authority_changed",
        "Restore the enforcing Suite delegation owner.",
      );
    return this.owner.inspectSuiteDelegationAccess({
      operationId: this.suiteStartup,
      conversationId: this.suiteParent,
      previous,
    });
  }

  // A target check cannot supply inherited permission, capacity or resource grants.
  private async unpinnedParentTarget(conversationId: string | null) {
    if (
      !conversationId ||
      !this.policy?.enforcing ||
      !(this.owner instanceof ManagerHost)
    )
      return undefined;
    const origin = this.suiteParent
      ? this.suiteParent === conversationId && this.suiteStartup
        ? { operationId: this.suiteStartup, conversationId }
        : undefined
      : this.journal.delegationParentFork(
          this.scope,
          this.owner.routeId,
          conversationId,
        );
    if (!origin) return undefined;
    try {
      const target = await this.owner.inspectDelegationParentTarget(origin);
      if (target && isAbsolute(target.cwd)) return target;
    } catch (error) {
      if (
        !(error instanceof ManagerHostError) ||
        !["unsupported", "validation", "not_found"].includes(error.code)
      )
        throw error;
    }
    return undefined;
  }

  // Standalone workers without a grant cannot rely on local provider
  // defaults. Keep the restriction separate from reusable permission grants.
  private workerRestriction(
    intent: AssignmentIntent,
    permissionMode: AssignmentIntent["permissionMode"],
    ...sources: (JournalEntry | undefined)[]
  ) {
    const restricted =
      !permissionMode &&
      !this.suiteParent &&
      this.owner instanceof ManagerHost &&
      this.policy?.enforcing
        ? intent.provider === "codex"
          ? ("read-only" as const)
          : ("report-only" as const)
        : undefined;
    if (
      sources.some(
        (source) =>
          source?.launch?.workerRestriction &&
          (restricted !== source.launch.workerRestriction ||
            !source.policyDecisionId),
      )
    )
      throw new ConversationError(
        "authority_changed",
        "Restore the restricted worker's provider, access and enforcing Sentinel.",
      );
    return restricted;
  }

  private async assignmentParent(
    parentConversationId: string | null,
    intent: AssignmentIntent,
  ) {
    const parent = await this.liveDelegatedParent(parentConversationId);
    const origin: JournalEntry | undefined =
      this.suiteParent && parentConversationId === this.suiteParent
        ? this.suiteGrant
        : parentConversationId && !this.suiteParent
          ? parent
            ? this.delegatedParent(parentConversationId)
            : this.journal.delegationParentStart(
                this.scope,
                this.owner.routeId,
                parentConversationId,
                intent.inheritResources ? "resources" : "access",
              )
          : undefined;
    return { parent, origin };
  }

  private async dispatch(
    entry: JournalEntry,
    intent: AssignmentIntent,
    concurrent?: boolean,
    peerGroupId?: string,
    canDispatch?: () => boolean,
    checkBudgetBeforeHandoff?: (ownerOperationId?: string) => Promise<void>,
  ) {
    const predecessor = entry.predecessorOperationId
      ? this.journal.get(entry.scope, entry.predecessorOperationId)
      : undefined;
    const group = entry.groupOperationId
      ? this.requireGroup(entry.groupOperationId)
      : undefined;
    if (
      group?.groupPolicyAuthority &&
      group.groupPolicyAuthority !== this.policy?.capacityAuthority
    )
      throw new ConversationError(
        "authority_changed",
        "Use the original Sentinel authority for this delegation group.",
      );
    if (entry.predecessorOperationId && !predecessor) {
      throw new ConversationError(
        "not_found",
        "The replacement has no retained predecessor.",
      );
    }
    const authority = this.assignmentAuthority();
    if (
      entry.delegationRouteAuthority !== authority ||
      (predecessor?.delegationRouteAuthority &&
        predecessor.delegationRouteAuthority !== authority)
    )
      throw new ConversationError(
        "data_classification_denied",
        "Restore the assignment's original data route authority.",
      );
    const settledPredecessor =
      predecessor && (await this.requireSettledPredecessor(predecessor));
    const replacement = settledPredecessor?.target;
    if (replacement) {
      entry = this.journal.recordReplacementRevision(
        entry,
        replacement.expectedControlRevision,
      );
      if (entry.status !== "pending" && entry.status !== "uncertain")
        return entry;
      if (
        entry.replacementControlRevision !== replacement.expectedControlRevision
      )
        throw new ConversationError(
          "state_changed",
          "The predecessor changed after replacement was recorded.",
        );
    }
    if (
      entry.providerStartAuthority &&
      entry.providerStartAuthority !== this.providerStarts?.authority
    )
      throw new ConversationError(
        "authority_changed",
        "Recover this assignment with its original Sentinel authority.",
      );
    const { parent, origin } = await this.assignmentParent(
      entry.parentConversationId,
      intent,
    );
    if (
      origin?.delegationRouteAuthority &&
      origin.delegationRouteAuthority !== authority
    )
      throw new ConversationError(
        "data_classification_denied",
        "Restore the delegated parent's original data route authority.",
      );
    const disableGoals =
      intent.disableGoals ||
      origin?.launch?.disableGoals ||
      predecessor?.launch?.disableGoals;
    if (
      disableGoals &&
      (intent.provider !== "codex" ||
        !(this.owner instanceof ManagerHost) ||
        !this.policy?.enforcing)
    )
      throw new ConversationError(
        "unsupported",
        "A goal restriction requires managed Codex and enforcing Sentinel.",
      );
    // A replacement keeps its predecessor's ceiling. Child jobs may narrow
    // the retained parent ceiling, including disabling provider agents entirely.
    const ceilings = [
      origin?.launch?.maxBackgroundAgents,
      predecessor?.launch?.maxBackgroundAgents,
    ].filter((value): value is number => value !== undefined);
    const limit =
      intent.maxBackgroundAgents ??
      (ceilings.length ? Math.min(...ceilings) : undefined);
    if (
      limit !== undefined &&
      (intent.provider !== "codex" ||
        (this.suiteParent &&
          this.suiteGrant?.launch?.maxBackgroundAgents === undefined) ||
        !(this.owner instanceof ManagerHost) ||
        !this.policy?.enforcing)
    )
      throw new ConversationError(
        "unsupported",
        "Background agent limits require managed Codex and enforcing Sentinel. Suite assignments inherit their Chat limit.",
      );
    if (
      (origin?.launch?.maxBackgroundAgents !== undefined &&
        !origin.policyDecisionId) ||
      (predecessor?.launch?.maxBackgroundAgents !== undefined &&
        !predecessor.policyDecisionId)
    )
      throw new ConversationError(
        "authority_changed",
        "Restore the original background agent grant.",
      );
    if (
      this.suiteParent &&
      limit !== this.suiteGrant?.launch?.maxBackgroundAgents
    )
      throw new ConversationError(
        "authority_changed",
        "Use the original Suite Chat background agent limit.",
      );
    if (limit !== undefined && ceilings.some((ceiling) => limit > ceiling))
      throw new ConversationError(
        "authority_changed",
        "The assignment exceeds the parent or predecessor background agent limit.",
      );
    const permissionMode =
      intent.permissionMode ??
      predecessor?.launch?.permissionMode ??
      origin?.launch?.permissionMode;
    const restriction = this.workerRestriction(
      intent,
      permissionMode,
      entry,
      predecessor,
      origin,
    );
    if (
      permissionMode &&
      (intent.provider !== "codex" ||
        (this.suiteParent && !this.suiteGrant) ||
        !(this.owner instanceof ManagerHost) ||
        !this.policy?.enforcing)
    )
      throw new ConversationError(
        "unsupported",
        "Pinned permissions require standalone managed Codex and enforcing Sentinel.",
      );
    if (
      permissionMode &&
      ((entry.parentConversationId &&
        (!origin?.launch?.permissionMode || !origin.policyDecisionId)) ||
        (predecessor?.launch?.permissionMode && !predecessor.policyDecisionId))
    )
      throw new ConversationError(
        "authority_changed",
        "The parent or predecessor has no verified Codex permission grant.",
      );
    const inheritance = await inheritedResources(
      this.owner,
      this.policy?.enforcementIdentity,
      intent,
      entry.parentConversationId,
      origin,
      predecessor,
      permissionMode,
    );
    const individual = group
      ? undefined
      : await this.providerStarts?.prepare(
          entry.ownerOperationId,
          { ...intent, delegated: true },
          entry,
        );
    const requirement = group
      ? await this.policy?.providerRequirement(group, entry)
      : undefined;
    const capture =
      requirement?.funded && intent.provider === "opencode"
        ? await this.fundedCapture(entry, intent, restriction, requirement)
        : undefined;
    const provider = group
      ? capture
        ? undefined
        : await this.providerStart(requirement, entry, intent)
      : individual;
    const startBinding = capture?.binding ?? provider?.binding;
    const quota =
      this.policy &&
      intent.provider === "opencode" &&
      !capture &&
      this.quotaMaxAge !== undefined
        ? await conversationLaunchQuotaContext(
            this.owner,
            intent,
            this.quotaMaxAge,
          )
        : undefined;
    if (
      provider &&
      quota &&
      quota.evidence?.fingerprint !==
        provider.executable.quota_evidence.fingerprint
    )
      throw new ConversationError(
        "delegation_provider_route_unavailable",
        "The selected OpenRouter launch changed during review.",
      );
    if (inheritance && provider && provider.executable.cwd !== intent.cwd)
      throw new ConversationError(
        "authority_changed",
        "The provider changed the inherited workspace.",
      );
    const access = await this.suiteWorkerAccess(
      predecessor && replacement
        ? {
            sourceOperationId: predecessor.ownerOperationId,
            assignmentId: replacement.assignmentId,
            attemptId: replacement.attemptId,
            conversationId: replacement.conversationId,
            turnId: replacement.turnId,
          }
        : undefined,
    );
    if (
      access &&
      (permissionMode ||
        access.parent.environmentId !== intent.environmentId ||
        access.parent.cwd !== (provider?.executable.cwd ?? intent.cwd) ||
        intent.provider !== "codex")
    )
      throw new ConversationError(
        "authority_changed",
        "The reviewed worker does not match the Suite Chat target.",
      );
    const wait = configuredRequestWait(Boolean(this.policy?.enforcing));
    const assignment = {
      ...intent,
      ...(access && { permissionMode: access.ceiling }),
      ...(restriction === "read-only" && { permissionMode: restriction }),
      ...(restriction === "report-only" && {
        opencodeWorkerTools: restriction,
      }),
      ...(inheritance && { inheritedResources: inheritance.handoff }),
      ...(disableGoals && { disableGoals }),
      ...(limit !== undefined && { maxBackgroundAgents: limit }),
      ...(permissionMode && { permissionMode }),
      ...(capture && {
        fundedCapture: {
          ...capture.binding,
          ...(capture.quota?.account_remaining_microusd !== undefined && {
            check_credits: true as const,
          }),
          ...(this.quotaMaxAge && { max_age_seconds: this.quotaMaxAge }),
        },
      }),
      ...(!provider && quota?.evidence && { expectedQuota: quota.evidence }),
      cwd: provider?.executable.cwd ?? intent.cwd,
      operationId: entry.ownerOperationId,
      concurrent,
      peerGroupId,
      replacement,
      expectedStartRoute: provider?.executable,
    };
    let verifyRoute: (() => Promise<void>) | undefined;
    if (!this.policy) delegationActionReview(this.journal, entry, undefined);
    if (this.policy) {
      const launch = {
        provider: assignment.provider,
        environmentId: assignment.environmentId,
        cwd: assignment.cwd,
        ...inheritance?.launch,
        ...(restriction && { workerRestriction: restriction }),
        ...(disableGoals && { disableGoals }),
        ...(limit !== undefined && { maxBackgroundAgents: limit }),
        ...(permissionMode && { permissionMode }),
      };
      const parentTarget =
        access?.parent ??
        origin?.launch ??
        (await this.unpinnedParentTarget(entry.parentConversationId));
      if (
        authority &&
        ((entry.parentConversationId && !parentTarget) ||
          (predecessor && !predecessor.launch))
      )
        throw new ConversationError(
          "data_classification_denied",
          "The assignment source has no verified workspace.",
        );
      const { authorized, verify } = await this.policy.assignment(
        authority
          ? {
              parent: parentTarget ? hash(parentTarget.cwd) : null,
              predecessor: predecessor?.launch
                ? hash(predecessor.launch.cwd)
                : null,
            }
          : undefined,
        entry,
        predecessor ? "reassign" : "assign",
        predecessor?.assignmentId ?? intent.environmentId,
        {
          provider: intent.provider,
          ...(intent.model && { model: intent.model }),
          ...quota?.context,
          ...(wait && { cancel_unanswered_seconds: wait }),
          ...(capture?.quota && { delegation_capture_quota: capture.quota }),
          environment_id: intent.environmentId,
          parent_conversation_id: entry.parentConversationId,
          ...(origin?.forkDecisionId && {
            fork_decision_id: origin.forkDecisionId,
          }),
          notify_parent: entry.notifyParent ?? false,
          concurrent: concurrent ?? false,
          peer_group_id: peerGroupId ?? null,
          working_directory: hash(launch.cwd),
          parent_target: targetComparison(parentTarget, launch),
          ...inheritance?.context,
          ...(restriction === "report-only" && {
            opencode_worker_tools: restriction,
          }),
          ...(restriction === "read-only" && {
            codex_worker_restriction: restriction,
            permission_mode: restriction,
          }),
          ...(access && {
            permission_mode: access.ceiling,
            suite_delegation_access: {
              parent_mode: access.parentMode,
              predecessor_mode: access.previous?.mode ?? null,
            },
            ...(access.previous && {
              predecessor_target: targetComparison(access.previous, launch),
            }),
          }),
          ...(disableGoals && { disable_goals: true }),
          ...(limit !== undefined && {
            max_background_agents: limit,
            ...(ceilings.length > 0 && {
              background_agent_grants: {
                ...(origin?.launch?.maxBackgroundAgents !== undefined && {
                  parent: origin.policyDecisionId,
                }),
                ...(predecessor?.launch?.maxBackgroundAgents !== undefined && {
                  predecessor: predecessor.policyDecisionId,
                }),
              },
            }),
          }),
          ...(permissionMode && {
            permission_mode: permissionMode,
            predecessor_target: targetComparison(predecessor?.launch, launch),
            codex_access: {
              parent_decision_id: origin?.policyDecisionId ?? null,
              predecessor_decision_id: predecessor?.launch?.permissionMode
                ? predecessor.policyDecisionId
                : null,
            },
          }),
          delegation_tree_key: entry.ownerOperationId,
          ...(parent && { delegation_tree_parent: parent }),
          ...(group && { delegation_tree_group: group.operationId }),
          ...(predecessor && {
            delegation_tree_previous: {
              decision_id: predecessor.policyDecisionId,
              attempt_key: predecessor.ownerOperationId,
            },
          }),
          previous_assignment_id: predecessor?.assignmentId ?? null,
          previous_attempt_id: predecessor?.assignmentAttemptId ?? null,
          ...(group && this.policy.capacityAuthority
            ? {
                delegation_group_decision_id: group.policyDecisionId,
                delegation_attempt_key: entry.ownerOperationId,
                delegation_previous_key: predecessor?.ownerOperationId ?? null,
                ...(this.spend && {
                  delegation_delivery_digest: hash(
                    delegationTaskPayload(assignment, wait),
                  ),
                }),
              }
            : {}),
          ...(replacement
            ? {
                previous_conversation_id: replacement.conversationId,
                previous_turn_id: replacement.turnId,
                previous_control_revision: replacement.expectedControlRevision,
              }
            : {}),
          ...(individual
            ? {
                source: "conductor_delegation",
                delegation_operation_key: delegationPolicyOperationKey(entry),
                delegation_attempt_key: entry.ownerOperationId,
                conversation_provider_operation_id: entry.ownerOperationId,
                conversation_provider_start: individual.binding,
              }
            : startBinding
              ? { delegation_provider_start: startBinding }
              : {}),
        },
        hash([
          entry.digest,
          intent.cwd,
          ...(startBinding ? [startBinding] : []),
          ...(wait ? [{ cancel_unanswered_seconds: wait }] : []),
          ...(inheritance ? [inheritance.handoff] : []),
          ...(access ? [access] : []),
          ...(restriction ? [restriction] : []),
        ]),
        replacement || individual
          ? { recoverApproval: { revalidate: true } }
          : undefined,
        canDispatch,
        individual && this.providerStarts
          ? {
              authority: this.providerStarts.authority,
              digest: individual.binding.proof_digest,
              proof: JSON.stringify(individual.executable),
            }
          : undefined,
        launch,
      );
      entry = authorized;
      if (entry.status !== "pending" && entry.status !== "uncertain")
        return entry;
      if (verify) {
        verifyRoute = () => verify(authorized.policyDecisionId ?? undefined);
        await verifyRoute();
      }
      if (
        restriction &&
        (!entry.policyDecisionId ||
          entry.launch?.workerRestriction !== restriction)
      )
        throw new ConversationError(
          "policy_unavailable",
          "The worker restriction was not retained.",
        );
      if (
        inheritance &&
        (!entry.policyDecisionId ||
          entry.launch?.runtimeResourceBinding !==
            inheritance.launch.runtimeResourceBinding)
      )
        throw new ConversationError(
          "policy_unavailable",
          "Sentinel did not confirm the inherited resources.",
        );
      if (
        disableGoals &&
        (!entry.policyDecisionId || !entry.launch?.disableGoals)
      )
        throw new ConversationError(
          "policy_unavailable",
          "Sentinel did not authorize the disabled goal setting.",
        );
      if (
        limit !== undefined &&
        (!entry.policyDecisionId || entry.launch?.maxBackgroundAgents !== limit)
      )
        throw new ConversationError(
          "policy_unavailable",
          "Sentinel did not authorize this background agent limit.",
        );
      this.checkParent(
        entry.parentConversationId ?? undefined,
        entry.notifyParent ?? undefined,
      );
      if (parent) {
        const current = await this.liveDelegatedParent(
          entry.parentConversationId,
        );
        if (
          !entry.policyDecisionId ||
          current?.decision_id !== parent.decision_id ||
          current.attempt_key !== parent.attempt_key
        )
          throw new ConversationError(
            "state_changed",
            "The delegated parent changed during admission.",
          );
      }
    }
    const requestWait = admittedRequestWait(
      wait,
      entry.policyDecisionId ?? undefined,
    );
    let spendReservationId: string | undefined;
    if (group && this.policy?.capacityAuthority) {
      const policy = this.policy;
      const meterActor = await this.spend?.checkMeter();
      const reserveCapacity = async () => {
        try {
          return await policy.reserveCapacity(
            group,
            entry,
            predecessor,
            meterActor,
            startBinding,
          );
        } catch (error) {
          if (canDispatch?.() === false)
            await this.closeRevokedGroupHandoff(entry);
          throw error;
        }
      };
      let capacity = await reserveCapacity();
      if (capacity?.state === "waiting") {
        const otherAttempts = this.journal
          .reservedGroupAttempts(this.scope, this.owner.routeId)
          .filter((attempt) => attempt.operationId !== entry.operationId);
        if (otherAttempts.length) {
          await this.observeMembers(otherAttempts, AbortSignal.timeout(1500));
          capacity = await reserveCapacity();
        }
      }
      if (
        capacity?.state === "spend_waiting" &&
        capacity.reason === "delegation_predecessor_spend_unsettled" &&
        predecessor &&
        settledPredecessor?.spendReservationId &&
        (await this.spend?.settle(
          settledPredecessor.spendReservationId,
          predecessor.ownerOperationId,
        ))
      ) {
        capacity = await reserveCapacity();
      }
      if (capacity?.state === "waiting")
        throw new ConversationError(
          "delegation_capacity_waiting",
          "Active delegation capacity is occupied.",
        );
      if (capacity?.state === "start_waiting")
        throw new ConversationError(
          "delegation_start_rate_waiting",
          "The delegation group's rolling start allowance is occupied.",
        );
      if (capacity?.state === "provider_waiting")
        throw new ConversationError(
          "delegation_provider_start_rate_waiting",
          providerStartWaitMessage(capacity),
        );
      if (capacity?.state === "provider_route_required")
        throw new ConversationError(
          "delegation_provider_route_unavailable",
          "The delegation attempt requires a verified native provider route.",
        );
      if (startBinding && capacity?.state === "unconfigured")
        throw new ConversationError(
          "delegation_provider_route_unavailable",
          "Sentinel did not reserve the verified native provider route.",
        );
      if (capacity?.state === "spend_waiting") {
        if (capacity.reason === "delegation_group_cost_reviewable")
          throw new ConversationError(
            capacity.reason,
            "Review the group's finalized charges and request a higher cost limit, then retry the same operation after it takes effect.",
          );
        if (capacity.reason === "delegation_group_tokens_reviewable")
          throw new ConversationError(
            capacity.reason,
            "Request a reviewed increase to this group's token allowance, then retry the same operation once it takes effect.",
          );
        if (capacity.reason !== "delegation_predecessor_spend_unsettled")
          await this.spend?.reconcile();
        throw new ConversationError(
          "delegation_spend_waiting",
          capacity.reason === "delegation_predecessor_spend_unsettled"
            ? "The previous assignment's native spending has not settled."
            : "The paying project or delegation group has insufficient budget headroom.",
        );
      }
      if (capacity?.state === "closed" || capacity?.state === "spend_closed")
        return this.journal.finish(entry, {
          status: "failed",
          error:
            capacity.state === "spend_closed"
              ? {
                  code: "delegation_group_tokens_exhausted",
                  message: "The delegation group has used its token allowance.",
                }
              : {
                  code: "delegation_capacity_exhausted",
                  message:
                    "The delegation group has used its attempt allowance.",
                },
        });
      if (capacity?.state === "reserved") {
        spendReservationId = capacity.spend_reservation_id;
        if (
          intent.provider === "opencode" &&
          Boolean(spendReservationId) !== Boolean(capture)
        )
          throw new ConversationError(
            "delegation_spend_required",
            "A funded OpenCode assignment requires its reviewed capture route.",
          );
        if (spendReservationId && !this.spend)
          throw new ConversationError(
            "unsupported",
            "The funded group requires its original metering host.",
          );
        entry = this.journal.recordGroupCapacity(
          entry,
          "reserved",
          capacity.start_rate_required,
          Boolean(spendReservationId),
        );
        if (entry.groupCapacityState === "released") return entry;
        if (!isAdmissionOpen(entry)) return this.reportCapacity(entry);
        if (
          entry.groupStartState === "required" &&
          !this.policy.canConfirmStart
        )
          throw new ConversationError(
            "delegation_start_rate_unavailable",
            "The Sentinel policy cannot record this delegation start.",
          );
      } else if (capacity?.state !== "unconfigured")
        throw new ConversationError(
          "delegation_capacity_conflict",
          "The delegation attempt already has a terminal capacity receipt.",
        );
    }
    if (
      group &&
      group.operationId === `work-meter-${hash([entry.operationId])}` &&
      !spendReservationId
    ) {
      await this.closeRevokedGroupHandoff(entry);
      throw new ConversationError(
        "delegation_spend_required",
        "No native spending receipt was reserved for this Work assignment.",
      );
    }
    if (entry.providerStartAuthority && !individual)
      throw new ConversationError(
        "authority_changed",
        "The assignment now requires its original provider proof.",
      );
    if (individual && this.providerStarts) {
      const reservation = await this.providerStarts.reserveWithDetails(
        entry,
        individual,
      );
      if (reservation.state === "waiting")
        return this.journal.finish(entry, {
          status: "pending",
          error: {
            code: "provider_start_waiting",
            message: providerStartWaitMessage(reservation),
          },
        });
      if (reservation.state !== "reserved") return this.reconcile(entry);
    }
    if (checkBudgetBeforeHandoff && canDispatch?.() !== false)
      await checkBudgetBeforeHandoff(entry.ownerOperationId);
    if (verifyRoute) {
      try {
        await verifyRoute();
      } catch (error) {
        // Seal only a proven pre-dispatch refusal. A lost receipt must stay recoverable.
        if (
          this.confirmUnsubmittedAssignment(
            entry.operationId,
            "authority_revoked",
          )
        ) {
          const sealed = this.journal.get(entry.scope, entry.operationId);
          if (sealed) await this.reportCapacity(sealed);
        }
        throw error;
      }
    }
    if (
      (verifyRoute || canDispatch || entry.delegationHandoff !== null) &&
      !this.journal.beginDelegationHandoff(entry, canDispatch)
    ) {
      if (individual && canDispatch) {
        await this.sealUnsubmittedAssignment(
          entry.operationId,
          "authority_revoked",
        );
      } else if (spendReservationId && canDispatch)
        await this.closeRevokedGroupHandoff(entry);
      throw new ConversationError(
        "authority_revoked",
        "Delegation dispatch authority has elapsed or is unavailable.",
      );
    }
    let receipt: OwnerReceipt;
    try {
      receipt = await this.owner.delegateConversation({
        ...assignment,
        ...(requestWait && { requestWait }),
        ...(spendReservationId ? { spendReservationId } : {}),
      });
    } catch (error) {
      const confirmed =
        entry.groupStartState === null &&
        !entry.providerStartAuthority &&
        error instanceof ManagerHostError &&
        !error.uncertain &&
        error.code !== "host_unavailable";
      const outcome = this.journal.finish(entry, {
        status: confirmed
          ? error.code === "unsupported"
            ? "unsupported"
            : "failed"
          : "uncertain",
        error: confirmed
          ? { code: error.code, message: error.message }
          : {
              code: "uncertain",
              message:
                "The owner has not confirmed assignment. Inspect this operation.",
            },
      });
      return this.reportCapacity(outcome);
    }
    const { observed, snapshot } = this.observe(entry, receipt);
    if (observed.status === "uncertain" && receipt.status !== "uncertain")
      return this.reconcile(observed);
    return this.reportCapacity(
      observed,
      observed.groupStartState ? snapshot : undefined,
    );
  }

  private async fundedCapture(
    entry: JournalEntry,
    intent: AssignmentIntent,
    restriction: string | undefined,
    requirement: NonNullable<
      Awaited<ReturnType<DelegationPolicy["providerRequirement"]>>
    >,
  ) {
    if (
      !this.spend ||
      !this.owner.inspectDelegationCapture ||
      restriction !== "report-only" ||
      !intent.model?.startsWith("openrouter/")
    )
      throw new ConversationError(
        "delegation_spend_required",
        "Funded OpenCode requires a report-only worker and an explicit OpenRouter model.",
      );
    const target = {
      operation_id: entry.ownerOperationId,
      environment_id: intent.environmentId,
      cwd: intent.cwd,
      model: intent.model,
      ...(this.quotaMaxAge && { max_age_seconds: this.quotaMaxAge }),
    };
    const inspection = await this.owner.inspectDelegationCapture(target);
    const wait = z
      .strictObject({ retry_after_seconds: z.int().positive().max(86400) })
      .safeParse(inspection);
    if (wait.success)
      throw new ConversationError(
        "delegation_provider_retry_waiting",
        `Retry this OpenRouter assignment in ${wait.data.retry_after_seconds} seconds.`,
      );
    const observed = z
      .strictObject({
        binding: z.strictObject({
          route_key: z.string().regex(/^capture-openrouter:[a-f0-9]{64}$/u),
          proof_digest: z.string().regex(/^[a-f0-9]{64}$/u),
        }),
        quota: fundedOpenRouterLimits.optional(),
      })
      .safeParse(inspection);
    const retained = requirement.state === "required" && requirement.retained;
    if (
      !observed.success ||
      Boolean(observed.data.quota) !== Boolean(this.quotaMaxAge) ||
      (retained && hash(retained) !== hash(observed.data.binding))
    )
      throw new ConversationError(
        "delegation_provider_route_unavailable",
        "The funded OpenRouter route is unavailable or has changed.",
      );
    return observed.data;
  }

  private async providerStart(
    requirement: Awaited<ReturnType<DelegationPolicy["providerRequirement"]>>,
    entry: JournalEntry,
    intent: AssignmentIntent,
  ) {
    if (requirement?.state !== "required") return undefined;
    if (
      (intent.provider === "opencode" && !intent.model) ||
      !this.owner.prepareDelegatedStartRoute ||
      !this.policy?.capacityAuthority
    )
      throw new ConversationError(
        "delegation_provider_route_unavailable",
        "This assignment cannot verify its native provider route.",
      );
    const retained = requirement.retained;
    const maxAgeSeconds = this.quotaMaxAge ?? 120;
    const saved = retained
      ? this.journal.providerStartProof(entry, retained.proof_digest)
      : undefined;
    let executable: DelegatedProviderStartRoute;
    try {
      executable = delegatedProviderStartRoute.parse(
        retained
          ? saved && JSON.parse(saved)
          : await this.owner.prepareDelegatedStartRoute({
              operationId: entry.ownerOperationId,
              provider: intent.provider,
              model: intent.model,
              environmentId: intent.environmentId,
              cwd: intent.cwd,
              maxAgeSeconds,
            }),
      );
    } catch (error) {
      if (
        !(
          error instanceof ManagerHostError ||
          error instanceof z.ZodError ||
          error instanceof SyntaxError
        )
      )
        throw error;
      throw new ConversationError(
        "delegation_provider_route_unavailable",
        "The exact delegated provider route could not be verified.",
      );
    }
    const binding = {
      route_key: executable.route_key,
      proof_digest: hash(executable),
    };
    if (
      executable.provider !== intent.provider ||
      executable.model !== intent.model ||
      executable.project_id !== undefined ||
      executable.operation_id !== entry.ownerOperationId ||
      executable.environment_id !== intent.environmentId ||
      (await resolveWorkspaceDirectory(this.workspace, executable.cwd)) !==
        intent.cwd ||
      (!retained &&
        executable.quota_evidence.max_age_seconds !== maxAgeSeconds) ||
      (retained &&
        (binding.route_key !== retained.route_key ||
          binding.proof_digest !== retained.proof_digest))
    )
      throw new ConversationError(
        "delegation_provider_route_unavailable",
        "The verified provider route does not match this delegation attempt.",
      );
    if (!retained)
      this.journal.retainProviderStartProof(
        entry,
        binding.proof_digest,
        JSON.stringify(executable),
      );
    return { binding, executable };
  }

  async assignGroup(input: z.input<typeof delegationGroupInput>) {
    const request = delegationGroupInput.parse(input);
    const {
      operationId,
      parentConversationId,
      notifyParent,
      peerMessaging,
      concurrency,
      spendingLimit,
      assignments,
    } = request;
    this.checkParent(parentConversationId, notifyParent);
    const ownerOperationId = randomUUID();
    const proposed = assignments.map((member, index) => ({
      member,
      key: `delegation-member-${hash([ownerOperationId, index])}`,
    }));
    const memberOperationIds = proposed.map(({ key }) => key);
    const digest = hash(["delegation-group", request]);
    const retained = this.journal.get(this.scope, operationId);
    if (
      !retained &&
      spendingLimit &&
      (!this.spend || !this.policy?.capacityAuthority)
    )
      throw new ConversationError(
        "delegation_spend_required",
        "A group spending limit requires enforcing Sentinel and a delegation metering host.",
      );
    if (
      !retained &&
      spendingLimit &&
      assignments.some(
        ({ provider, model }) =>
          provider !== "codex" &&
          !(provider === "opencode" && model?.startsWith("openrouter/")),
      )
    )
      throw new ConversationError(
        "delegation_spend_required",
        "Group spending limits require managed Codex or captured OpenRouter assignments.",
      );
    const parent = retained
      ? undefined
      : await this.liveDelegatedParent(parentConversationId);
    const groupAdmission = retained
      ? undefined
      : await this.policy?.admitGroup(
          operationId,
          parentConversationId ?? operationId,
          digest,
          {
            parent_conversation_id: parentConversationId ?? null,
            ...(parent && { delegation_tree_parent: parent }),
            assignment_count: assignments.length,
            concurrency,
            peer_messaging: peerMessaging ?? false,
            notify_parent: notifyParent ?? false,
            ...(spendingLimit
              ? { delegation_group_spending_limit: spendingLimit }
              : {}),
          },
        );
    if (
      !retained &&
      spendingLimit &&
      !(
        groupAdmission?.spendingLimitAccepted &&
        groupAdmission?.capacityAuthority
      )
    )
      throw new ConversationError(
        "delegation_spend_required",
        "Sentinel did not confirm the group's spending limit.",
      );
    const group = this.journal.claimGroup(
      {
        kind: "delegation-group",
        scope: this.scope,
        routeId: this.owner.routeId,
        operationId,
        ownerOperationId,
        status: "pending",
        digest,
        parentConversationId,
        memberOperationIds,
        delegationPolicyAuthority: this.policy?.enforcementIdentity,
        policyDecisionId: groupAdmission?.decisionId,
        groupPolicyAuthority: groupAdmission?.capacityAuthority,
      },
      proposed.map(({ member, key }) => ({
        kind: "delegate",
        scope: this.scope,
        routeId: this.owner.routeId,
        operationId: key,
        ownerOperationId: randomUUID(),
        status: "queued",
        delegationPolicyAuthority: this.policy?.enforcementIdentity,
        delegationRouteAuthority: this.assignmentAuthority(),
        digest: assignmentDigest(
          member,
          resolve(this.workspace, member.cwd),
          parentConversationId,
          notifyParent,
        ),
        parentConversationId,
        notifyParent,
      })),
    );
    if (group.kind !== "delegation-group" || group.digest !== digest) {
      throw new ConversationError(
        "conflict",
        "This operation key already names a different request.",
      );
    }
    this.checkGroupRoute(group);
    if (group.ownerOperationId !== ownerOperationId)
      await verifyDelegationReplay(this.policy, group, "assign_group");
    if (
      group.groupPolicyAuthority &&
      group.groupPolicyAuthority !== this.policy?.capacityAuthority
    )
      throw new ConversationError(
        "authority_changed",
        "Use the original Sentinel authority for this delegation group.",
      );
    const members = this.journal.groupMembers(group);
    const intents = new Map(
      members.map((member, index) => [member.operationId, assignments[index]]),
    );

    await this.observeMembers(
      members.filter(
        ({ status, groupCapacityState }) =>
          status === "pending" ||
          status === "uncertain" ||
          groupCapacityState === "reserved",
      ),
      AbortSignal.timeout(1500),
    );
    if (group.groupPolicyAuthority) {
      for (const member of this.journal.groupMembers(group)) {
        const intent = intents.get(member.operationId);
        if (
          !intent ||
          member.status !== "uncertain" ||
          member.error?.code !== "not_found" ||
          member.ownerAttemptId
        )
          continue;
        // The owner checks the same durable key again before replaying a missing submission.
        await this.reconcile(member, undefined, async () => {
          const outcome = await this.dispatchGroupMember(
            member,
            intent,
            concurrency > 1,
            peerMessaging ? group.ownerOperationId : undefined,
          );
          return outcome === "capacity_waiting"
            ? (this.journal.get(this.scope, member.operationId) ?? member)
            : outcome;
        });
      }
    }
    while (true) {
      const queued = this.journal.startQueuedAssignments(group, concurrency);
      if (!queued.length) break;
      const dispatched = await Promise.allSettled(
        queued.map(async (entry) => {
          const intent = intents.get(entry.operationId);
          if (!intent)
            throw new ConversationError(
              "operation_state",
              "The recorded group member has no submitted intent.",
            );
          return this.dispatchGroupMember(
            entry,
            intent,
            concurrency > 1,
            peerMessaging ? group.ownerOperationId : undefined,
          );
        }),
      );
      for (const result of dispatched) {
        if (result.status === "rejected") throw result.reason;
      }
      if (
        dispatched.some(
          (result) =>
            result.status === "fulfilled" &&
            result.value === "capacity_waiting",
        )
      )
        break;
    }
    const admitted = this.journal.groupMembers(group);
    const admissionStatus = admitted.some(isAdmissionOpen)
      ? "pending"
      : "completed";
    if (admissionStatus === "completed")
      this.journal.finish(group, { status: "completed" });
    return {
      groupId: group.operationId,
      ...(group.policyDecisionId
        ? { policyDecisionId: group.policyDecisionId }
        : {}),
      admissionStatus,
      members: admitted.map(admission),
    };
  }

  async groupUsage(input: z.input<typeof delegationGroupIdInput>) {
    const { groupId } = delegationGroupIdInput.parse(input);
    const group = this.requireGroup(groupId);
    await this.authorizeRead("read_group_usage", groupId);
    if (!this.policy)
      throw new ConversationError(
        "delegation_spend_unavailable",
        "Configure the original Sentinel authority to inspect group usage.",
      );
    return this.policy.groupUsage(group);
  }

  async collectGroup(input: z.input<typeof delegationCollectionInput>) {
    const { groupId, offset, limit } = delegationCollectionInput.parse(input);
    const group = this.requireGroup(groupId);
    const members = this.journal.groupMembers(group);
    const page = members.slice(offset, offset + limit);
    await this.authorizeRead("read_group_reports", groupId, {
      offset,
      limit,
      member_digest: hash(
        page.map(({ operationId, assignmentId, assignmentAttemptId }) => [
          operationId,
          assignmentId,
          assignmentAttemptId,
        ]),
      ),
    });
    const snapshots = await this.observeMembers(
      page,
      AbortSignal.timeout(5000),
      undefined,
      Boolean(this.accessPolicy),
    );
    return {
      groupId,
      memberCount: members.length,
      nextOffset:
        offset + snapshots.length < members.length
          ? offset + snapshots.length
          : null,
      members: snapshots,
    };
  }

  async sendPeerMessage(input: z.input<typeof peerMessageInput>) {
    const message = peerMessageInput.parse(input);
    return this.peerMessaging.send(this.requireGroup(message.groupId), message);
  }

  async inspectPeerMessage(input: z.input<typeof peerMessageIdInput>) {
    const { groupId, operationId } = peerMessageIdInput.parse(input);
    const group = this.requireGroup(groupId);
    await this.authorizeRead("inspect_peer_message", groupId, {
      operation_id: operationId,
    });
    return this.peerMessaging.inspect(group, operationId);
  }

  async authorizeFollowupDispatch(operationId: string) {
    const entry = this.journal.get(this.scope, id.parse(operationId));
    if (!entry || entry.routeId !== this.owner.routeId)
      throw new ConversationError(
        "not_found",
        "No follow-up in this delegation scope.",
      );
    if (entry.kind === "peer-message" && entry.peerMessage)
      return this.peerMessaging.releaseAuthority(
        this.requireGroup(entry.peerMessage.groupId),
        entry.operationId,
      );
    if (
      entry.kind !== "parent-notification" ||
      !entry.assignmentId ||
      !entry.parentConversationId
    )
      throw new ConversationError(
        "not_found",
        "No guarded parent follow-up in this scope.",
      );
    const { task, entry: assignment } = await this.readAssignment(
      entry.assignmentId,
    );
    const report = acceptedReport(task);
    if (
      !report ||
      assignment.parentConversationId !== entry.parentConversationId ||
      assignment.assignmentAttemptId !== entry.assignmentAttemptId ||
      this.journal.replacementOf(assignment)
    )
      throw new ConversationError(
        "authority_revoked",
        "The parent notification no longer has its original assignment and accepted report.",
      );
    return this.notifications.releaseAuthority(entry, {
      assignmentId: task.task_id,
      attemptId: task.attempt_id,
      parentConversationId: entry.parentConversationId,
      carrierMessageId: report.carrierMessageId,
      outcome: report.outcome,
    });
  }

  async waitGroup(input: z.input<typeof delegationGroupWaitInput>) {
    const { groupId, timeoutMs } = delegationGroupWaitInput.parse(input);
    const group = this.requireGroup(groupId);
    await this.authorizeRead("wait_group", groupId, { timeout_ms: timeoutMs });
    const members = this.journal.groupMembers(group);
    const { timedOut, snapshot } = await waitUntil(
      timeoutMs,
      members.map(observation),
      (previous, signal) =>
        this.observeMembers(this.journal.groupMembers(group), signal, previous),
      (current) => current.every(settled),
    );
    return {
      groupId,
      timedOut,
      members: snapshot.map(({ result: _, ...member }) => member),
    };
  }

  async waitAssignment(input: z.input<typeof delegationWaitInput>) {
    const { assignmentId, timeoutMs } = delegationWaitInput.parse(input);
    const entry = this.requireAssignment(assignmentId);
    await this.authorizeRead("read_report", assignmentId, {
      attempt_id: entry.assignmentAttemptId,
      wait_timeout_ms: timeoutMs,
    });
    const { timedOut, snapshot } = await waitUntil(
      timeoutMs,
      observation(entry),
      (previous, signal) => this.observeMember(entry, signal, previous),
      settled,
    );
    return { timedOut, ...snapshot };
  }

  async inspectOperation(operationId: string) {
    const entry = this.journal.get(this.scope, id.parse(operationId));
    if (entry?.kind !== "delegate") {
      throw new ConversationError(
        "not_found",
        "No delegation operation in this scope has that key.",
      );
    }
    if (entry.routeId !== this.owner.routeId)
      throw new ConversationError(
        "owner_changed",
        "Recover this delegation on its original owner.",
      );
    await this.authorizeRead("inspect_operation", operationId);
    return admission(await this.reconcile(entry));
  }

  operationOrigin(operationId: string) {
    const entry = this.journal.get(this.scope, id.parse(operationId));
    return entry?.routeId === this.owner.routeId && entry.kind === "delegate"
      ? (entry.automationOrigin ?? undefined)
      : undefined;
  }

  assignmentBinding(assignmentId: string) {
    const entry = this.requireAssignment(assignmentId);
    return {
      attemptId: entry.assignmentAttemptId,
      parentConversationId: entry.parentConversationId,
    };
  }

  async lookupSupervisedAssignment(
    input:
      | z.input<typeof assignmentInput>
      | z.input<typeof delegationReassignmentInput>,
    expectedParent: string,
    automationOrigin?: AutomationOrigin,
  ) {
    const retained = this.journal.get(this.scope, input.operationId);
    if (!retained) return null;
    let digest: string;
    let origin = automationOrigin;
    if ("assignmentId" in input) {
      const {
        assignmentId,
        attemptId,
        operationId: _,
        ...intent
      } = delegationReassignmentInput.parse(input);
      const predecessor = this.requireAssignment(assignmentId);
      if (predecessor.assignmentAttemptId !== attemptId)
        throw new ConversationError(
          "conflict",
          "The replacement names a different predecessor attempt.",
        );
      origin =
        combineAutomationOrigins(origin, predecessor.automationOrigin) ??
        undefined;
      digest = this.replacementDigest(
        predecessor,
        intent,
        resolve(this.workspace, intent.cwd),
      );
    } else {
      const {
        operationId: _,
        parentConversationId,
        notifyParent,
        ...intent
      } = assignmentInput.parse(input);
      digest = assignmentDigest(
        intent,
        resolve(this.workspace, intent.cwd),
        parentConversationId,
        notifyParent,
      );
    }
    if (
      retained.kind !== "delegate" ||
      retained.routeId !== this.owner.routeId ||
      retained.parentConversationId !== expectedParent ||
      retained.digest !== digest ||
      (origin && hash(retained.automationOrigin) !== hash(origin))
    )
      throw new ConversationError(
        "receipt_mismatch",
        "The owner journal contains a different supervised assignment.",
      );
    await verifyDelegationReplay(
      this.policy,
      retained,
      "assignmentId" in input ? "reassign" : "assign",
    );
    return this.inspectOperation(retained.operationId);
  }

  async suiteChildren(after: number) {
    if (!this.suiteParent)
      throw new ConversationError(
        "unsupported",
        "This command requires a Suite Chat.",
      );
    await this.authorizeRead("list_children", this.suiteParent, { after });
    const page = this.journal.list(this.scope, this.owner.routeId, after, 100);
    return {
      children: page.records
        .map(({ entry }) => entry)
        .filter(
          (entry) =>
            entry.kind === "delegate" &&
            entry.status === "completed" &&
            entry.parentConversationId === this.suiteParent &&
            entry.assignmentId &&
            entry.assignmentAttemptId &&
            entry.conversationId,
        )
        .map(admission),
      nextAfter: page.nextAfter,
    };
  }

  async inspect(assignmentId: string) {
    const entry = this.requireAssignment(assignmentId);
    await this.authorizeRead("inspect", assignmentId, {
      attempt_id: entry.assignmentAttemptId,
    });
    const task = await readAssignmentTask(this.owner, entry);
    const cancellationOrigin = await this.cancellation.originForCancelledTask(
      entry,
      task,
    );
    return {
      ...assignmentStatus(entry, task),
      ...(cancellationOrigin && {
        cancellationLineage: combineAutomationOrigins(
          cancellationOrigin,
          entry.automationOrigin,
        )?.lineage,
      }),
    };
  }

  async cancelAssignment(
    input: z.input<typeof delegationCancellationInput>,
    canDispatch?: () => boolean,
    automationOrigin?: AutomationOrigin,
  ) {
    const { assignmentId, attemptId, operationId } =
      delegationCancellationInput.parse(input);
    const assignment = this.requireAssignment(assignmentId);
    if (assignment.assignmentAttemptId !== attemptId)
      throw new ConversationError(
        "conflict",
        "Cancellation must target the recorded assignment attempt.",
      );
    return this.cancellation.cancel(
      assignment,
      operationId,
      canDispatch,
      automationOrigin && automationOriginSchema.parse(automationOrigin),
    );
  }

  async inspectCancellation(operationId: string) {
    const entry = this.journal.get(this.scope, id.parse(operationId));
    if (
      entry?.kind !== "delegate-cancel" ||
      entry.routeId !== this.owner.routeId
    )
      throw new ConversationError(
        "not_found",
        "No cancellation on this host belongs to this scope.",
      );
    await this.authorizeRead("inspect_cancellation", operationId, {
      attempt_id: entry.assignmentAttemptId,
    });
    return this.cancellation.inspect(entry);
  }

  async reassign(
    input: z.input<typeof delegationReassignmentInput>,
    canDispatch?: () => boolean,
    automationOrigin?: AutomationOrigin,
  ) {
    const { assignmentId, attemptId, operationId, ...intent } =
      delegationReassignmentInput.parse(input);
    const predecessor = this.requireAssignment(assignmentId);
    if (predecessor.assignmentAttemptId !== attemptId)
      throw new ConversationError(
        "conflict",
        "Reassignment must target the recorded assignment attempt.",
      );
    const cwd = resolve(this.workspace, intent.cwd);
    assertWithin(this.workspace, cwd);
    const digest = this.replacementDigest(predecessor, intent, cwd);
    const existing = this.journal.get(this.scope, operationId);
    const origin = combineAutomationOrigins(
      automationOrigin && automationOriginSchema.parse(automationOrigin),
      predecessor.automationOrigin,
    );
    const { created, entry: retained } = existing
      ? { created: false, entry: existing }
      : await this.admitReplacement(
          predecessor,
          operationId,
          digest,
          intent,
          cwd,
          origin,
          canDispatch,
        );
    if (retained.operationId !== operationId)
      throw new ConversationError(
        "conflict",
        "This attempt already has a recorded replacement.",
      );
    if (
      retained.kind !== "delegate" ||
      retained.routeId !== this.owner.routeId ||
      retained.predecessorOperationId !== predecessor.operationId ||
      retained.digest !== digest ||
      !retained.launch
    )
      throw new ConversationError(
        "conflict",
        "The operation key already names a different request.",
      );
    if (!created)
      await verifyDelegationReplay(this.policy, retained, "reassign");
    const directory = retained.launch.cwd;
    const entry =
      automationOrigin && origin
        ? this.journal.retainAutomationOrigin(retained, origin)
        : retained;
    if (canDispatch?.() === false) {
      const closed = await this.closeRevokedGroupHandoff(entry);
      if (closed)
        return {
          ...admission(closed),
          previousAssignmentId: assignmentId,
          previousAttemptId: attemptId,
        };
    }
    const dispatch = async () => {
      if (
        (await resolveWorkspaceDirectory(this.workspace, directory)) !==
        directory
      )
        throw new ConversationError(
          "workspace_scope",
          "The recorded replacement directory has changed.",
        );
      return this.dispatch(
        entry,
        { ...intent, cwd: directory },
        undefined,
        undefined,
        canDispatch,
      );
    };
    const replacement = created
      ? await dispatch()
      : await this.reconcile(entry, undefined, dispatch);
    return {
      ...admission(replacement),
      previousAssignmentId: assignmentId,
      previousAttemptId: attemptId,
    };
  }

  private replacementDigest(
    predecessor: JournalEntry,
    intent: AssignmentIntent,
    cwd: string,
  ) {
    return hash([
      "reassign",
      predecessor.operationId,
      predecessor.assignmentId,
      predecessor.assignmentAttemptId,
      { ...intent, cwd },
    ]);
  }

  interventionLineage(assignmentId: string, attemptId: string) {
    const entry = this.requireAssignment(assignmentId);
    if (entry.assignmentAttemptId !== attemptId)
      throw new ConversationError(
        "conflict",
        "The lineage lookup must target the recorded assignment attempt.",
      );

    const visited = new Set([entry.operationId]);
    let root: JournalEntry = entry;
    while (root.predecessorOperationId) {
      const predecessor = this.journal.get(
        this.scope,
        root.predecessorOperationId,
      );
      if (
        predecessor?.kind !== "delegate" ||
        predecessor.routeId !== entry.routeId ||
        !predecessor.assignmentId ||
        !predecessor.assignmentAttemptId ||
        this.journal.replacementOf(predecessor)?.operationId !==
          root.operationId ||
        visited.has(predecessor.operationId)
      )
        throw new ConversationError(
          "conflict",
          "The retained delegation lineage is inconsistent.",
        );
      visited.add(predecessor.operationId);
      root = predecessor;
    }

    const assignmentIds = new Set<string>();
    for (
      let member: JournalEntry | undefined = root;
      member?.assignmentId;
      member = this.journal.replacementOf(member)
    ) {
      if (!member.assignmentAttemptId || assignmentIds.has(member.assignmentId))
        throw new ConversationError(
          "conflict",
          "The retained delegation lineage is inconsistent.",
        );
      assignmentIds.add(member.assignmentId);
    }
    return { assignmentId, attemptId, assignmentIds: [...assignmentIds] };
  }

  async lineage(assignmentId: string) {
    const entry = this.requireAssignment(assignmentId);
    await this.authorizeRead("read_lineage", assignmentId, {
      attempt_id: entry.assignmentAttemptId,
    });
    const previous = entry.predecessorOperationId
      ? this.journal.get(this.scope, entry.predecessorOperationId)
      : undefined;
    const successor = this.journal.replacementOf(entry);
    return {
      assignmentId,
      attemptId: entry.assignmentAttemptId,
      previous:
        previous?.kind === "delegate" && previous.routeId === entry.routeId
          ? admission(previous)
          : null,
      replacement: successor
        ? admission(await this.reconcile(successor))
        : null,
    };
  }

  private async admitReplacement(
    predecessor: JournalEntry,
    operationId: string,
    digest: string,
    intent: AssignmentIntent,
    cwd: string,
    automationOrigin: AutomationOrigin | null,
    canDispatch?: () => boolean,
  ) {
    const { target } = await this.requireSettledPredecessor(predecessor);
    this.checkParent(
      predecessor.parentConversationId ?? undefined,
      predecessor.notifyParent ?? undefined,
    );
    const directory = await resolveWorkspaceDirectory(this.workspace, cwd);
    // A predecessor has one replacement slot. Reject invalid selections before
    // claiming it, and verify the live grant again at dispatch.
    this.workerRestriction(intent, intent.permissionMode, predecessor);
    if (intent.inheritResources || intent.allowResourceDelegation) {
      const { origin } = await this.assignmentParent(
        predecessor.parentConversationId,
        intent,
      );
      await inheritedResources(
        this.owner,
        this.policy?.enforcementIdentity,
        { ...intent, cwd: directory },
        predecessor.parentConversationId,
        origin,
        predecessor,
        intent.permissionMode ??
          predecessor.launch?.permissionMode ??
          origin?.launch?.permissionMode,
      );
    }
    if (canDispatch?.() === false)
      throw new ConversationError(
        "authority_revoked",
        "The replacement's dispatch authority has elapsed.",
      );
    return this.journal.claimReplacement(
      {
        kind: "delegate",
        scope: this.scope,
        routeId: this.owner.routeId,
        operationId,
        ownerOperationId: randomUUID(),
        status: "pending",
        digest,
        predecessorOperationId: predecessor.operationId,
        automationOrigin,
        ...(canDispatch && { delegationHandoff: "pending" }),
        delegationPolicyAuthority: this.policy?.enforcementIdentity,
        delegationRouteAuthority: this.assignmentAuthority(),
        groupOperationId: predecessor.groupOperationId,
        replacementControlRevision: target.expectedControlRevision,
        parentConversationId: predecessor.parentConversationId,
        notifyParent: predecessor.notifyParent,
        launch: {
          cwd: directory,
          provider: intent.provider,
          environmentId: intent.environmentId,
        },
      },
      predecessor,
    );
  }

  private async requireSettledPredecessor(entry: JournalEntry) {
    const { conversationId, turnId } = entry;
    if (entry.status !== "completed" || !conversationId || !turnId)
      throw new ConversationError(
        "assignment_not_ready",
        "The previous assignment has no confirmed conversation and turn.",
      );
    const task = await readAssignmentTask(this.owner, entry);
    if (!["completed", "failed", "cancelled"].includes(task.status))
      throw new ConversationError(
        "assignment_not_settled",
        "Wait for the previous assignment to settle before reassigning it.",
      );
    if (!this.owner.result)
      throw new ConversationError(
        "unsupported",
        "This owner cannot verify the previous assigned turn.",
      );
    let raw: JsonValue;
    try {
      raw = await this.owner.result(conversationId, turnId);
    } catch (error) {
      if (error instanceof ManagerHostError && error.code === "not_found")
        throw new ConversationError(
          "assignment_not_settled",
          "The previous assigned turn has no confirmed terminal result.",
        );
      throw error;
    }
    const result = assignedTurnResult.safeParse(raw);
    if (
      !result.success ||
      result.data.turn_id !== turnId ||
      result.data.operation_id !== task.assigned_operation_id ||
      (task.execution_outcome !== undefined &&
        task.execution_outcome !== result.data.status)
    )
      throw new ConversationError(
        "receipt_mismatch",
        "The owner returned different evidence for the previous assigned turn.",
      );
    if (!task.control_revision)
      throw new ConversationError(
        "unsupported",
        "The owner cannot verify delegation replacement state.",
      );
    // The worker result and task ledger are separate reads. A report can
    // precede the end of inference, and funding is outside the control revision.
    const current = await readAssignmentTask(this.owner, entry);
    if (
      current.control_revision !== task.control_revision ||
      current.assigned_operation_id !== task.assigned_operation_id ||
      current.spend_reservation_id !== task.spend_reservation_id ||
      current.status !== task.status ||
      current.execution_outcome !== task.execution_outcome
    )
      throw new ConversationError(
        "state_changed",
        "The previous assignment changed while confirming its terminal result.",
      );
    await this.reportCapacity(entry, {
      ...task,
      execution_outcome: result.data.status,
    });
    return {
      target: {
        assignmentId: task.task_id,
        attemptId: task.attempt_id,
        conversationId,
        turnId,
        expectedControlRevision: task.control_revision,
      },
      spendReservationId: task.spend_reservation_id,
    };
  }

  // Work opens short-lived, per-checkout owners. Settle the exact native
  // attempt during observation even if the periodic meter has not run yet.
  async reconcileWorkSpend(operationId: string) {
    const entry = this.journal.get(this.scope, operationId);
    if (
      entry?.kind !== "delegate" ||
      entry.routeId !== this.owner.routeId ||
      entry.groupOperationId !== `work-meter-${hash([operationId])}`
    )
      return;
    if (!this.spend)
      throw new ConversationError(
        "delegation_spend_required",
        "Restore the enrolled delegation meter.",
      );
    if (!entry.assignmentId || !entry.assignmentAttemptId) {
      await this.spend.reconcile();
      return;
    }
    await this.authorizeRead("inspect", entry.assignmentId, {
      attempt_id: entry.assignmentAttemptId,
    });
    const task = await readAssignmentTask(this.owner, entry);
    if (
      !task.spend_reservation_id ||
      task.attempt_id !== entry.assignmentAttemptId
    )
      throw new ConversationError(
        "conflict",
        "Restore the original delegation spending receipt.",
      );
    await this.spend.settle(task.spend_reservation_id, entry.ownerOperationId);
    await this.reportCapacity(entry, task);
  }

  async result(assignmentId: string) {
    return this.readReport(assignmentId, this.requireAssignment(assignmentId));
  }

  async resultForAttempt(assignmentId: string, attemptId: string) {
    const entry = this.requireAssignment(assignmentId);
    if (entry.assignmentAttemptId !== attemptId)
      throw new ConversationError(
        "receipt_mismatch",
        "The report does not belong to the pinned assignment attempt.",
      );
    return this.readReport(assignmentId, entry);
  }

  private async readReport(
    assignmentId: string,
    entry: JournalEntry & { assignmentAttemptId: string },
  ) {
    await this.authorizeRead("read_report", assignmentId, {
      attempt_id: entry.assignmentAttemptId,
    });
    const task = await readAssignmentTask(this.owner, entry);
    const automationOrigin = combineAutomationOrigins(
      await this.cancellation.originForCancelledTask(entry, task),
      entry.automationOrigin,
    );
    return {
      assignmentId: task.task_id,
      attemptId: task.attempt_id,
      status: task.status,
      result: acceptedReport(task),
      ...(automationOrigin ? { automationOrigin } : {}),
    };
  }

  get scheduledRoute() {
    return `delegation:${hash([this.scope, this.owner.routeId])}`;
  }

  operationChanges(after: number, limit: number) {
    return this.journal.changes(
      this.scope,
      this.owner.routeId,
      ["delegate"],
      after,
      limit,
    );
  }

  async notifyParent(assignmentId: string, signal?: AbortSignal) {
    const { task, entry } = await this.readAssignment(assignmentId, signal);
    const parentConversationId = entry.parentConversationId;
    if (!parentConversationId) {
      throw new ConversationError(
        "parent_unbound",
        "This assignment has no recorded parent conversation.",
      );
    }
    const report = acceptedReport(task);
    if (!report)
      throw new ConversationError(
        "report_not_ready",
        "The owner has not accepted a report for this attempt.",
      );
    return this.notifications.notify(
      {
        assignmentId,
        attemptId: task.attempt_id,
        parentConversationId,
        carrierMessageId: report.carrierMessageId,
        outcome: report.outcome,
      },
      signal,
    );
  }

  parentNotification(assignmentId: string) {
    const entry = this.requireAssignment(assignmentId);
    return this.authorizeRead("inspect_parent_notification", assignmentId, {
      attempt_id: entry.assignmentAttemptId,
    }).then(() =>
      this.notifications.inspect(assignmentId, entry.assignmentAttemptId),
    );
  }

  watchParentNotifications(
    signal: AbortSignal,
    onFailure: (assignmentId: string, error: unknown) => void,
  ) {
    return this.notifications.watch(
      signal,
      (entry, attemptSignal) => this.notifyCandidate(entry, attemptSignal),
      onFailure,
    );
  }

  sweepParentNotifications(
    after: string,
    onFailure: (id: string, error: unknown) => void,
  ) {
    return this.notifications.sweep(
      after,
      (entry, signal) => this.notifyCandidate(entry, signal),
      onFailure,
    );
  }

  private async notifyCandidate(entry: JournalEntry, signal: AbortSignal) {
    const assignment = entry.assignmentId
      ? entry
      : await this.reconcile(entry, signal);
    if (assignment.assignmentId && !signal.aborted) {
      await this.notifyParent(assignment.assignmentId, signal);
    }
  }

  async events(input: z.infer<typeof delegationEventsInput>) {
    const {
      assignmentId,
      afterSequence = 0,
      limit = 50,
    } = delegationEventsInput.parse(input);
    const entry = this.requireAssignment(assignmentId);
    await this.authorizeRead("read_events", assignmentId, {
      attempt_id: entry.assignmentAttemptId,
      after_sequence: afterSequence,
      limit,
    });
    const page = eventsPage.parse(
      await this.owner.delegationEvents(assignmentId, afterSequence, limit),
    );
    let sequence = afterSequence;
    for (const event of page.events) {
      if (
        event.task_id !== assignmentId ||
        event.attempt_id !== entry.assignmentAttemptId ||
        event.sequence <= sequence
      ) {
        throw new ConversationError(
          "receipt_mismatch",
          "Report events do not match the recorded assignment attempt.",
        );
      }
      sequence = event.sequence;
    }
    if (
      page.task_id !== assignmentId ||
      page.next_after !== sequence ||
      page.events.length > limit
    ) {
      throw new ConversationError(
        "receipt_mismatch",
        "The owner returned an invalid assignment event page.",
      );
    }
    return {
      assignmentId,
      nextAfter: page.next_after,
      events: page.events.map((event) => {
        const base = { sequence: event.sequence, attemptId: event.attempt_id };
        switch (event.type) {
          case "task.result.refused":
            return { ...base, type: event.type, decisionId: event.decision_id };
          case "task.result.acknowledgment_review":
            return {
              ...base,
              type: event.type,
              carrierMessageId: event.carrier_message_id,
              review: acknowledgmentReviewView(event.review),
            };
          default:
            return {
              ...base,
              type: event.type,
              outcome: event.outcome,
              carrierMessageId: event.carrier_message_id,
            };
        }
      }),
    };
  }

  close() {
    if (this.spendTimer) clearInterval(this.spendTimer);
    this.journal.close();
  }

  private authorizeRead(
    action: string,
    target: string,
    query: NonNullable<GovernedOperation["context"]> = {},
  ) {
    return authorizeScopedRead(
      this.accessPolicy,
      {
        operation: `delegation.${action}`,
        scope: hash(this.scope),
        route: this.owner.routeId,
        target,
      },
      query,
    );
  }

  private ownsParent(conversationId: string) {
    if (this.suiteParent !== undefined)
      return conversationId === this.suiteParent;
    return this.journal.ownsConversation(
      this.scope,
      this.owner.routeId,
      conversationId,
    );
  }

  private delegatedParent(id: string) {
    if (this.suiteParent !== undefined || !this.policy?.supportsDelegationTrees)
      return undefined;
    return this.journal.delegatedParent(this.scope, this.owner.routeId, id);
  }

  private async liveDelegatedParent(id?: string | null) {
    if (!id || this.ownsParent(id)) return undefined;
    const parent = this.delegatedParent(id);
    if (
      !parent?.policyDecisionId ||
      !parent.assignmentAttemptId ||
      !parent.turnId
    )
      throw new ConversationError(
        "not_found",
        "The parent has no governed assignment in this scope.",
      );
    const task = await readAssignmentTask(this.owner, parent);
    if (
      task.cancellation_requested ||
      this.journal.replacementOf(parent) ||
      !["running", "waiting", "needs_input"].includes(task.status)
    )
      throw new ConversationError(
        "assignment_not_ready",
        "A delegated parent must be an active, current attempt.",
      );
    return {
      decision_id: parent.policyDecisionId,
      attempt_key: parent.ownerOperationId,
    };
  }

  private checkParent(parentConversationId?: string, notifyParent?: boolean) {
    if (notifyParent && !parentConversationId) {
      throw new ConversationError(
        "validation",
        "Parent notification requires a parent conversation.",
      );
    }
    if (parentConversationId && !this.ownsParent(parentConversationId)) {
      if (
        !notifyParent &&
        this.delegatedParent(parentConversationId)?.policyDecisionId
      )
        return;
      throw new ConversationError(
        "not_found",
        "The parent conversation does not belong to this scope and host.",
      );
    }
  }

  private requireGroup(groupId: string) {
    const group = this.journal.get(this.scope, groupId);
    if (group?.kind !== "delegation-group") {
      throw new ConversationError(
        "not_found",
        "No delegation group in this scope has that ID.",
      );
    }
    this.checkGroupRoute(group);
    return group;
  }

  private checkGroupRoute(group: JournalEntry) {
    if (group.routeId !== this.owner.routeId) {
      throw new ConversationError(
        "owner_changed",
        "Recover this delegation group on its original owner.",
      );
    }
  }

  private async dispatchGroupMember(
    entry: JournalEntry,
    intent: AssignmentIntent,
    concurrent: boolean,
    peerGroupId?: string,
  ) {
    let cwd: string;
    try {
      cwd = await resolveWorkspaceDirectory(
        this.workspace,
        resolve(this.workspace, intent.cwd),
      );
    } catch (error) {
      const failure =
        error instanceof ConversationError
          ? { code: error.code, message: error.message }
          : {
              code: "workspace_scope",
              message: "The assignment directory could not be opened.",
            };
      return this.journal.finish(entry, { status: "failed", error: failure });
    }
    try {
      return await this.dispatch(
        entry,
        { ...intent, cwd },
        concurrent || undefined,
        peerGroupId,
      );
    } catch (error) {
      if (
        error instanceof ConversationError &&
        (error.code === "data_classification_denied" ||
          error.code === "configuration" ||
          error.code === "policy_unavailable")
      ) {
        const current = this.journal.get(entry.scope, entry.operationId);
        if (current?.status === "failed") return current;
        this.journal.requeueUnsubmittedAssignment(entry, true);
        throw error;
      }
      if (
        error instanceof ConversationError &&
        [
          "delegation_capacity_waiting",
          "delegation_start_rate_waiting",
          "delegation_provider_start_rate_waiting",
          "delegation_provider_retry_waiting",
          "delegation_provider_route_unavailable",
          "delegation_spend_waiting",
          "delegation_group_tokens_reviewable",
          "delegation_group_cost_reviewable",
        ].includes(error.code)
      ) {
        this.journal.requeueUnsubmittedAssignment(
          entry,
          true,
          error.code === "delegation_provider_retry_waiting" ||
            error.code === "delegation_group_tokens_reviewable" ||
            error.code === "delegation_group_cost_reviewable"
            ? { code: error.code, message: error.message }
            : undefined,
        );
        return "capacity_waiting" as const;
      }
      if (error instanceof SentinelPolicyError) {
        const reason = error.decision?.reason;
        const subject = error.decision?.estimate_subject;
        if (
          (reason === "budget_estimate_unverified" ||
            reason === "budget_estimate_stale") &&
          (subject?.operation === "delegation.assign" ||
            subject?.operation === "delegation.reassign") &&
          subject.intent_digest
        ) {
          this.journal.requeueUnsubmittedAssignment(entry, true, {
            code: reason,
            message: error.message,
            estimateSubject: subject,
          });
          return "capacity_waiting" as const;
        }
        if (
          error.code === "policy_denied" &&
          error.decision?.decision_id &&
          [
            "deny_rule_matched",
            "no_matching_allow",
            "invalid_request_context",
            "worker_grant_inactive",
          ].includes(error.decision.reason)
        ) {
          const denied = this.journal.recordDispatchDecision(
            entry,
            error.decision.decision_id,
          );
          return this.journal.finish(denied, {
            status: "failed",
            error: { code: error.code, message: error.message },
          });
        }
        this.journal.requeueUnsubmittedAssignment(
          entry,
          Boolean(entry.groupOperationId && this.policy?.capacityAuthority),
        );
        throw error;
      }
      if (!(error instanceof ConversationError || error instanceof z.ZodError))
        throw error;
      return this.journal.finish(entry, {
        status: "uncertain",
        error: {
          code: "receipt_mismatch",
          message: "The owner returned an invalid assignment receipt.",
        },
      });
    }
  }

  private async observeMembers(
    entries: JournalEntry[],
    signal?: AbortSignal,
    previous?: MemberObservation[],
    requireRetainedAttempt = false,
  ) {
    const snapshots = [];
    for (let offset = 0; offset < entries.length; offset += 8) {
      snapshots.push(
        ...(await Promise.all(
          entries
            .slice(offset, offset + 8)
            .map((entry, index) =>
              this.observeMember(
                entry,
                signal,
                previous?.[offset + index],
                requireRetainedAttempt,
              ),
            ),
        )),
      );
    }
    return snapshots;
  }

  private async observeMember(
    entry: JournalEntry,
    signal?: AbortSignal,
    previous = observation(entry),
    requireRetainedAttempt = false,
  ): Promise<MemberObservation> {
    let current = { ...previous, admission: admission(entry) };
    if (
      (entry.groupCapacityState !== "reserved" &&
        (previous.assignment || !entry.assignmentId) &&
        settled(current)) ||
      entry.status === "queued" ||
      signal?.aborted
    )
      return current;
    try {
      const observed = await this.reconcile(entry, signal);
      current = {
        ...current,
        admission: admission(observed),
        observationError: null,
      };
      if (
        !observed.assignmentId ||
        (requireRetainedAttempt &&
          (observed.assignmentId !== entry.assignmentId ||
            observed.assignmentAttemptId !== entry.assignmentAttemptId))
      ) {
        await this.reportCapacity(observed);
        return current;
      }
      const task = await readAssignmentTask(this.owner, observed, signal);
      await this.reportCapacity(observed, task);
      return {
        admission: current.admission,
        assignment: assignmentStatus(observed, task),
        result: acceptedReport(task),
        observationError: null,
      };
    } catch (error) {
      if (signal?.aborted) return current;
      if (
        !(
          error instanceof ConversationError ||
          error instanceof ManagerHostError ||
          error instanceof z.ZodError
        )
      )
        throw error;
      const failure =
        error instanceof z.ZodError
          ? {
              code: "receipt_mismatch",
              message: "The owner returned invalid assignment evidence.",
            }
          : { code: error.code, message: error.message };
      return { ...current, observationError: failure };
    }
  }

  private async closeRevokedGroupHandoff(entry: JournalEntry) {
    if (
      !this.spend ||
      !entry.policyDecisionId ||
      !entry.groupOperationId ||
      !this.policy?.capacityAuthority ||
      this.requireGroup(entry.groupOperationId).groupPolicyAuthority !==
        this.policy.capacityAuthority ||
      !this.confirmUnsubmittedAssignment(entry.operationId, "authority_revoked")
    )
      return undefined;
    const closed = this.journal.get(this.scope, entry.operationId);
    return closed && this.reportCapacity(closed);
  }

  private async reportCapacity(
    entry: JournalEntry,
    task?: z.infer<typeof taskSchema>,
  ) {
    if (!entry.groupOperationId && entry.providerStartAuthority)
      return this.providerStarts?.report(entry) ?? entry;
    if (
      entry.groupOperationId &&
      entry.groupOperationId === `work-meter-${hash([entry.operationId])}` &&
      !isAdmissionOpen(entry)
    ) {
      const group = this.requireGroup(entry.groupOperationId);
      if (isAdmissionOpen(group))
        this.journal.finish(group, { status: "completed" });
    }
    const seal = needsPreDispatchSeal(entry);
    if (
      (entry.groupCapacityState !== "reserved" && !seal) ||
      !entry.groupOperationId ||
      !this.policy?.capacityAuthority
    )
      return entry;
    const group = this.requireGroup(entry.groupOperationId);
    if (group.groupPolicyAuthority !== this.policy.capacityAuthority)
      return entry;
    const executionId = task?.execution_id ?? entry.conversationId;
    // A funded prompt needs its exact session bound for steering even when
    // the project has no rolling start limit. Only upgrade an observed start.
    if (
      entry.delegationFunded &&
      !entry.groupStartState &&
      executionId &&
      entry.assignmentId &&
      entry.assignmentAttemptId &&
      entry.turnId &&
      this.policy.canConfirmStart
    )
      entry = this.journal.recordGroupCapacity(entry, "reserved", true);
    if (entry.groupStartState === "required" && executionId) {
      try {
        const confirmed = await this.policy.confirmStart(
          group,
          entry,
          executionId,
        );
        if (confirmed?.state === "started")
          entry = this.journal.confirmGroupStart(entry);
      } catch (error) {
        // Keep the exact reservation available for a later confirmation or settlement.
        if (!(error instanceof SentinelPolicyError)) throw error;
      }
      if (entry.groupStartState === "required") return entry;
    }
    const terminal = ["completed", "failed", "cancelled"];
    if (
      task
        ? !terminal.includes(
            task.execution_outcome ??
              (task.turn_id === null &&
              ["failed", "cancelled"].includes(task.status)
                ? task.status
                : ""),
          )
        : !!entry.assignmentId ||
          !["failed", "unsupported"].includes(entry.status)
    )
      return entry;
    try {
      const capacity = await this.policy.settleCapacity(group, entry, seal);
      if (
        capacity?.state === "settled" ||
        capacity?.state === "unsubmitted" ||
        (seal &&
          entry.groupCapacityState === null &&
          capacity?.state === "unconfigured")
      )
        return this.journal.recordGroupCapacity(entry, "released");
    } catch (error) {
      if (!(error instanceof SentinelPolicyError)) throw error;
    }
    return entry;
  }

  private requireAssignment(assignmentId: string) {
    const entry = this.journal.assignment(
      this.scope,
      this.owner.routeId,
      id.parse(assignmentId),
    );
    if (!entry?.assignmentAttemptId) {
      throw new ConversationError(
        "not_found",
        "No assignment on this host belongs to this scope.",
      );
    }
    return { ...entry, assignmentAttemptId: entry.assignmentAttemptId };
  }

  private async readAssignment(assignmentId: string, signal?: AbortSignal) {
    const entry = this.requireAssignment(assignmentId);
    return { entry, task: await readAssignmentTask(this.owner, entry, signal) };
  }

  private async repeat(
    entry: JournalEntry,
    digest: string,
    dispatchIfMissing: () => Promise<JournalEntry>,
    origin?: AutomationOrigin,
  ) {
    if (entry.kind !== "delegate" || entry.digest !== digest) {
      throw new ConversationError(
        "conflict",
        "This operation key already names a different request.",
      );
    }
    if (entry.routeId !== this.owner.routeId)
      throw new ConversationError(
        "owner_changed",
        "Recover this assignment on its original owner.",
      );
    if (entry.groupOperationId)
      await verifyDelegationReplay(
        this.policy,
        this.requireGroup(entry.groupOperationId),
        "assign_group",
      );
    await verifyDelegationReplay(this.policy, entry, "assign");
    if (origin) entry = this.journal.retainAutomationOrigin(entry, origin);
    return admission(await this.reconcile(entry, undefined, dispatchIfMissing));
  }

  private async reconcile(
    entry: JournalEntry,
    signal?: AbortSignal,
    dispatchIfMissing?: () => Promise<JournalEntry>,
  ) {
    if (entry.routeId !== this.owner.routeId) {
      throw new ConversationError(
        "owner_changed",
        "Recover this assignment on its original owner.",
      );
    }
    if (entry.status !== "pending" && entry.status !== "uncertain")
      return this.reportCapacity(entry);
    try {
      const { operation, sdk_evidence } = await readUntilAborted(
        () => this.owner.lookupDelegation(entry.ownerOperationId, signal),
        signal,
      );
      const { observed: receiptEntry, snapshot } = this.observe(
        entry,
        operation,
        sdk_evidence,
      );
      const observed =
        receiptEntry.groupStartState || receiptEntry.providerStartAuthority
          ? await this.reportCapacity(receiptEntry, snapshot)
          : receiptEntry;
      if (
        dispatchIfMissing &&
        !signal?.aborted &&
        observed.status === "uncertain" &&
        observed.predecessorOperationId &&
        !observed.assignmentId
      ) {
        const reserved =
          reservedReplacementEvidence.safeParse(sdk_evidence).data;
        if (reserved) {
          const predecessor = this.journal.get(
            observed.scope,
            observed.predecessorOperationId,
          );
          const target = reserved.predecessor;
          if (
            !predecessor ||
            predecessor.routeId !== observed.routeId ||
            target.task_id !== predecessor.assignmentId ||
            target.attempt_id !== predecessor.assignmentAttemptId ||
            target.execution_id !== predecessor.conversationId ||
            target.turn_id !== predecessor.turnId ||
            target.expected_control_revision !==
              observed.replacementControlRevision
          ) {
            throw new ConversationError(
              "receipt_mismatch",
              "The owner reserved a different replacement predecessor.",
            );
          }
          return dispatchIfMissing();
        }
      }
      return observed;
    } catch (error) {
      if (
        !(error instanceof ManagerHostError) ||
        !["not_found", "host_unavailable"].includes(error.code)
      )
        throw error;
      if (
        error.code === "not_found" &&
        !entry.ownerAttemptId &&
        dispatchIfMissing
      )
        return dispatchIfMissing();
      if (
        error.code === "not_found" &&
        entry.status === "pending" &&
        entry.error?.code === "provider_start_waiting"
      )
        return entry;
      return this.journal.finish(entry, {
        status: "uncertain",
        error: {
          code: error.code,
          message:
            "The original owner has no confirmed receipt for this operation.",
        },
      });
    }
  }

  private observe(
    entry: JournalEntry,
    receipt: OwnerReceipt,
    evidence?: JsonValue,
  ) {
    if (
      receipt.operation_id !== entry.ownerOperationId ||
      receipt.tool !== "delegate_conversation_task" ||
      (entry.ownerAttemptId &&
        entry.ownerAttemptId !== receipt.child_operation_id)
    ) {
      throw new ConversationError(
        "receipt_mismatch",
        "The receipt does not match this assignment operation.",
      );
    }
    const ownerAttemptId = receipt.child_operation_id;
    const snapshot =
      receipt.status === "completed"
        ? taskSchema.parse(receipt.result)
        : evidenceSchema.safeParse(evidence).data?.task;
    if (
      receipt.status === "completed" &&
      (!snapshot?.execution_id || !snapshot.turn_id)
    ) {
      throw new ConversationError(
        "receipt_mismatch",
        "The owner did not confirm the assigned conversation and turn.",
      );
    }
    const providerExecution = entry.providerStartAuthority
      ? receipt.provider_start_execution
      : undefined;
    if (
      providerExecution &&
      (receipt.provider_start ||
        (snapshot?.execution_id &&
          snapshot.execution_id !== providerExecution) ||
        (entry.conversationId && entry.conversationId !== providerExecution))
    )
      throw new ConversationError(
        "receipt_mismatch",
        "The worker reported conflicting provider starts.",
      );
    const execution = providerExecution ?? snapshot?.execution_id;
    if (
      snapshot &&
      (snapshot.task_id !== ownerAttemptId ||
        (entry.assignmentAttemptId &&
          entry.assignmentAttemptId !== snapshot.attempt_id) ||
        (entry.conversationId && entry.conversationId !== execution) ||
        (entry.turnId && entry.turnId !== snapshot.turn_id))
    ) {
      throw new ConversationError(
        "receipt_mismatch",
        "The receipt references a different assignment attempt.",
      );
    }
    if ((snapshot || providerExecution) && entry.predecessorOperationId) {
      const predecessor = this.journal.get(
        entry.scope,
        entry.predecessorOperationId,
      );
      if (
        !predecessor ||
        predecessor.routeId !== entry.routeId ||
        snapshot?.task_id === predecessor.assignmentId ||
        snapshot?.attempt_id === predecessor.assignmentAttemptId ||
        execution === predecessor.conversationId
      ) {
        throw new ConversationError(
          "receipt_mismatch",
          "The owner did not bind a fresh replacement attempt.",
        );
      }
    }
    const binding = snapshot
      ? {
          assignmentId: snapshot.task_id,
          assignmentAttemptId: snapshot.attempt_id,
          ...(snapshot.turn_id ? { turnId: snapshot.turn_id } : {}),
        }
      : {};
    const unsubmitted =
      (entry.groupStartState !== null || !!entry.providerStartAuthority) &&
      receipt.provider_start === "unsubmitted" &&
      (receipt.status === "failed" || receipt.status === "unsupported");
    if (
      unsubmitted &&
      (execution ||
        entry.conversationId ||
        entry.groupStartState === "confirmed")
    )
      throw new ConversationError(
        "receipt_mismatch",
        "A recorded native start cannot be reported as unsubmitted.",
      );
    const waitingForStartEvidence =
      (receipt.status === "failed" || receipt.status === "unsupported") &&
      (entry.providerStartAuthority
        ? !unsubmitted && !execution && !entry.conversationId
        : entry.groupStartState === "required" &&
          !snapshot &&
          !missingRecordedTask.safeParse(evidence).success);
    const status = waitingForStartEvidence
      ? "uncertain"
      : receipt.status === "uncertain" &&
          snapshot?.execution_id &&
          snapshot.turn_id
        ? "completed"
        : receipt.status;
    const observed = this.journal.finish(entry, {
      status,
      ownerAttemptId,
      ...binding,
      ...(execution && { conversationId: execution }),
      ...(unsubmitted && { providerStartUnsubmitted: true }),
      error: waitingForStartEvidence
        ? {
            code: "uncertain",
            message: "The owner has not confirmed the delegation start.",
          }
        : status === "completed"
          ? null
          : (receipt.error ?? null),
    });
    return { observed, snapshot };
  }
}
