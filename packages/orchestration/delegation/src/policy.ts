import { bindConversationData } from "@conductor/conversation/data-route";
import type {
  ConversationJournal,
  JournalEntry,
} from "@conductor/conversation/journal";
import {
  ConversationError,
  hash,
  SUPERVISION_OPERATION_PREFIX,
} from "@conductor/conversation/scope";
import {
  authorizeReviewedOperation,
  type DelegationProviderStart,
  type GovernedOperation,
  type OperationPolicy,
} from "@conductor/operations/sentinel";

export function delegationPolicyOperationKey(entry: JournalEntry) {
  return entry.delegationHandoff !== null &&
    entry.operationId.startsWith(SUPERVISION_OPERATION_PREFIX)
    ? entry.ownerOperationId
    : entry.operationId;
}

export function delegationActionReview(
  journal: ConversationJournal,
  entry: JournalEntry,
  authority: string | undefined,
) {
  const saved = journal.delegationActionApproval(entry);
  if (saved && saved.authority !== authority)
    throw new ConversationError(
      "authority_changed",
      "Recover this delegated action with its original Sentinel authority.",
    );
  return saved;
}

type ReplayAction =
  | "assign"
  | "assign_group"
  | "adopt"
  | "reassign"
  | "cancel"
  | "notify_parent"
  | "peer_message";

export async function verifyDelegationReplay(
  policy: DelegationPolicy | undefined,
  entry: JournalEntry,
  action: ReplayAction,
) {
  // The journal may have been claimed before approval or before a group
  // acquired capacity. Pin that claim even when it has no decision yet.
  if (
    entry.delegationPolicyAuthority &&
    entry.delegationPolicyAuthority !== policy?.enforcementIdentity
  )
    throw new ConversationError(
      "authority_changed",
      "Recover this delegation with the original enforcing Sentinel client.",
    );
  if (!entry.policyDecisionId) return;
  if (!policy)
    throw new ConversationError(
      "policy_unavailable",
      "Restore Sentinel before recovering this delegation.",
    );
  await policy.verifyPrincipal(entry.policyDecisionId, action);
}

export class DelegationPolicy {
  constructor(
    private readonly policy: OperationPolicy,
    private readonly journal: ConversationJournal,
    private readonly scope: string,
    private readonly route: string,
  ) {}

  async verifyPrincipal(decisionId: string, action: ReplayAction) {
    if (!this.policy.verifyDecisionPrincipal)
      throw new ConversationError(
        "policy_unavailable",
        "The configured policy cannot verify the original delegation decision.",
      );
    await this.policy.verifyDecisionPrincipal(decisionId, {
      scope: hash(this.scope),
      route: this.route,
      operation: `delegation.${action}`,
    });
  }

  get enforcementIdentity() {
    return this.policy.enforcementIdentity;
  }

  get enforcing() {
    return Boolean(this.policy.enforcementIdentity);
  }

  get supportsDelegationTrees() {
    return (
      this.policy.enforcementIdentity && this.policy.supportsDelegationTrees
    );
  }

  get capacityAuthority() {
    return this.policy.reserveDelegationCapacity &&
      this.policy.settleDelegationCapacity
      ? this.policy.enforcementIdentity
      : undefined;
  }

  get canConfirmStart() {
    return this.policy.confirmDelegationStart !== undefined;
  }

  async admitGroup(
    operationKey: string,
    target: string,
    intentDigest: string,
    context: GovernedOperation["context"],
  ) {
    if (!this.policy.authorizeDelegationGroup)
      return {
        decisionId: await this.evaluate(
          "assign_group",
          operationKey,
          target,
          intentDigest,
          context,
        ),
        spendingLimitAccepted: false,
      };
    const admission = await this.policy.authorizeDelegationGroup({
      operation: "delegation.assign_group",
      operationKey,
      target,
      intentDigest,
      scope: hash(this.scope),
      route: this.route,
      context,
    });
    if (admission?.capacityRequired && !this.capacityAuthority)
      throw new Error(
        "The Sentinel policy cannot enforce this group's delegation capacity.",
      );
    return {
      decisionId: admission?.decisionId,
      capacityAuthority: admission?.capacityRequired
        ? this.capacityAuthority
        : undefined,
      spendingLimitAccepted: admission?.spendingLimitAccepted === true,
    };
  }

  async groupUsage(group: JournalEntry) {
    if (
      !group.groupPolicyAuthority ||
      !group.policyDecisionId ||
      !this.policy.delegationGroupUsage
    )
      throw new ConversationError(
        "delegation_spend_unavailable",
        "This group has no retained funding authority.",
      );
    if (group.groupPolicyAuthority !== this.capacityAuthority)
      throw new ConversationError(
        "authority_changed",
        "Use the original Sentinel authority for this delegation group.",
      );
    const result = await this.policy.delegationGroupUsage({
      scope: hash(this.scope),
      route: this.route,
      group_decision: group.policyDecisionId,
      operation_key: group.operationId,
    });
    if (!result)
      throw new ConversationError(
        "not_found",
        "No funded delegation group belongs to this scope and owner.",
      );
    return {
      groupId: group.operationId,
      policyDecisionId: group.policyDecisionId,
      observedAt: result.observed_at,
      tokens: result.tokens,
      ...(result.require_no_background_agents && {
        requireNoBackgroundAgents: true,
      }),
      ...(result.require_no_goals && { requireNoGoals: true }),
      tokenReview: result.token_review
        ? {
            turnEstimate: result.token_review.turn_estimate,
            minimumLimit: result.token_review.minimum_limit,
          }
        : null,
      costReview: result.cost_review
        ? {
            currency: result.cost_review.currency,
            turnEstimate: result.cost_review.turn_estimate,
            minimumLimit: result.cost_review.minimum_limit,
          }
        : null,
      cost: result.cost,
    };
  }

  async reserveCapacity(
    group: JournalEntry,
    entry: JournalEntry,
    previous?: JournalEntry,
    spendMeterActor?: string,
    providerStart?: DelegationProviderStart,
  ) {
    if (
      !this.capacityAuthority ||
      !this.policy.reserveDelegationCapacity ||
      !entry.policyDecisionId
    )
      return undefined;
    return this.policy.reserveDelegationCapacity({
      scope: hash(this.scope),
      route: this.route,
      group_decision: group.policyDecisionId,
      member_decision: entry.policyDecisionId,
      key: entry.ownerOperationId,
      previous: previous?.ownerOperationId,
      spend_meter_actor: spendMeterActor,
      provider_start: providerStart,
    });
  }

  providerRequirement(group: JournalEntry, entry: JournalEntry) {
    return this.policy.delegationProviderRequirement?.({
      scope: hash(this.scope),
      route: this.route,
      group_decision: group.policyDecisionId,
      key: entry.ownerOperationId,
    });
  }

  async confirmStart(
    group: JournalEntry,
    entry: JournalEntry,
    execution: string,
  ) {
    if (
      !group.policyDecisionId ||
      !entry.assignmentId ||
      !entry.assignmentAttemptId
    )
      return undefined;
    return this.policy.confirmDelegationStart?.({
      scope: hash(this.scope),
      route: this.route,
      group_decision: group.policyDecisionId,
      key: entry.ownerOperationId,
      assignment: entry.assignmentId,
      attempt: entry.assignmentAttemptId,
      execution,
    });
  }

  async settleCapacity(
    group: JournalEntry,
    entry: JournalEntry,
    beforeDispatch: boolean,
  ) {
    return this.policy.settleDelegationCapacity?.({
      scope: hash(this.scope),
      route: this.route,
      group_decision: group.policyDecisionId,
      key: entry.ownerOperationId,
      assignment: entry.assignmentId ?? undefined,
      attempt: entry.assignmentAttemptId ?? undefined,
      ...(entry.providerStartUnsubmitted && { unsubmitted: true }),
      ...(beforeDispatch && {
        before_dispatch: true,
        member_decision: entry.policyDecisionId ?? undefined,
      }),
    });
  }

  evaluate(
    name: string,
    operationKey: string,
    target: string,
    intentDigest: string,
    context: GovernedOperation["context"],
    authorization?: Parameters<OperationPolicy["authorize"]>[1],
  ) {
    return this.policy.authorize(
      {
        operation: `delegation.${name}`,
        operationKey,
        scope: hash(this.scope),
        route: this.route,
        target,
        intentDigest,
        context,
      },
      authorization,
    );
  }

  async assignment(
    sources: { parent: string | null; predecessor: string | null } | undefined,
    ...args: Parameters<DelegationPolicy["dispatch"]>
  ) {
    const [entry, name, , context, intentDigest = entry.digest] = args;
    const request = {
      operation: `delegation.${name}`,
      route: this.route,
      context: sources
        ? { ...context, source: "conductor_delegation" }
        : context,
      intentDigest,
    };
    const verify = await bindConversationData(
      request,
      this.policy,
      undefined,
      sources,
    );
    if (Boolean(sources) !== Boolean(verify))
      throw new ConversationError(
        "data_classification_denied",
        "Restore the assignment's original data route.",
      );
    args[3] = request.context;
    args[4] = request.intentDigest;
    const authorized = await this.dispatch(...args);
    return { authorized, verify };
  }

  async dispatch(
    entry: JournalEntry,
    name: string,
    target: string,
    context: GovernedOperation["context"],
    intentDigest = entry.digest,
    authorization?: Parameters<OperationPolicy["authorize"]>[1],
    canDispatch?: () => boolean,
    providerStart?: Parameters<
      ConversationJournal["recordDispatchDecision"]
    >[2],
    launch?: NonNullable<JournalEntry["launch"]>,
  ) {
    const decision = await this.evaluateAction(
      entry,
      name,
      target,
      intentDigest,
      context,
      authorization,
      canDispatch,
    );
    return decision
      ? this.journal.recordDispatchDecision(
          entry,
          decision,
          providerStart,
          launch,
        )
      : entry;
  }

  async evaluateAction(
    entry: JournalEntry,
    name: string,
    target: string,
    intentDigest: string,
    context: GovernedOperation["context"],
    authorization?: Parameters<OperationPolicy["authorize"]>[1],
    canDispatch?: () => boolean,
  ) {
    const key = delegationPolicyOperationKey(entry);
    const authority = this.policy.enforcementIdentity;
    const retained = delegationActionReview(this.journal, entry, authority);
    const authorize = (options?: Parameters<OperationPolicy["authorize"]>[1]) =>
      this.evaluate(name, key, target, intentDigest, context, options);
    if (key === entry.operationId || !authority)
      return authorize(authorization);
    const requestDigest = hash([name, key, target, intentDigest, context]);
    if (retained && retained.requestDigest !== requestDigest)
      throw new ConversationError(
        "request_changed",
        "The owner evidence bound to this delegated action's review has changed.",
      );
    return authorizeReviewedOperation(
      authorize,
      retained?.approvalId,
      (approvalId, approved) => {
        if (canDispatch?.() === false) return;
        this.journal.retainDelegationActionApproval(
          entry,
          { authority, requestDigest, approvalId },
          approved,
        );
      },
    );
  }
}
