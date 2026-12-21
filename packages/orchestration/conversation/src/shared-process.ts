import { createHash } from "node:crypto";
import {
  type ConversationOwner,
  ManagerHostError,
  type OwnerReceipt,
} from "@conductor/manager-suite";
import {
  type OperationPolicy,
  SentinelPolicyError,
} from "@conductor/operations/sentinel";
import { z } from "zod";
import { id } from "./contracts.js";
import { ConversationError, hash } from "./scope.js";

const identity = z.string().regex(/^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$/u);
const digest = z.string().regex(/^[a-f0-9]{64}$/u);
const maxWorkers = 256;
const maxThreads = 1024;
const proof = z.object({
  epoch: identity,
  generation: z.int().nonnegative(),
  workers: z
    .array(
      z.object({
        connection_id: identity,
        native_thread_ids: z.array(identity).min(1).max(maxThreads),
      }),
    )
    .min(1)
    .max(maxWorkers),
});
const memberSchema = z
  .object({
    conversation_id: identity,
    native_thread_id: identity,
    scope: digest.optional(),
    project_id: identity.optional(),
  })
  .refine(
    (member) =>
      (member.scope === undefined) === (member.project_id === undefined),
  );
const impactSchema = z.object({
  schema: z.literal("suite/shared-conversation-process-1"),
  ready: z.literal(true),
  proof,
  stop_impact_digest: digest.nullish(),
  restart_impact_digest: digest.nullish(),
  conversations: z.array(memberSchema).min(1).max(maxThreads),
});
export const sharedProcessImpactInput = z.strictObject({ conversationId: id });
const operation = {
  operationId: id,
  expectedImpactDigest: digest,
};
export const authorizeSharedProcessInput = sharedProcessImpactInput.extend({
  ...operation,
  initiatorConversationId: identity,
  action: z.enum(["reload", "stop", "restart"]),
  approvalId: identity.optional(),
});
export const sharedProcessActionInput = sharedProcessImpactInput.extend({
  ...operation,
  decisions: z
    .array(z.strictObject({ conversationId: identity, decisionId: identity }))
    .max(maxThreads)
    .optional(),
  approvals: z
    .array(
      z.strictObject({
        conversationId: identity,
        approvalId: identity,
      }),
    )
    .max(maxThreads)
    .optional(),
});

const actions = {
  reload: {
    ownerMethod: "reloadSharedProcess",
    version: "codex-shared-mcp-reload-v1",
    digestField: "impact_digest",
  },
  stop: {
    ownerMethod: "stopSharedProcess",
    version: "codex-shared-stop-v1",
    digestField: "stop_impact_digest",
  },
  restart: {
    ownerMethod: "restartSharedProcess",
    version: "codex-shared-restart-v1",
    digestField: "restart_impact_digest",
  },
} as const;
type SharedProcessAction = keyof typeof actions;
type SharedProcessRoster = z.infer<typeof impactSchema>;
type SharedProcessImpact = SharedProcessRoster & { impact_digest: string };
type Member = z.infer<typeof memberSchema>;
const restartResult = z.object({
  previous_epoch: identity,
  replacement_epoch: identity,
  restored_conversation_ids: z.array(identity).min(1).max(maxThreads),
});

function compare(
  [left]: readonly [string, ...unknown[]],
  [right]: readonly [string, ...unknown[]],
) {
  return left < right ? -1 : left > right ? 1 : 0;
}

function impactDigest(
  impact: z.infer<typeof impactSchema>,
  action: SharedProcessAction,
) {
  const workers = impact.proof.workers
    .map(
      (worker) =>
        [worker.connection_id, [...worker.native_thread_ids].sort()] as const,
    )
    .sort(compare);
  const members = impact.conversations
    .map(
      (member) =>
        [
          member.conversation_id,
          member.native_thread_id,
          ...(member.scope === undefined
            ? []
            : [member.scope, member.project_id]),
        ] as const,
    )
    .sort(compare);
  return createHash("sha256")
    .update(
      JSON.stringify([
        actions[action].version,
        impact.proof.epoch,
        impact.proof.generation,
        workers,
        members,
      ]),
    )
    .digest("hex");
}

function validateMembers(impact: z.infer<typeof impactSchema>) {
  const threads = impact.proof.workers
    .flatMap((worker) => worker.native_thread_ids)
    .sort();
  const members = impact.conversations
    .map((member) => member.native_thread_id)
    .sort();
  const scoped = impact.conversations[0]?.scope !== undefined;
  if (
    threads.length !== members.length ||
    new Set(threads).size !== threads.length ||
    new Set(impact.proof.workers.map((worker) => worker.connection_id)).size !==
      impact.proof.workers.length ||
    new Set(impact.conversations.map((member) => member.conversation_id))
      .size !== members.length ||
    threads.some((thread, index) => thread !== members[index]) ||
    impact.conversations.some(
      (member) => (member.scope !== undefined) !== scoped,
    )
  ) {
    throw new ConversationError(
      "shared_process_impact_unknown",
      "The owner could not verify a unique conversation for every affected native thread.",
    );
  }
}

export class SharedProcessMaintenance {
  constructor(
    private readonly owner: ConversationOwner,
    private readonly policy: OperationPolicy | undefined,
    private readonly scope: string,
    private readonly requireConversation: (
      conversationId: string,
      enrolled?: boolean,
    ) => void,
  ) {}

  async preview(conversationId: string): Promise<SharedProcessImpact> {
    this.requireConversation(conversationId);
    const inspect = this.owner.inspectSharedProcess?.bind(this.owner);
    if (!inspect || !this.policy?.enforcementIdentity)
      throw new ConversationError(
        "unsupported",
        "Shared process maintenance requires a private owner and Sentinel enforcement.",
      );
    const evidence = impactSchema.safeParse(await inspect(conversationId));
    if (!evidence.success)
      throw new ConversationError(
        "shared_process_impact_unknown",
        "The shared process does not have a complete idle impact roster.",
      );
    const roster = evidence.data;
    validateMembers(roster);
    const anchor = roster.conversations.find(
      (member) => member.conversation_id === conversationId,
    );
    if (!anchor)
      throw new ConversationError(
        "shared_process_impact_unknown",
        "The requested conversation is absent from the affected process.",
      );
    if (
      anchor.scope !== undefined &&
      (anchor.scope !== this.scope ||
        anchor.project_id !== this.policy.enforcementProject)
    )
      throw new ConversationError(
        "shared_process_scope",
        "This scope and Sentinel project do not own the inspected conversation.",
      );
    for (const member of roster.conversations) {
      if (member.scope === undefined || member.scope === this.scope) {
        if (member.project_id !== anchor.project_id)
          throw new ConversationError(
            "shared_process_impact_unknown",
            "The owner returned conflicting projects for this scope.",
          );
        this.requireConversation(
          member.conversation_id,
          member.scope !== undefined,
        );
      }
    }
    for (const action of ["stop", "restart"] as const) {
      const offered = roster[actions[action].digestField];
      if (offered && offered !== impactDigest(roster, action))
        throw new ConversationError(
          "shared_process_impact_unknown",
          "The owner returned inconsistent shared process evidence.",
        );
    }
    return { ...roster, impact_digest: impactDigest(roster, "reload") };
  }

  async authorizeParticipant(
    input: z.infer<typeof authorizeSharedProcessInput>,
  ) {
    const {
      action,
      conversationId,
      initiatorConversationId,
      operationId,
      expectedImpactDigest,
      approvalId,
    } = authorizeSharedProcessInput.parse(input);
    const roster = await this.preview(conversationId);
    this.requireImpact(action, roster, expectedImpactDigest);
    const initiator = roster.conversations.find(
      (member) => member.conversation_id === initiatorConversationId,
    );
    if (!initiator?.scope || initiator.scope === this.scope)
      throw new ConversationError(
        "shared_process_scope",
        "Choose an initiating conversation in another enrolled scope in this roster.",
      );
    const ownerOperationId = this.operationId(
      action,
      operationId,
      initiator.scope,
      initiatorConversationId,
    );
    const decisionId = await this.authorizeMember(
      action,
      conversationId,
      ownerOperationId,
      expectedImpactDigest,
      approvalId,
    );
    return { conversationId, decisionId };
  }

  async perform(
    action: SharedProcessAction,
    input: z.infer<typeof sharedProcessActionInput>,
  ) {
    const {
      conversationId,
      operationId,
      expectedImpactDigest,
      approvals = [],
      decisions: foreignDecisions = [],
    } = sharedProcessActionInput.parse(input);
    this.requireConversation(conversationId);
    const dispatch = this.owner[actions[action].ownerMethod]?.bind(this.owner);
    const policy = this.policy;
    if (!dispatch || !policy?.enforcementIdentity)
      throw new ConversationError(
        "unsupported",
        "Shared process maintenance requires a private owner and Sentinel enforcement.",
      );
    const legacyId = this.operationId(action, operationId, this.scope);
    const enrolledId = this.operationId(
      action,
      operationId,
      this.scope,
      conversationId,
    );
    const previous =
      (await this.recover(
        action,
        enrolledId,
        conversationId,
        expectedImpactDigest,
      )) ??
      (await this.recover(
        action,
        legacyId,
        conversationId,
        expectedImpactDigest,
      ));
    if (previous) {
      if (previous.operation_id === enrolledId)
        this.requireConversation(conversationId, true);
      if (action !== "restart" || previous.status !== "uncertain")
        return previous;
      const resumed = await this.owner.continueSharedProcessRestart?.({
        conversation_id: conversationId,
        operation_id: previous.operation_id,
        expected_impact_digest: expectedImpactDigest,
      });
      return resumed
        ? this.verifyReceipt(
            action,
            resumed,
            previous.operation_id,
            conversationId,
            expectedImpactDigest,
          )
        : previous;
    }

    const roster = await this.preview(conversationId);
    this.requireImpact(action, roster, expectedImpactDigest);
    const ownerOperationId =
      roster.conversations[0]?.scope === undefined ? legacyId : enrolledId;
    const local = roster.conversations.filter((member) => this.isLocal(member));
    const foreign = roster.conversations.filter(
      (member) => !this.isLocal(member),
    );
    const reviews = new Map(
      approvals.map((review) => [review.conversationId, review.approvalId]),
    );
    if (
      reviews.size !== approvals.length ||
      approvals.some(
        (review) =>
          !local.some(
            (member) => member.conversation_id === review.conversationId,
          ),
      )
    )
      throw new ConversationError(
        "validation",
        "Use approvals for unique affected conversations in this scope.",
      );

    const retainedDecisions = new Map(
      foreignDecisions.map((member) => [
        member.conversationId,
        member.decisionId,
      ]),
    );
    if (
      retainedDecisions.size !== foreignDecisions.length ||
      retainedDecisions.size !== foreign.length ||
      foreign.some((member) => !retainedDecisions.has(member.conversation_id))
    ) {
      throw new ConversationError(
        "shared_process_scope",
        "Provide exactly one decision from the enrolled scope for every foreign conversation.",
      );
    }
    const decisions = [];
    for (const { conversation_id } of roster.conversations)
      decisions.push({
        conversation_id,
        decision_id:
          retainedDecisions.get(conversation_id) ??
          (await this.authorizeMember(
            action,
            conversation_id,
            ownerOperationId,
            expectedImpactDigest,
            reviews.get(conversation_id),
          )),
      });
    const receipt = await dispatch({
      conversation_id: conversationId,
      operation_id: ownerOperationId,
      expected_roster: roster.proof,
      expected_conversations: roster.conversations,
      policy_grant: {
        scope: this.scope,
        route: this.owner.routeId,
        impact_digest: expectedImpactDigest,
        decisions,
      },
    });
    return this.verifyReceipt(
      action,
      receipt,
      ownerOperationId,
      conversationId,
      expectedImpactDigest,
      roster,
    );
  }

  private operationId(
    action: SharedProcessAction,
    key: string,
    scope: string,
    initiator?: string,
  ) {
    const intent = [scope, this.owner.routeId, key];
    if (initiator !== undefined) intent.push(initiator);
    return `shared-${action}-${hash(intent)}`;
  }

  private isLocal(member: Member) {
    return member.scope === undefined || member.scope === this.scope;
  }

  private requireImpact(
    action: SharedProcessAction,
    roster: SharedProcessImpact,
    expected: string,
  ) {
    const observed = roster[actions[action].digestField];
    if (!observed)
      throw new ConversationError(
        "unsupported",
        `This owner did not verify a shared process ${action}.`,
      );
    if (observed !== expected)
      throw new ConversationError(
        "shared_process_impact_changed",
        "The shared process changed after inspection.",
      );
  }

  private async authorizeMember(
    action: SharedProcessAction,
    conversationId: string,
    ownerOperationId: string,
    expectedImpactDigest: string,
    approvalId?: string,
  ) {
    if (!this.policy?.enforcementIdentity)
      throw new ConversationError(
        "policy_unavailable",
        "Configure Sentinel enforcement for shared process decisions.",
      );
    try {
      const decisionId = await this.policy.authorize(
        {
          operation: `conversation.shared_process_${action}`,
          scope: this.scope,
          route: this.owner.routeId,
          target: conversationId,
          operationKey: `${action}-${hash([ownerOperationId, conversationId])}`,
          intentDigest: hash([
            ownerOperationId,
            expectedImpactDigest,
            conversationId,
          ]),
          context: {
            shared_process_operation_id: ownerOperationId,
            shared_process_impact_digest: expectedImpactDigest,
          },
        },
        approvalId
          ? { recoverApproval: { approvalId, revalidate: true } }
          : undefined,
      );
      if (!decisionId)
        throw new ConversationError(
          "policy_unavailable",
          "A conversation has no shared process decision.",
        );
      return decisionId;
    } catch (error) {
      if (error instanceof SentinelPolicyError)
        throw new SentinelPolicyError(
          error.code,
          `${error.message} Affected conversation ${conversationId}.`,
          error.decision,
        );
      throw error;
    }
  }

  private async recover(
    action: SharedProcessAction,
    operationId: string,
    conversationId: string,
    impactDigest: string,
  ): Promise<OwnerReceipt | undefined> {
    let receipt: OwnerReceipt;
    try {
      ({ operation: receipt } = await this.owner.lookup(operationId, {
        kind: `shared-process-${action}`,
        conversationId,
      }));
    } catch (error) {
      if (error instanceof ManagerHostError && error.code === "not_found")
        return;
      throw error;
    }
    return this.verifyReceipt(
      action,
      receipt,
      operationId,
      conversationId,
      impactDigest,
    );
  }

  private verifyReceipt(
    action: SharedProcessAction,
    receipt: OwnerReceipt,
    operationId: string,
    conversationId: string,
    impactDigest: string,
    currentRoster?: SharedProcessRoster,
  ) {
    const retained = z
      .object({ impact_digest: digest })
      .safeParse(receipt.result);
    const exactOperation =
      receipt.operation_id === operationId &&
      receipt.target_id === conversationId &&
      receipt.tool === `${action}_shared_conversation_process`;
    const exactImpact =
      retained.success && retained.data.impact_digest === impactDigest;
    if (
      exactOperation &&
      receipt.status === "uncertain" &&
      (currentRoster || action === "restart") &&
      (!retained.success || exactImpact)
    )
      return receipt;
    if (currentRoster && (!exactOperation || !exactImpact))
      throw new ConversationError(
        "shared_process_impact_uncertain",
        "The owner did not confirm the exact process impact after dispatch.",
      );
    if (!exactOperation)
      throw new ConversationError(
        "conflict",
        "The operation key belongs to a different managed action.",
      );
    if (!retained.success)
      throw new ConversationError(
        "uncertain",
        "The owner has a shared process operation without a confirmed impact receipt.",
      );
    if (!exactImpact)
      throw new ConversationError(
        "conflict",
        "The operation key already belongs to a different impact roster.",
      );
    if (
      action === "restart" &&
      receipt.status === "completed" &&
      !this.matchesRestart(receipt.result, conversationId, currentRoster)
    )
      throw new ConversationError(
        "shared_process_impact_uncertain",
        "The owner did not confirm the exact replacement process and restored conversations.",
      );
    return receipt;
  }

  private matchesRestart(
    result: OwnerReceipt["result"],
    anchor: string,
    roster?: SharedProcessRoster,
  ) {
    const restored = restartResult.safeParse(result);
    if (!restored.success) return false;
    const { previous_epoch, replacement_epoch, restored_conversation_ids } =
      restored.data;
    const members = new Set(restored_conversation_ids);
    return (
      previous_epoch !== replacement_epoch &&
      members.size === restored_conversation_ids.length &&
      members.has(anchor) &&
      (!roster ||
        (previous_epoch === roster.proof.epoch &&
          members.size === roster.conversations.length &&
          roster.conversations.every(({ conversation_id }) =>
            members.has(conversation_id),
          )))
    );
  }
}
