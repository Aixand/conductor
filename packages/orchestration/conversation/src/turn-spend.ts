import { ConnectConversationOwner } from "@conductor/connect";
import {
  type ConversationOwner,
  ManagerHostError,
} from "@conductor/manager-suite";
import {
  authorizeScopedRead,
  type ConversationSteering,
  type DelegatedTurnSpend,
  type OperationPolicy,
  type SentinelPolicy,
  type UsageEstimate,
} from "@conductor/operations/sentinel";
import { z } from "zod";
import { id } from "./contracts.js";
import { ConversationError, hash, queueMeterAuthority } from "./scope.js";

const transfer = {
  conversationId: id,
  transferId: z.uuid(),
  proposalDigest: z.string().regex(/^[0-9a-f]{64}$/u),
};
export const suitePayerTransfers = z.discriminatedUnion("action", [
  z.strictObject({
    action: z.literal("payer-transfer-propose"),
    conversationId: id,
    payerRevision: z.int().positive(),
    destinationProjectId: id,
    requestKey: id,
    reason: z.string().trim().min(1).max(1000),
  }),
  z.strictObject({ action: z.literal("payer-transfer-accept"), ...transfer }),
  z.strictObject({
    action: z.literal("payer-transfer-apply"),
    ...transfer,
    payerRevision: z.int().positive(),
  }),
]);

const identifier = z.string().regex(/^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$/u);
const nativeConversation = z.object({
  turn_spend_binding_version: z.literal(1),
  queue_spend_binding_version: z.literal(1).optional(),
  command_spend_binding_version: z.literal(1).optional(),
  steering_spend_binding_version: z.literal(1).optional(),
  assignment_prompt_operation_id: identifier.optional(),
  active_turn: z
    .object({ turn_id: identifier, operation_id: identifier })
    .nullish(),
  delegation_spend: z
    .object({
      reservation_id: identifier,
      assignment_id: identifier,
      assignment_attempt_id: identifier,
    })
    .optional(),
  payer_binding: z
    .object({
      owner_id: identifier,
      conversation_id: identifier,
      native_thread_id: identifier,
      project_id: identifier.optional(),
      enrollment_ready: z.boolean().optional(),
      idle: z.boolean().optional(),
    })
    .optional(),
  session_ref: z.object({
    adapter_id: z.enum([
      "native-codex",
      "opencode-native",
      "claude-sdk",
      "copilot-sdk",
    ]),
    native_session_id: identifier,
  }),
});
const missingManagerOperation = z.strictObject({
  available: z.literal(false),
  code: z.literal("not_found"),
  message: z.string(),
});
const capturedRefusal = z.object({
  schema: z.literal("conversation-manager/operation-1"),
  operation_id: z.uuid(),
  status: z.enum(["failed", "unsupported"]),
  result: z.null(),
  recovery: z.object({
    unsubmitted_capture: z.string(),
    queue_handoff: z.literal("unsubmitted").optional(),
  }),
  error: z.object({
    code: identifier,
    operation_id: z.uuid(),
    uncertain: z.literal(false),
    recovery: z.object({ unsubmitted_capture: z.string() }),
  }),
});
const sendResult = z.object({
  operation_id: identifier,
  status: z.enum(["accepted", "completed", "failed"]),
  result: z.object({
    turn_id: identifier,
    native_turn_id: identifier.nullish(),
  }),
});
const turnUsage = z.object({
  native_turn_id: identifier,
  native_thread_id: identifier,
  input_tokens: z.int().nonnegative(),
  output_tokens: z.int().nonnegative(),
});
const providerRejection = z
  .enum(["provider_rate_limited", "provider_quota_exhausted"])
  .optional();
const turnResult = z.object({
  schema: z.literal("conversation-manager/turn-result-1"),
  turn_id: identifier,
  operation_id: identifier,
  status: z.enum(["completed", "cancelled", "failed"]),
  provider_rejection: providerRejection,
  metered_usage: z.discriminatedUnion("schema", [
    turnUsage.extend({
      schema: z.literal("orchestration-mcp/openrouter-turn-tokens-1"),
      capture_retry_at_ms: z.int().positive().optional(),
    }),
    turnUsage.extend({
      schema: z.literal("conversation-manager/copilot-turn-tokens-1"),
      native_turn_id: z.string().regex(/^copilot:[a-f0-9]{64}$/u),
    }),
    turnUsage.extend({
      schema: z.literal("conversation-manager/claude-turn-tokens-1"),
      native_turn_id: z.string().regex(/^claude:[a-f0-9]{64}$/u),
    }),
    turnUsage.extend({
      schema: z.literal("conversation-manager/codex-first-turn-tokens-1"),
    }),
    turnUsage.extend({
      schema: z.literal("conversation-manager/codex-turn-tokens-1"),
      baseline_native_turn_id: identifier,
    }),
  ]),
});
const queueItem = z.object({
  queue_id: identifier,
  mode: z.literal("after_turn"),
  revision: z.int().positive(),
  delivery_operation_id: identifier,
  admission_decision_id: identifier,
});
const continuation = turnUsage
  .extend({
    schema: z.literal("orchestration-mcp/conversation-continuation-1"),
    conversation_id: identifier,
    owner_attempt_id: identifier,
    root_turn_id: identifier,
    root_native_turn_id: identifier,
    queue: queueItem.strict().optional(),
    baseline_native_turn_id: identifier,
    turn_id: identifier,
    status: z.enum(["completed", "cancelled", "failed"]),
    provider_rejection: providerRejection,
  })
  .strict();
const queueTurn = z.object({
  schema: z.literal("conversation-manager/queued-delivery-1"),
  source: z.literal("retained-evidence"),
  item: queueItem,
  receipt: sendResult,
  turn_result: turnResult,
});

// These are definitive owner rejections before a send could start.
const unsubmitted = new Set([
  "busy",
  "unsupported",
  "validation",
  "model_changed",
  "mcp_inventory_changed",
  "mcp_inventory_unavailable",
  "native_thread_changed",
  "usage_baseline_unavailable",
  "payer_binding_changed",
  "payer_dispatch_denied",
  "payer_dispatch_unavailable",
  "quota_evidence_changed",
  "quota_exhausted",
  "queue_changed",
  "queue_expired",
  "delegation_spend_required",
  "delegation_group_cost_changed",
  "authority_revoked",
  "state_changed",
  "command_effect_changed",
  "budget_estimate_invalidated",
  "turn_budget_changed",
]);

export type QueueTurnSpend = { queue_id: string; queue_revision: number };
export type TurnSpendBasis = {
  owner_operation_id: string;
  native_thread_id: string;
  meter_actor_id: string;
  estimate_tokens: number;
  payer_owner_id?: string;
  payer_revision?: number;
  steering?: ConversationSteering;
  delegation?: DelegatedTurnSpend;
  cost_estimate?: UsageEstimate["cost"];
  command_name?: string;
  estimate_source?: string;
};

export type SteeringTarget = Pick<
  ConversationSteering,
  "turn_id" | "tools_digest"
>;

export type ConversationTurnSpendOptions = {
  policy: SentinelPolicy;
  estimateTokens: number;
  estimateCost?: UsageEstimate["cost"];
  estimateSource?: string;
  meterActor: string;
  meterToken: string;
  requirePayer?: boolean;
  sdkChat?: "claude" | "copilot";
};

type Reservation = NonNullable<
  Awaited<ReturnType<SentinelPolicy["pendingConversationTurns"]>>
>["reservations"][number];

type ContinuationRoot = NonNullable<
  Awaited<ReturnType<SentinelPolicy["conversationContinuations"]>>
>["reservations"][number];

export class ConversationTurnSpend {
  private after = "";
  private checking = false;
  private continuationCursor = "";
  private checkingContinuations = false;

  constructor(
    private readonly options: ConversationTurnSpendOptions,
    private readonly owner: ConversationOwner,
    private readonly scope: string,
  ) {}

  get queueAuthority() {
    return queueMeterAuthority(this.options);
  }

  async capture(
    conversationId: string,
    ownerOperationId: string,
    queue?: QueueTurnSpend,
    steering?: {
      target: SteeringTarget;
      parentOperation(
        ownerAttemptId: string,
        assignmentPrompt?: string,
      ): string | undefined;
    },
    commandName?: string,
  ): Promise<TurnSpendBasis> {
    const {
      policy,
      estimateTokens,
      estimateCost,
      estimateSource,
      meterActor,
      meterToken,
      requirePayer,
    } = this.options;
    if (!policy.enforcementIdentity)
      throw new ConversationError(
        "configuration",
        "Turn spend requires Sentinel enforcement.",
      );
    const session = await this.nativeSession(conversationId);
    if (estimateSource && !requirePayer && !session.delegation_spend)
      throw new ConversationError(
        "turn_estimate_owner_required",
        "Exact turn estimates require an enrolled payer or a funded assignment.",
      );
    if (queue && session.queue_spend_binding_version !== 1)
      throw new ConversationError(
        "turn_meter_unsupported",
        "The conversation cannot verify usage for a queued turn.",
      );
    if (commandName && session.command_spend_binding_version !== 1)
      throw new ConversationError(
        "turn_meter_unsupported",
        "The managed native worker cannot meter a finite command turn.",
      );
    let steeringBinding: ConversationSteering | undefined;
    if (steering) {
      const active = session.active_turn;
      if (
        session.steering_spend_binding_version !== 1 ||
        active?.turn_id !== steering.target.turn_id
      )
        throw new ConversationError(
          "turn_budget_unavailable",
          "The conversation owner could not verify the original active turn for steering.",
        );
      const parent = steering.parentOperation(
        active.operation_id,
        session.delegation_spend &&
          (!queue || session.session_ref.adapter_id === "native-codex")
          ? session.assignment_prompt_operation_id
          : undefined,
      );
      if (!parent)
        throw new ConversationError(
          "turn_budget_unavailable",
          "Steering requires the retained receipt of the original metered send.",
        );
      steeringBinding = {
        ...steering.target,
        parent_owner_operation_id: parent,
        owner_attempt_id: active.operation_id,
      };
    }
    await policy.checkConversationTurnMeter(meterActor, meterToken);
    const nativeThread = session.session_ref.native_session_id;
    const basis: TurnSpendBasis = {
      owner_operation_id: ownerOperationId,
      native_thread_id: nativeThread,
      meter_actor_id: meterActor,
      estimate_tokens: estimateTokens,
      ...(estimateCost && { cost_estimate: estimateCost }),
      ...(commandName && { command_name: commandName }),
      ...(estimateSource && { estimate_source: estimateSource }),
      ...(steeringBinding && { steering: steeringBinding }),
      ...(session.delegation_spend && { delegation: session.delegation_spend }),
    };
    if (!requirePayer || basis.delegation) return basis;
    const target = this.payerTarget(conversationId, session);
    const enrolled = await this.lookupPayer(target);
    return {
      ...basis,
      payer_owner_id: target.payer_owner_id,
      payer_revision: enrolled.payer_revision,
    };
  }

  payerProof(basis: TurnSpendBasis) {
    if (!basis.payer_owner_id || !basis.payer_revision) return;
    return {
      payer_owner_id: basis.payer_owner_id,
      scope: this.scope,
      native_thread_id: basis.native_thread_id,
      payer_revision: basis.payer_revision,
    };
  }

  private async payerRead<T>(
    conversationId: string,
    access: OperationPolicy | undefined,
    action:
      | "inspect_turn_payer_owner"
      | "inspect_turn_payer"
      | "list_turn_estimates",
    project: (session: z.infer<typeof nativeConversation>) => Promise<T>,
    after?: string,
  ) {
    const read = async () => {
      const session = await this.nativeSession(conversationId);
      const target = this.payerTarget(conversationId, session);
      return { target, result: await project(session) };
    };
    const snapshot = await read();
    if (!access) return snapshot.result;
    const revision = hash(snapshot);
    await authorizeScopedRead(
      access,
      {
        operation: `conversation.${action}`,
        scope: this.scope,
        route: this.owner.routeId,
        target: conversationId,
      },
      {
        read_phase: "release",
        payer_view_revision: revision,
        ...(action === "list_turn_estimates" && {
          cursor_digest: hash(after ?? ""),
          limit: 100,
        }),
      },
    );
    // A transfer or a new estimate during review invalidates the original
    // page, including its count and continuation cursor.
    if (hash(await read()) !== revision)
      throw new ConversationError(
        "state_changed",
        "The payer view changed during authorization.",
      );
    return snapshot.result;
  }

  describePayer(conversationId: string, access?: OperationPolicy) {
    return this.payerRead(
      conversationId,
      access,
      "inspect_turn_payer_owner",
      async (session) => {
        const { owner_id, project_id, enrollment_ready } = this.payerBinding(
          conversationId,
          session,
        );
        return { owner_id, project_id, enrollment_ready };
      },
    );
  }

  readPayerStatus(conversationId: string, access?: OperationPolicy) {
    return this.payerRead(
      conversationId,
      access,
      "inspect_turn_payer",
      (session) => this.lookupPayer(this.payerTarget(conversationId, session)),
    );
  }

  readPayerEstimates<T>(
    conversationId: string,
    access: OperationPolicy | undefined,
    after: string | undefined,
    page: (revision: number) => T,
  ) {
    return this.payerRead(
      conversationId,
      access,
      "list_turn_estimates",
      async (session) => {
        const payer = await this.lookupPayer(
          this.payerTarget(conversationId, session),
        );
        return {
          payer_revision: payer.payer_revision,
          page: page(payer.payer_revision),
        };
      },
      after,
    ).then((view) => view.page);
  }

  async enroll(
    conversationId: string,
    operatorToken: string,
    launchDecisionId?: string,
  ) {
    const session = await this.nativeSession(conversationId);
    const payer = this.payerBinding(conversationId, session);
    if (!payer.enrollment_ready || !payer.project_id) {
      throw new ConversationError(
        "turn_payer_unavailable",
        "Enrollment requires an idle native thread with a configured paying project.",
      );
    }
    return this.options.policy.enrollConversationTurnPayer(
      {
        payer_owner_id: payer.owner_id,
        scope: this.scope,
        conversation_id: conversationId,
        native_thread_id: payer.native_thread_id,
        expected_project_id: payer.project_id,
        ...(launchDecisionId && { turn_launch_decision_id: launchDecisionId }),
      },
      operatorToken,
    );
  }

  async inspectPayer(conversationId: string) {
    const session = await this.nativeSession(conversationId);
    return this.lookupPayer(this.payerTarget(conversationId, session));
  }

  private async lookupPayer(
    target: Parameters<SentinelPolicy["inspectConversationTurnPayer"]>[0],
  ) {
    const payer =
      await this.options.policy.inspectConversationTurnPayer(target);
    if (!payer)
      throw new ConversationError(
        "turn_payer_unavailable",
        "The current project cannot verify this native thread's payer enrollment.",
      );
    return payer;
  }

  async transferSuitePayer(
    request: z.infer<typeof suitePayerTransfers>,
    operator?: string,
  ) {
    if (!this.options.requirePayer)
      throw new ConversationError(
        "configuration",
        "Configure an enforced payer.",
      );
    if (request.action === "payer-transfer-propose")
      return await this.proposePayerTransfer(request.conversationId, {
        payer_revision: request.payerRevision,
        destination_project_id: request.destinationProjectId,
        request_key: request.requestKey,
        reason: request.reason,
      });

    if (!operator)
      throw new ConversationError(
        "configuration",
        "Supply the operator credential for this payer action.",
      );
    const target = {
      transfer_id: request.transferId,
      proposal_digest: request.proposalDigest,
    };
    // The bridge selects the reviewed destination credentials for both steps.
    await this.options.policy.checkConversationTurnMeter(
      this.options.meterActor,
      this.options.meterToken,
    );
    if (request.action === "payer-transfer-accept")
      return await this.options.policy.acceptManagedTurnPayerTransfer(
        target,
        operator,
      );
    const receipt = await this.applyPayerTransfer(
      request.conversationId,
      {
        ...target,
        payer_revision: request.payerRevision,
      },
      operator,
    );
    const current = await this.inspectPayer(request.conversationId);
    if (
      !receipt ||
      current.payer_revision !== receipt.payer_revision ||
      receipt.payer_revision !== request.payerRevision + 1
    )
      throw new ConversationError(
        "conflict",
        "The destination cannot verify this payer revision.",
      );
    return receipt;
  }

  async proposePayerTransfer(
    conversationId: string,
    request: {
      payer_revision: number;
      destination_project_id: string;
      request_key: string;
      reason: string;
    },
  ) {
    const session = await this.nativeSession(conversationId);
    return this.options.policy.proposeManagedTurnPayerTransfer({
      ...this.payerTarget(conversationId, session),
      ...request,
    });
  }

  async applyPayerTransfer(
    conversationId: string,
    request: {
      transfer_id: string;
      proposal_digest: string;
      payer_revision: number;
    },
    operatorToken: string,
  ) {
    const session = await this.nativeSession(conversationId);
    return this.options.policy.applyManagedTurnPayerTransfer(
      {
        ...this.payerTarget(conversationId, session),
        ...request,
        owner_idle: session.payer_binding?.idle === true,
      },
      operatorToken,
    );
  }

  private payerTarget(
    conversationId: string,
    session: z.infer<typeof nativeConversation>,
  ) {
    const payer = this.payerBinding(conversationId, session);
    return {
      payer_owner_id: payer.owner_id,
      scope: this.scope,
      conversation_id: conversationId,
      native_thread_id: payer.native_thread_id,
    };
  }

  private async nativeSession(conversationId: string) {
    const session = nativeConversation.safeParse(
      this.owner instanceof ConnectConversationOwner
        ? await this.owner.inspectTurnSpendBinding(conversationId)
        : await this.owner.inspect(conversationId),
    );
    if (
      !session.success ||
      (this.options.sdkChat
        ? session.data.session_ref.adapter_id !== `${this.options.sdkChat}-sdk`
        : session.data.session_ref.adapter_id.endsWith("-sdk")) ||
      (this.options.sdkChat &&
        (Boolean(session.data.payer_binding) !==
          Boolean(this.options.requirePayer) ||
          session.data.delegation_spend ||
          this.owner instanceof ConnectConversationOwner)) ||
      (session.data.session_ref.adapter_id === "opencode-native" &&
        (!session.data.delegation_spend ||
          session.data.payer_binding ||
          this.owner instanceof ConnectConversationOwner))
    )
      throw new ConversationError(
        "turn_meter_unsupported",
        "The conversation cannot provide verified native turn usage.",
      );
    return session.data;
  }

  private payerBinding(
    conversationId: string,
    session: z.infer<typeof nativeConversation>,
  ) {
    const payer = session.payer_binding;
    if (
      !payer ||
      payer.conversation_id !== conversationId ||
      payer.native_thread_id !== session.session_ref.native_session_id
    ) {
      throw new ConversationError(
        "turn_payer_unavailable",
        "The owner cannot verify this native thread's payer identity.",
      );
    }
    return payer;
  }

  async reserve(
    conversationId: string,
    decisionId: string,
    basis: TurnSpendBasis,
    queue?: QueueTurnSpend,
    deliveryDigest?: string,
  ) {
    const reservation = await this.options.policy.reserveConversationTurn({
      decision_id: decisionId,
      scope: this.scope,
      route: this.owner.routeId,
      conversation_id: conversationId,
      ...basis,
      ...queue,
      delivery_digest: deliveryDigest,
    });
    if (reservation?.state === "blocked")
      throw new ConversationError(
        reservation.reason,
        "Sentinel could not reserve this turn's projected tokens.",
      );
    if (reservation?.state !== "reserved")
      throw new ConversationError(
        "turn_budget_unavailable",
        "Sentinel could not confirm an active turn reservation.",
      );
    return reservation;
  }

  async reconcile(project?: { after: string; limit: number }) {
    if (this.checking) return;
    this.checking = true;
    try {
      const after = project?.after ?? this.after;
      const page = await this.options.policy.pendingConversationTurns(
        this.scope,
        this.owner.routeId,
        after,
        true,
      );
      if (!page) return;
      const started = performance.now();
      let scanned = 0;
      for (const reservation of page.reservations) {
        await this.settle(reservation).catch(() => {
          // Ambiguous operations and incomplete counters retain their reservation.
        });
        scanned++;
        // A single companion RPC can take 50s of the bridge's 85s timeout.
        // Give other projects a turn and resume even after an ambiguous receipt.
        if (
          project &&
          scanned < page.reservations.length &&
          (scanned >= project.limit || performance.now() - started >= 10_000)
        ) {
          return { pending: true, after: reservation.owner_operation_id };
        }
      }
      this.after = page.next_after;
      if (
        !project &&
        !(this.owner instanceof ConnectConversationOwner) &&
        this.owner.continuationUsage
      )
        void this.reconcileContinuations();
      // Only an empty scan from the beginning proves the route is clear.
      return {
        pending: Boolean(after || scanned),
        ...(this.after && { after: this.after }),
      };
    } catch {
      this.after = "";
    } finally {
      this.checking = false;
    }
  }

  async settleChatContinuation(request: {
    conversationId: string;
    nativeThreadId: string;
    baseline: string;
    nativeTurnId: string;
  }) {
    const page = await this.options.policy.conversationContinuations(
      this.scope,
      this.owner.routeId,
      "",
      {
        conversation_id: request.conversationId,
        native_thread_id: request.nativeThreadId,
        baseline_native_turn_id: request.baseline,
      },
    );
    const root = page?.reservations[0];
    if (
      !root ||
      page?.reservations.length !== 1 ||
      page.next_after ||
      root.meter_actor_id !== this.options.meterActor ||
      root.conversation_id !== request.conversationId ||
      root.native_thread_id !== request.nativeThreadId ||
      root.baseline_native_turn_id !== request.baseline
    )
      return { pending: true };
    const nativeTurnId = await this.chargeContinuation(
      root,
      request.baseline,
      root.external_index,
      request.nativeTurnId,
    );
    return nativeTurnId
      ? { pending: false, nativeTurnId, nativeThreadId: root.native_thread_id }
      : { pending: true };
  }

  private async chargeContinuation(
    root: ContinuationRoot,
    baseline: string,
    index: number,
    expected?: string,
  ) {
    if (!this.owner.continuationUsage) return;
    const { policy, meterToken } = this.options;
    const result = continuation.safeParse(
      await this.owner.continuationUsage(
        root.conversation_id,
        root.turn_id,
        baseline,
        root.queue_id,
      ),
    );
    if (!result.success) return;
    const delta = result.data;
    const item = delta.queue;
    if (
      (delta.provider_rejection && delta.status !== "failed") ||
      item?.queue_id !== root.queue_id ||
      item?.revision !== root.queue_revision ||
      (item &&
        (item.admission_decision_id !== root.decision_id ||
          item.delivery_operation_id !== root.owner_attempt_id)) ||
      delta.conversation_id !== root.conversation_id ||
      delta.owner_attempt_id !== root.owner_attempt_id ||
      delta.root_turn_id !== root.turn_id ||
      delta.root_native_turn_id !== root.root_native_turn_id ||
      delta.native_thread_id !== root.native_thread_id ||
      delta.baseline_native_turn_id !== baseline ||
      delta.native_turn_id === baseline ||
      delta.turn_id === root.turn_id ||
      (expected !== undefined && delta.native_turn_id !== expected)
    )
      return;
    await policy.settleConversationTurn(meterToken, {
      decision_id: root.decision_id,
      owner_operation_id: root.owner_operation_id,
      queue_id: root.queue_id,
      queue_revision: root.queue_revision,
      owner_attempt_id: root.owner_attempt_id,
      external_index: index,
      baseline_native_turn_id: baseline,
      native_thread_id: root.native_thread_id,
      native_turn_id: delta.native_turn_id,
      turn_id: delta.turn_id,
      status: delta.status,
      ...(delta.provider_rejection && {
        provider_rejection: delta.provider_rejection,
      }),
      input_tokens: delta.input_tokens,
      output_tokens: delta.output_tokens,
    });
    return delta.native_turn_id;
  }

  async reconcileProjectContinuations(after: string) {
    if (!(this.owner instanceof ConnectConversationOwner)) return { after: "" };
    // Leave time for the final companion RPC inside Suite's CLI timeout.
    return {
      after: await this.scanContinuations(after, performance.now() + 10_000),
    };
  }

  private async scanContinuations(after: string, deadline = Infinity) {
    const { policy, meterActor } = this.options;
    const page = await policy.conversationContinuations(
      this.scope,
      this.owner.routeId,
      after,
    );
    if (!page) return "";
    for (const root of page.reservations) {
      if (root.meter_actor_id !== meterActor) continue;
      let baseline = root.baseline_native_turn_id;
      try {
        for (let offset = 0; offset < 8; offset++) {
          const next = await this.chargeContinuation(
            root,
            baseline,
            root.external_index + offset,
          );
          if (!next || performance.now() >= deadline) break;
          baseline = next;
        }
      } catch {
        // Retry from the committed native counter on the next pass.
      }
      if (performance.now() >= deadline) return root.owner_operation_id;
    }
    return page.next_after;
  }

  private async reconcileContinuations() {
    if (this.checkingContinuations || !this.owner.continuationUsage) return;
    this.checkingContinuations = true;
    try {
      this.continuationCursor = await this.scanContinuations(
        this.continuationCursor,
      );
    } catch {
      this.continuationCursor = "";
    } finally {
      this.checkingContinuations = false;
    }
  }

  private async settle(reservation: Reservation) {
    const { policy, meterToken } = this.options;
    const evidence = {
      decision_id: reservation.decision_id,
      owner_operation_id: reservation.owner_operation_id,
      queue_id: reservation.queue_id,
      queue_revision: reservation.queue_revision,
    };
    const queueId = reservation.queue_id;
    const commandName = reservation.command_name;
    const kind = commandName
      ? "command"
      : queueId
        ? "queue-dispatch"
        : reservation.steering
          ? "steer"
          : "send";
    const tools = {
      command: "run_conversation_command",
      "queue-dispatch": "dispatch_conversation_queue",
      steer: "steer_conversation",
      send: "send_conversation_message",
    } as const;
    const paired =
      this.owner instanceof ConnectConversationOwner
        ? await this.owner.inspectTurnSpendReceipt(
            reservation.conversation_id,
            reservation.owner_operation_id,
            Boolean(queueId),
            Boolean(reservation.steering),
          )
        : undefined;
    const found = paired
      ? { operation: paired.operation, sdk_evidence: undefined }
      : await this.owner.lookup(reservation.owner_operation_id, {
          kind,
          conversationId: reservation.conversation_id,
        });
    const operation = found.operation;
    if (
      operation.operation_id !== reservation.owner_operation_id ||
      operation.target_id !== reservation.conversation_id ||
      operation.tool !== tools[kind]
    )
      throw new ConversationError(
        "receipt_mismatch",
        "Turn receipt belongs to another conversation operation.",
      );
    if (operation.capture_refusal !== undefined) {
      // Suite sealed an empty capture. Require Manager's matching preflight
      // receipt even if this error code is normally a definitive refusal.
      const sdk = capturedRefusal.safeParse(found.sdk_evidence);
      if (
        !paired &&
        (kind === "send" || kind === "queue-dispatch" || kind === "command") &&
        operation.status === "failed" &&
        operation.result == null &&
        sdk.success &&
        sdk.data.operation_id === operation.child_operation_id &&
        sdk.data.error.operation_id === operation.child_operation_id &&
        sdk.data.error.code === operation.error?.code &&
        sdk.data.recovery.unsubmitted_capture === operation.capture_refusal &&
        sdk.data.error.recovery.unsubmitted_capture ===
          operation.capture_refusal &&
        Boolean(sdk.data.recovery.queue_handoff) === Boolean(queueId)
      ) {
        await policy.settleConversationTurn(meterToken, {
          ...evidence,
          status: "unsubmitted",
        });
      }
      return;
    }
    if (operation.error?.code === "workflow_turn_required") {
      // Suite rejects extra stage prompts before contacting Manager.
      // Conflicting or unavailable child evidence still needs reconciliation.
      if (
        !paired &&
        operation.status === "failed" &&
        operation.result == null &&
        z.uuid().safeParse(operation.child_operation_id).success &&
        missingManagerOperation.safeParse(found.sdk_evidence).success
      ) {
        await policy.settleConversationTurn(meterToken, {
          ...evidence,
          status: "unsubmitted",
        });
      }
      return;
    }
    const sent = sendResult.safeParse(found.sdk_evidence ?? operation.result);
    if (!sent.success) {
      if (
        (operation.status === "failed" || operation.status === "unsupported") &&
        unsubmitted.has(operation.error?.code ?? "")
      ) {
        await policy.settleConversationTurn(meterToken, {
          ...evidence,
          status: "unsubmitted",
        });
        return;
      }
      if (!queueId) return;
    }
    if (reservation.steering) {
      const code = operation.error?.code ?? "";
      if (
        (operation.status === "failed" || operation.status === "unsupported") &&
        found.sdk_evidence == null &&
        operation.result == null &&
        (code === "turn_changed" || unsubmitted.has(code))
      ) {
        await policy.settleConversationTurn(meterToken, {
          ...evidence,
          status: "unsubmitted",
        });
      }
      return;
    }
    let receipt = sent.success ? sent.data : undefined;
    let result: z.infer<typeof turnResult>;
    try {
      if (queueId) {
        const delivery = queueTurn.safeParse(
          paired
            ? paired.delivery
            : await this.owner.delivery(reservation.conversation_id, queueId),
        );
        if (!delivery.success) return;
        const { item, receipt: retained, turn_result } = delivery.data;
        if (
          item.queue_id !== queueId ||
          item.revision !== reservation.queue_revision ||
          item.admission_decision_id !== reservation.decision_id ||
          item.delivery_operation_id !== operation.child_operation_id
        )
          throw new ConversationError(
            "receipt_mismatch",
            "The owner returned a different queue delivery.",
          );
        receipt = retained;
        result = turn_result;
      } else if (receipt) {
        result = turnResult.parse(
          paired
            ? paired.turnResult
            : await this.owner.result(
                reservation.conversation_id,
                receipt.result.turn_id,
              ),
        );
      } else {
        return;
      }
    } catch (error) {
      if (error instanceof ManagerHostError && error.code === "not_found")
        return;
      throw error;
    }
    if (!receipt) return;
    const turn = receipt.result;
    const usage = result.metered_usage;
    if (
      (this.options.sdkChat
        ? usage.schema !==
            `conversation-manager/${this.options.sdkChat}-turn-tokens-1` ||
          !Number.isSafeInteger(usage.input_tokens + usage.output_tokens) ||
          usage.input_tokens + usage.output_tokens === 0 ||
          (result.provider_rejection &&
            result.provider_rejection !== "provider_rate_limited") ||
          (result.status !== "completed" && this.options.sdkChat === "copilot")
        : usage.schema === "conversation-manager/claude-turn-tokens-1" ||
          usage.schema === "conversation-manager/copilot-turn-tokens-1") ||
      (result.provider_rejection && result.status !== "failed") ||
      ("capture_retry_at_ms" in usage && !result.provider_rejection) ||
      receipt.operation_id !== operation.child_operation_id ||
      result.operation_id !== operation.child_operation_id ||
      result.turn_id !== turn.turn_id ||
      usage.native_thread_id !== reservation.native_thread_id ||
      (turn.native_turn_id && usage.native_turn_id !== turn.native_turn_id) ||
      ("baseline_native_turn_id" in usage &&
        usage.baseline_native_turn_id === usage.native_turn_id)
    )
      throw new ConversationError(
        "receipt_mismatch",
        "Usage does not match the exact native turn.",
      );
    await policy.settleConversationTurn(meterToken, {
      ...evidence,
      status: result.status,
      ...(result.provider_rejection && {
        provider_rejection: result.provider_rejection,
      }),
      ...("capture_retry_at_ms" in usage && {
        capture_retry_at_ms: usage.capture_retry_at_ms,
      }),
      owner_attempt_id: result.operation_id,
      turn_id: result.turn_id,
      native_thread_id: usage.native_thread_id,
      native_turn_id: usage.native_turn_id,
      input_tokens: usage.input_tokens,
      output_tokens: usage.output_tokens,
    });
  }
}
