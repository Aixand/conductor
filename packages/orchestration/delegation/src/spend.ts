import { ConversationError, hash } from "@conductor/conversation/scope";
import type { DelegationOwner } from "@conductor/manager-suite";
import type { SentinelPolicy } from "@conductor/operations/sentinel";
import { z } from "zod";

const schema = z.literal("orchestration-mcp/delegated-token-usage-1");
const id = z.string().regex(/^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$/u);
const terminal = z.strictObject({
  schema,
  reservation_id: id,
  attempt_key: id,
  status: z.enum(["completed", "failed", "cancelled"]),
  provider_rejection: z
    .enum(["provider_rate_limited", "provider_quota_exhausted"])
    .optional(),
  assignment_id: id,
  assignment_attempt_id: id,
  conversation_id: id,
  turn_id: id,
  native_thread_id: id,
  native_turn_id: id,
  input_tokens: z.int().nonnegative(),
  output_tokens: z.int().nonnegative(),
});
const externalSpend = terminal.extend({
  external_index: z.int().positive(),
  baseline_native_turn_id: id,
});
const ownerSpend = z.union([
  z.strictObject({
    schema,
    reservation_id: id,
    attempt_key: id,
    status: z.literal("unsubmitted"),
    assignment_id: id.optional(),
    assignment_attempt_id: id.optional(),
  }),
  terminal.extend({
    owner_send_id: id,
    capture_retry_at_ms: z.int().positive().optional(),
  }),
]);

export type DelegationSpendOptions = {
  policy: SentinelPolicy;
  meterActor: string;
  meterToken: string;
};

export class DelegationSpend {
  private cursor = "";
  private externalCursor = "";
  private reconciling = false;

  constructor(
    private readonly owner: DelegationOwner,
    private readonly scope: string,
    private readonly options: DelegationSpendOptions,
    private readonly recoverSeals: () => Promise<void>,
  ) {}

  async checkMeter() {
    const support = z.strictObject({ schema, status: z.literal("supported") });
    if (!support.safeParse(await this.owner.inspectDelegationSpend?.()).success)
      throw new ConversationError(
        "unsupported",
        "The owner cannot confirm native delegation spending.",
      );
    const { policy, meterActor, meterToken } = this.options;
    await policy.checkConversationTurnMeter(meterActor, meterToken);
    return meterActor;
  }

  async reconcile() {
    if (this.reconciling || !this.owner.inspectDelegationSpend) return;
    this.reconciling = true;
    try {
      await this.recoverSeals();
      const { policy, meterActor } = this.options;
      const page = await policy.pendingDelegationSpend(
        hash(this.scope),
        this.owner.routeId,
        this.cursor,
      );
      if (!page) return;
      this.cursor = page.next_after;
      for (const reservation of page.reservations) {
        if (reservation.meter_actor_id !== meterActor) continue;
        await this.settle(reservation.id, reservation.attempt_key);
      }
      await this.reconcileContinuations();
    } catch {
      this.cursor = "";
    } finally {
      this.reconciling = false;
    }
  }

  private async reconcileContinuations() {
    const { policy, meterActor } = this.options;
    try {
      const page = await policy.delegationContinuations(
        hash(this.scope),
        this.owner.routeId,
        this.externalCursor,
      );
      if (!page) return;
      this.externalCursor = page.next_after;
      for (const item of page.reservations) {
        if (item.meter_actor_id !== meterActor) continue;
        // Drain a bounded backlog per worker. Sentinel retains the next index
        // so losing a reply cannot duplicate a charge or skip a continuation.
        for (let offset = 0; offset < 8; offset++) {
          if (
            !(await this.settle(
              item.id,
              item.attempt_key,
              item.external_index + offset,
            ))
          )
            break;
        }
      }
    } catch {
      this.externalCursor = "";
    }
  }

  async settle(
    reservationId: string,
    attemptKey: string,
    externalIndex?: number,
  ) {
    try {
      const parser = externalIndex === undefined ? ownerSpend : externalSpend;
      const outcome = parser.safeParse(
        await this.owner.inspectDelegationSpend?.({
          sourceOperationId: attemptKey,
          reservationId,
          ...(externalIndex !== undefined && { externalIndex }),
        }),
      );
      if (
        !outcome.success ||
        ("provider_rejection" in outcome.data &&
          outcome.data.provider_rejection &&
          outcome.data.status !== "failed") ||
        ("capture_retry_at_ms" in outcome.data &&
          outcome.data.capture_retry_at_ms !== undefined &&
          !outcome.data.provider_rejection) ||
        outcome.data.reservation_id !== reservationId ||
        ("external_index" in outcome.data &&
          outcome.data.external_index !== externalIndex) ||
        outcome.data.attempt_key !== attemptKey
      )
        return false;
      const { schema: _, ...evidence } = outcome.data;
      const { policy, meterToken } = this.options;
      return Boolean(await policy.settleDelegationSpend(meterToken, evidence));
    } catch {
      // Owner or meter ambiguity retains the exact reservation for retry.
      return false;
    }
  }
}
