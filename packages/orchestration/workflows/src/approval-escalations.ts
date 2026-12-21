import { createHash } from "node:crypto";
import type { SentinelPolicy } from "@conductor/operations/sentinel";
import { z } from "zod";
import type { IncidentNoticeOwner } from "./incident-notices.js";

const content = z.strictObject({
  event: z.literal("approval.backup_review_requested"),
  project_id: z.string(),
  approval_id: z.string(),
  expires_at: z.iso.datetime({ offset: true }),
});

export type ApprovalEscalationOptions = {
  policy: SentinelPolicy;
  owner: IncidentNoticeOwner;
};

export async function reconcileApprovalEscalations(
  { policy, owner }: ApprovalEscalationOptions,
  scope: string,
  after: number,
  limit: number,
) {
  if (!policy.enforcementIdentity)
    throw new Error("Approval escalation requires Sentinel enforcement.");
  const page = await policy.pendingApprovalEscalations(
    scope,
    owner.route,
    after,
    limit,
  );
  if (!page) throw new Error("Sentinel returned no approval escalation page.");
  let unavailable = 0;
  for (const notice of page.notices) {
    const id = notice.approval_id;
    try {
      const body = content.parse(JSON.parse(notice.content));
      if (
        body.approval_id !== id ||
        body.expires_at !== notice.expires_at ||
        notice.recipient !== owner.recipient
      )
        throw new Error(
          "Sentinel returned a different approval escalation notice.",
        );
      const delivery = {
        key: `approval-escalation-${id}`,
        content: notice.content,
      };
      // A recovered receipt proves an earlier send, even after the review closes.
      if (notice.dispatch_at) {
        const receiptId = await owner.lookup(delivery);
        if (receiptId !== undefined) {
          await policy.reportApprovalEscalationDelivery(
            id,
            scope,
            owner.route,
            { receiptId },
          );
          continue;
        }
      }
      const digest = createHash("sha256").update(notice.content).digest("hex");
      const started = performance.now();
      const check = await policy.checkApprovalEscalationDispatch(
        id,
        scope,
        owner.route,
        owner.recipient,
        digest,
      );
      if (!check || performance.now() - started >= check.fresh_for_ms) continue;
      const outcome = await owner.publish(
        delivery,
        notice.owner_approval_id ?? undefined,
        () => performance.now() - started < check.fresh_for_ms,
      );
      if (outcome !== "denied")
        await policy.reportApprovalEscalationDelivery(
          id,
          scope,
          owner.route,
          outcome,
        );
    } catch {
      unavailable++;
    }
  }
  return { nextAfter: page.next_after, unavailable };
}
