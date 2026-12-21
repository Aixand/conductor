import { createHash } from "node:crypto";
import {
  type SentinelPolicy,
  SentinelPolicyError,
} from "@conductor/operations/sentinel";
import type { IncidentNoticeOwner } from "./incident-notices.js";

export type ProjectNoticeOptions = {
  policy: SentinelPolicy;
  owner: IncidentNoticeOwner;
};

export async function reconcileProjectNotices(
  { policy, owner }: ProjectNoticeOptions,
  scope: string,
  after: number,
  limit: number,
  channel:
    | "budget-threshold-notices"
    | "monitoring-alerts" = "budget-threshold-notices",
) {
  const monitoring = channel === "monitoring-alerts";
  if (!policy.enforcementIdentity)
    throw new Error("Project notifications require Sentinel enforcement.");
  const page = await policy.pendingProjectNotices(
    channel,
    scope,
    owner.route,
    after,
    limit,
  );
  if (!page) throw new Error("Sentinel returned no project notices.");
  let unavailable = 0;
  for (const notice of page.notices) {
    const key = `${monitoring ? "project-alert" : "budget-threshold"}-${notice.id}`;
    const delivery = { key, content: notice.content };
    try {
      if (notice.decision_id) {
        const receiptId = await owner.lookup(delivery);
        if (receiptId !== undefined) {
          await policy.reportProjectNoticeDelivery(
            channel,
            notice.id,
            notice.decision_id,
            { receiptId },
          );
          continue;
        }
      }
      if (notice.resolved_at) continue;
      const decisionId = await policy.authorize(
        {
          operation: monitoring
            ? "monitoring.notify"
            : "budget.threshold_notify",
          operationKey: key,
          scope,
          route: owner.route,
          target: notice.id,
          intentDigest: createHash("sha256")
            .update(notice.content)
            .digest("hex"),
          context: { recipient: owner.recipient },
        },
        {
          recoverApproval: {
            approvalId: notice.policy_approval_id ?? undefined,
            revalidate: true,
          },
        },
      );
      if (!decisionId)
        throw new Error("Sentinel did not authorize the project notice.");
      const result = await owner.publish(
        delivery,
        notice.owner_approval_id ?? undefined,
        async () => {
          const latest = await policy.pendingProjectNotices(
            channel,
            scope,
            owner.route,
            notice.sequence - 1,
            1,
          );
          const current = latest?.notices[0];
          return (
            current?.id === notice.id &&
            current.sequence === notice.sequence &&
            current.content === notice.content &&
            current.decision_id === decisionId &&
            current.owner_approval_id === notice.owner_approval_id &&
            !current.resolved_at &&
            !current.receipt_id
          );
        },
      );
      if (result !== "denied")
        await policy.reportProjectNoticeDelivery(
          channel,
          notice.id,
          decisionId,
          result,
        );
    } catch (error) {
      if (
        !(error instanceof SentinelPolicyError) ||
        (error.code !== "policy_denied" &&
          error.code !== "policy_approval_required")
      ) {
        unavailable++;
      }
    }
  }
  return { nextAfter: page.next_after, unavailable };
}
