import { createHash } from "node:crypto";
import type {
  IncidentNotice,
  OperationJournal,
  OwnerRoute,
} from "@conductor/operations";
import {
  type RunIncidentKind,
  type SentinelPolicy,
  SentinelPolicyError,
  usageOverrunEvidence,
} from "@conductor/operations/sentinel";
import { z } from "zod";

const noticeIdentity = z.object({
  incident_id: z.string(),
  run_decision_id: z.string(),
  job_id: z.string(),
  review_requested_at: z.string(),
  budget_operation: z.literal("runner.child.run").optional(),
});
const noticeContent = z.discriminatedUnion("event", [
  noticeIdentity.extend({
    event: z.literal("workflow.heartbeat_review_requested"),
    heartbeat_deadline: z.string(),
    last_heartbeat_sequence: z.int().positive(),
  }),
  noticeIdentity.extend({
    event: z.literal("workflow.deadline_review_requested"),
    wall_deadline_at: z.string(),
  }),
  noticeIdentity.extend({
    event: z.literal("workflow.usage_review_requested"),
    usage_detected_at: z.string(),
    usage: usageOverrunEvidence,
  }),
]);

type Delivery = { key: string; content: string };
export type IncidentNoticeOwner = {
  route: string;
  recipient: string;
  detail?: "reference" | "evidence";
  lookup(input: Delivery): Promise<number | undefined>;
  publish(
    input: Delivery,
    approvalId?: string,
    current?: () => boolean | Promise<boolean>,
  ): Promise<{ receiptId: number } | { approvalId: string } | "denied">;
};

type Cursor = { runs: number; notices: number };
type Context = {
  scope: string;
  runner: OwnerRoute;
  journal: OperationJournal;
  policy: SentinelPolicy;
  owner: IncidentNoticeOwner;
  includeChildren?: boolean;
  includeDeadlines?: boolean;
  includeUsage?: boolean;
};

function hash(value: string) {
  return createHash("sha256").update(value).digest("hex");
}

export async function reconcileIncidentNotices(
  context: Context,
  after: Cursor,
  limit: number,
) {
  const { scope, runner, journal, policy, owner } = context;
  const kinds: RunIncidentKind[] = ["heartbeat_missing"];
  if (context.includeDeadlines) kinds.push("run_deadline_exceeded");
  if (context.includeUsage) kinds.push("run_usage_exceeded");
  const runs = journal.pendingWorkflowBudgets(scope, runner, after.runs, limit);
  let unavailable = 0;
  for (const { kind, key } of runs) {
    try {
      const record = journal.lookup({ scope, kind, key });
      if (!record?.externalId) continue;
      const admission = journal.runAdmission(record);
      if (
        !admission?.decisionId ||
        admission.closed ||
        admission.rejected ||
        (admission.budgetOperation && !context.includeChildren)
      )
        continue;
      if (
        admission.runnerAuthority &&
        admission.runnerAuthority !== policy.enforcementIdentity
      ) {
        unavailable++;
        continue;
      }
      for (const kind of kinds) {
        const incident = await policy.checkRunIncident(
          admission.decisionId,
          kind,
        );
        if (!incident?.review_requested_at || incident.acknowledged_at !== null)
          continue;
        const { event, ...evidence } =
          kind === "heartbeat_missing"
            ? {
                event: "workflow.heartbeat_review_requested",
                heartbeat_deadline: incident.deadline_at,
                last_heartbeat_sequence: incident.last_sequence,
              }
            : kind === "run_usage_exceeded"
              ? {
                  event: "workflow.usage_review_requested",
                  usage_detected_at: incident.deadline_at,
                  usage: incident.usage,
                }
              : {
                  event: "workflow.deadline_review_requested",
                  wall_deadline_at: incident.deadline_at,
                };
        const content = JSON.stringify({
          event,
          incident_id: incident.id,
          run_decision_id: incident.decision_id,
          job_id: record.externalId,
          ...evidence,
          review_requested_at: incident.review_requested_at,
          ...(admission.budgetOperation
            ? { budget_operation: admission.budgetOperation }
            : {}),
        });
        journal.openIncidentNotice(record, {
          key: `incident-${hash(JSON.stringify([record.id, incident.id]))}`,
          incidentId: incident.id,
          runDecisionId: incident.decision_id,
          route: owner.route,
          content,
        });
      }
    } catch {
      unavailable++;
    }
  }

  const notices = journal.pendingIncidentNotices(
    scope,
    runner.route,
    owner.route,
    after.notices,
    limit,
  );
  for (const notice of notices) {
    try {
      await deliverIncidentNotice(context, notice);
    } catch {
      unavailable++;
    }
  }

  return {
    nextAfter: {
      runs: runs.length === limit ? (runs.at(-1)?.cursor ?? 0) : 0,
      notices: notices.length === limit ? (notices.at(-1)?.cursor ?? 0) : 0,
    },
    unavailable,
  };
}

async function deliverIncidentNotice(
  {
    scope,
    journal,
    policy,
    owner,
    includeChildren,
    includeDeadlines,
    includeUsage,
  }: Context,
  notice: IncidentNotice,
) {
  const { key } = notice;
  const referenceOnly = owner.detail === "reference";
  const delivery = {
    key,
    content: referenceOnly
      ? JSON.stringify({
          event: "workflow.incident_review_requested",
          incident_id: notice.incidentId,
        })
      : notice.content,
  };
  if (notice.state !== "queued") {
    const receiptId = await owner.lookup(delivery);
    if (receiptId !== undefined) {
      journal.settleIncidentNotice(key, { receiptId });
      return;
    }
    if (notice.state === "checking_receipt") return;
  }

  const evidence = noticeContent.parse(JSON.parse(notice.content));
  const wallDeadline = evidence.event === "workflow.deadline_review_requested";
  const usage = evidence.event === "workflow.usage_review_requested";
  if (evidence.budget_operation && !includeChildren) return;
  if (wallDeadline && !includeDeadlines) return;
  if (usage && !includeUsage) return;
  const kind = usage
    ? "run_usage_exceeded"
    : wallDeadline
      ? "run_deadline_exceeded"
      : "heartbeat_missing";
  const active = async () => {
    const current = await policy.checkRunIncident(notice.runDecisionId, kind);
    return (
      current?.id === notice.incidentId &&
      current.acknowledged_at === null &&
      (evidence.event !== "workflow.heartbeat_review_requested" ||
        current.last_sequence === evidence.last_heartbeat_sequence) &&
      current.review_requested_at === evidence.review_requested_at
    );
  };
  if (!(await active())) {
    journal.settleIncidentNotice(key, "retired");
    return;
  }

  let decisionId: string | undefined;
  try {
    decisionId = await policy.authorize(
      {
        operation: usage
          ? "workflow.usage_notify"
          : wallDeadline
            ? "workflow.deadline_notify"
            : "workflow.incident_notify",
        operationKey: key,
        scope,
        route: owner.route,
        target: evidence.job_id,
        intentDigest: hash(JSON.stringify([owner.route, delivery.content])),
        context: {
          ...evidence,
          recipient: owner.recipient,
          ...(referenceOnly && {
            notice_detail: "reference",
            notice_digest: hash(delivery.content),
          }),
        },
        parameters: {
          incident_id: notice.incidentId,
          recipient: owner.recipient,
          ...(referenceOnly
            ? {
                notice_detail: "reference",
                notice_digest: hash(delivery.content),
              }
            : wallDeadline
              ? { wall_deadline_at: evidence.wall_deadline_at }
              : usage
                ? {
                    usage_detected_at: evidence.usage_detected_at,
                    usage: evidence.usage,
                  }
                : {}),
          ...(!referenceOnly && evidence.budget_operation
            ? { budget_operation: evidence.budget_operation }
            : {}),
        },
      },
      {
        recoverApproval: {
          approvalId: notice.policyApprovalId ?? undefined,
          revalidate: true,
        },
      },
    );
  } catch (error) {
    if (!(error instanceof SentinelPolicyError)) throw error;
    if (
      error.code === "policy_approval_required" &&
      error.decision?.approval_id
    ) {
      journal.rememberIncidentNoticeApproval(
        key,
        "policy",
        error.decision.approval_id,
      );
      return;
    }
    if (error.code !== "policy_denied") throw error;
    journal.settleIncidentNotice(key, "denied");
    return;
  }
  if (!decisionId)
    throw new Error("Incident notification requires Sentinel enforcement.");
  if (!(await active())) {
    journal.settleIncidentNotice(key, "retired");
    return;
  }
  if (!journal.startIncidentNotice(key, decisionId)) return;
  const result = await owner.publish(
    delivery,
    notice.ownerApprovalId ?? undefined,
    active,
  );
  if (result === "denied") journal.settleIncidentNotice(key, "denied");
  else if ("approvalId" in result)
    journal.rememberIncidentNoticeApproval(key, "carrier", result.approvalId);
  else journal.settleIncidentNotice(key, result);
}
