import { randomUUID } from "node:crypto";
import { ManagerHostError } from "@conductor/manager-suite";
import {
  type OperationPolicy,
  SentinelPolicyError,
} from "@conductor/operations/sentinel";
import type { ConversationOperation } from "./index.js";
import type {
  ConversationJournal,
  QueueRelease,
  QueueReleaseAuthorities,
  QueueReleaseUpdate,
} from "./journal.js";
import { ConversationError, FundedProviderWait } from "./scope.js";

// Keep the revision from the exact authorization attempt. The payer may
// change before the reconciler saves a waiting queue release.
export class QueueEstimateRequired extends SentinelPolicyError {
  constructor(
    error: SentinelPolicyError,
    readonly payerRevision: number,
  ) {
    super(error.code, error.message, error.decision);
  }
}

export function releaseKey(project = false) {
  return `${project ? "project" : "queue"}-release:${randomUUID()}`;
}

type Dispatch = (release: QueueRelease) => Promise<ConversationOperation>;

const retryableDispatch = new Set([
  "auth_recovery_pending",
  "budget_estimate_invalidated",
  "delegation_group_cost_changed",
  "turn_budget_changed",
  "usage_baseline_unavailable",
  "busy",
  "host_unavailable",
  "model_changed",
  "mcp_inventory_changed",
  "mcp_inventory_unavailable",
  "payer_dispatch_unavailable",
  "quota_evidence_changed",
  "quota_evidence_unavailable",
  "quota_exhausted",
  "queue_changed",
  "state_changed",
]);
const obsoleteApproval = new Set([
  "approval_expired",
  "approval_not_found",
  "approval_not_recoverable",
  "approval_policy_changed",
  "approval_request_mismatch",
]);

export async function reconcileQueueReleases(
  journal: ConversationJournal,
  scope: string,
  route: string,
  admissionScope: string,
  policy: OperationPolicy,
  authorities: QueueReleaseAuthorities,
  dispatch: Dispatch,
  inspectTarget: (
    release: QueueRelease,
  ) => Promise<"active" | "ended" | "expired" | undefined>,
) {
  let checked = 0;
  for (; checked < (authorities.project ? 1 : 8); checked++) {
    const now = Date.now();
    const release = journal.claimQueueRelease(
      scope,
      route,
      admissionScope,
      now,
      now + 60_000,
      releaseKey(),
      authorities,
    );
    if (!release) break;
    const inspectingReceipt = Boolean(journal.get(scope, release.dispatchKey));
    const next = await checkRelease(
      release,
      policy,
      dispatch,
      inspectingReceipt,
      inspectTarget,
    );
    journal.finishQueueRelease(scope, route, admissionScope, release, next);
  }
  return { checked };
}

async function checkRelease(
  release: QueueRelease,
  policy: OperationPolicy,
  dispatch: Dispatch,
  inspectingReceipt: boolean,
  inspectTarget: (
    release: QueueRelease,
  ) => Promise<"active" | "ended" | "expired" | undefined>,
): Promise<QueueReleaseUpdate> {
  const defer = (
    state: QueueRelease["state"],
    detail: string | null,
    delay = detail === "queue_waiting_tools" ? 500 : 10_000,
  ) => ({
    state,
    detail,
    nextCheckAt: Date.now() + delay,
  });
  const retry = (detail: string) => ({
    ...defer("waiting", detail),
    approvalId: null,
    dispatchKey: releaseKey(release.dispatchKey.startsWith("project-release:")),
  });
  const finish = (state: QueueRelease["state"], detail: string | null) => ({
    state,
    detail,
    nextCheckAt: null,
  });
  try {
    if (release.approvalId && !inspectingReceipt) {
      const status = await policy.inspectApprovalStatus?.(release.approvalId);
      if (status === "rejected") return finish("rejected", "approval_rejected");
      if (status === "pending") {
        const target = await inspectTarget(release);
        if (target === "expired") return finish("settled", "queue_expired");
        return target === "ended"
          ? finish("settled", "queue_target_ended")
          : defer(
              "review",
              "policy_approval_required",
              target === "active" ? 1_000 : 10_000,
            );
      }
      if (status === "expired") return retry("approval_expired");
      if (status === undefined)
        return defer("review", "approval_status_unavailable");
    }
    const receipt = await dispatch(release);
    if (receipt.status === "accepted" || receipt.status === "completed")
      return finish("dispatched", null);
    if (receipt.status === "uncertain" || receipt.status === "pending")
      return defer("checking_receipt", receipt.error?.code ?? null);
    const code = receipt.error?.code ?? receipt.status;
    return retryableDispatch.has(code) ? retry(code) : finish("settled", code);
  } catch (error) {
    if (error instanceof FundedProviderWait) {
      const next = defer("waiting", error.code, error.retryAfterSeconds * 1000);
      // Check expiry even if the provider will be unavailable for longer.
      if (error.queueExpiresAt !== undefined)
        next.nextCheckAt = Math.min(
          next.nextCheckAt,
          Math.max(Date.now() + 500, error.queueExpiresAt),
        );
      return next;
    }
    if (error instanceof SentinelPolicyError) {
      if (
        error.code === "policy_approval_required" &&
        error.decision?.approval_id
      ) {
        const target = await inspectTarget(release);
        if (target === "expired") return finish("settled", "queue_expired");
        return target === "ended"
          ? finish("settled", "queue_target_ended")
          : {
              ...defer(
                "review",
                "policy_approval_required",
                target === "active" ? 1_000 : 10_000,
              ),
              approvalId: error.decision.approval_id,
            };
      }
      const reason = error.decision?.reason ?? error.code;
      if (reason === "approval_rejected") return finish("rejected", reason);
      if (release.approvalId && obsoleteApproval.has(reason))
        return retry(reason);
      const subject = error.decision?.estimate_subject;
      if (
        (reason === "budget_estimate_unverified" ||
          reason === "budget_estimate_stale") &&
        subject?.operation === "conversation.queue_dispatch" &&
        subject.intent_digest
      )
        return {
          ...defer("waiting", reason),
          estimateSubject: subject,
          ...(error instanceof QueueEstimateRequired && {
            estimatePayerRevision: error.payerRevision,
          }),
        };
      return defer("waiting", reason);
    }
    if (
      error instanceof ConversationError ||
      error instanceof ManagerHostError
    ) {
      if (
        [
          "not_found",
          "queue_settled",
          "queue_target_ended",
          "queue_expired",
          "unauthorized",
          "unsupported",
          "authority_revoked",
        ].includes(error.code)
      )
        return finish("settled", error.code);
      return defer(
        inspectingReceipt ? "checking_receipt" : "waiting",
        error.code,
      );
    }
    return defer(
      inspectingReceipt ? "checking_receipt" : "waiting",
      "queue_release_unavailable",
    );
  }
}
