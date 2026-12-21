import { hash, openWorkspaceScope } from "@conductor/conversation/scope";
import { ManagerHost } from "@conductor/manager-suite";
import { canonicalDigest } from "@conductor/operations";
import type { CoordinatorOptions, MemberExecution } from "./plan-contracts.js";
import { conflict } from "./run-store.js";

// No worker or endpoint identifier is taken from the cleanup request.
export async function releaseCheckoutWorker(
  options: CoordinatorOptions,
  member: MemberExecution,
  runId: string,
  cwd: string,
  guard: () => void,
) {
  const ref = member.reference;
  const descriptor = process.env.CONDUCTOR_MANAGER_DESCRIPTOR;
  if (
    !descriptor ||
    ref?.schema !== "conductor.work-delegation-ref/v1" ||
    !member.checkout
  )
    conflict("Confirm the original checkout delegation before cleanup.");
  const manager = await ManagerHost.connect(descriptor);
  const { scope } = await openWorkspaceScope(
    cwd,
    process.env.CONDUCTOR_AUTHORITY,
  );
  if (ref.route !== `delegate:${hash([scope, manager.routeId])}`)
    conflict("Restore the original checkout delegation owner.");
  guard();
  await options.authorize("conversation.close", {
    native_scope: hash(scope),
    native_route: manager.routeId,
    conversation_id: ref.conversationId,
    turn_id: ref.turnId,
    assignment_id: ref.assignmentId,
    native_attempt_id: ref.attemptId,
    work_item_id: member.workItemId,
    run_id: runId,
    lease_id: member.checkout.leaseId,
    scope_digest: canonicalDigest([member.requestKey, ref, member.checkout]),
  });
  guard();
  await manager.releaseWorkCheckout({
    task_id: ref.assignmentId,
    attempt_id: ref.attemptId,
    conversation_id: ref.conversationId,
    turn_id: ref.turnId,
    cwd,
  });
  guard();
}
