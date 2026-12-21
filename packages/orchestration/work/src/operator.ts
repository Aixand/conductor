import { checkoutActions } from "./checkouts.js";
import { planActions } from "./plan-contracts.js";

import { supervisionActions } from "./supervision-commands.js";

const coordinatorActions = {
  ...planActions,
  ...checkoutActions,
  ...supervisionActions,
};
export async function openConfiguredCoordinator() {
  const runtime = await import("./host-runtime.js");
  return runtime.openConfiguredCoordinator();
}

const commands = {
  "plans.preview": [
    "preview_work_plan",
    "Resolve all authorized pages and retain a frozen preview without starting development.",
  ],
  "plans.approve": [
    "approve_work_plan",
    "Approve the retained digest of a complete Work run plan.",
  ],
  "plans.get": [
    "inspect_work_plan",
    "Inspect one approved or proposed Work plan revision.",
  ],
  "plans.query": [
    "list_work_plans",
    "List visible Work run plan revisions in this binding.",
  ],
  "plans.start": [
    "start_work_plan",
    "Start a previously approved plan using its reviewed revision and stable operation key.",
  ],
  "runs.get": [
    "inspect_work_run",
    "Read the current run, its original attempts and ordered state changes.",
  ],
  "runs.query": [
    "list_work_runs",
    "List the authenticated principal's scoped runs.",
  ],
  "runs.pause": [
    "pause_work_run",
    "Freeze new admissions and request supported holds for current attempts.",
  ],
  "runs.resume": [
    "resume_work_run",
    "Recheck authority and release supported holds or explicitly selected manual members.",
  ],
  "runs.cancel": [
    "cancel_work_run",
    "Stop dispatch and request cancellation from each native owner.",
  ],
  "runs.retry": [
    "retry_work_member",
    "Retry a settled failed member against an approved newer work definition.",
  ],
  "runs.reconcile": [
    "reconcile_work_run",
    "Recover existing receipts without dispatching new members.",
  ],
  "attempts.get": [
    "inspect_work_run_attempt",
    "Inspect the exact authorized attempt and retained outcome.",
  ],
  "attempts.changes": [
    "inspect_work_changes",
    "Review a bounded page of the exact checkout changes.",
  ],
  "incidents.query": [
    "list_work_incidents",
    "Inspect authorized supervision incidents and actions.",
  ],
  "incidents.intervene": [
    "intervene_work_incident",
    "Pause, request review, escalate or apply a reviewed assignment replacement.",
  ],
  "incidents.resolve": [
    "resolve_work_incident",
    "Resolve a specific incident revision without bypassing the underlying gate.",
  ],
  "mandates.query": [
    "list_work_mandates",
    "Read current and historical run supervision mandates.",
  ],
  "mandates.create": [
    "create_work_mandate",
    "Assign a bounded enrolled supervisor to an approved run.",
  ],
  "mandates.revoke": [
    "revoke_work_mandate",
    "Revoke the mandate, stop admission and request native cancellation.",
  ],
  "attempts.files": [
    "inspect_work_files",
    "List approved files or read one file by its checkout-bound identifier.",
  ],
  "attempts.test-profiles": [
    "list_work_test_profiles",
    "List only test profiles approved for this lease.",
  ],
  "attempts.test-receipts": [
    "list_work_test_receipts",
    "Inspect redacted validation results and tested revisions.",
  ],
  "attempts.integration-preview": [
    "preview_work_integration",
    "Compare the reviewed checkout and destination before local integration.",
  ],
  "attempts.save": [
    "save_work_file",
    "Save a regular text file against the reviewed digest under an exclusive checkout lease.",
  ],
  "attempts.test": [
    "run_work_test",
    "Run one approved verification profile in its leased checkout.",
  ],
  "attempts.commit": [
    "commit_work_changes",
    "Create one local commit for the exact reviewed change.",
  ],
  "attempts.integrate": [
    "integrate_work_changes",
    "Validate a private candidate and advance the approved local reference.",
  ],
  "attempts.cleanup": [
    "cleanup_work_checkout",
    "Release a settled worktree only after checking preservation of its history.",
  ],
} as const satisfies Record<
  keyof typeof coordinatorActions,
  readonly [string, string]
>;

export const workOperatorCommands = Object.entries(commands).map(
  ([route, [name, description]]) => {
    const action = route as keyof typeof commands;
    return {
      name,
      description,
      action,
      command: name.replaceAll("_", "-"),
      schema: coordinatorActions[action],
    };
  },
);
export async function invokeWorkOperator(action: string, input: unknown) {
  const coordinator = await openConfiguredCoordinator();
  try {
    return await coordinator.execute(action, input);
  } finally {
    coordinator.close();
  }
}
