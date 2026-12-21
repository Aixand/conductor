import { randomUUID } from "node:crypto";
import { canonicalDigest, operationKey } from "@conductor/operations";
import { z } from "zod";
import type { openLocalWork } from "./local.js";
import {
  type CoordinatorOptions,
  type MemberExecution,
  type PlanMember,
  type PlanTarget,
  pageFields,
  type WorkRun,
  type WorkRunPlan,
} from "./plan-contracts.js";
import { conflict, finished, type RunStore } from "./run-store.js";

const grant = z.enum([
  "observe",
  "pause",
  "request_review",
  "escalate",
  "reassign",
]);
const query = z.strictObject({
  ...pageFields,
  query: z.string().max(256).optional(),
  workItemId: z.uuid().optional(),
  runId: z.uuid().optional(),
});
const mutate = z.strictObject({
  bindingRevision: z.int().positive(),
  operationKey,
  reason: z.string().trim().min(1).max(1000),
});
const versioned = mutate.extend({
  id: z.uuid(),
  expectedVersion: z.int().positive(),
});
export const supervisionActions = {
  "mandates.query": query,
  "mandates.create": mutate.extend({
    runId: z.uuid(),
    supervisorId: z.string().trim().min(1).max(128),
    name: z.string().trim().min(1).max(120),
    expiresAt: z.iso.datetime({ offset: true }),
    grants: z.array(grant).min(1).max(5),
  }),
  "mandates.revoke": versioned,
  "incidents.query": query,
  "incidents.intervene": versioned.extend({
    intervention: grant.exclude(["observe"]),
    replacementActorId: z.uuid().optional(),
  }),
  "incidents.resolve": versioned,
};
type Action = keyof typeof supervisionActions;
type Authorization = {
  actor: string;
  decisionId: string;
  at: string;
  operation: string;
  reason: string;
  effectId?: string;
};
type RecordIdentity = {
  id: string;
  version: number;
  runId: string;
  name: string;
  history: Authorization[];
};
export type RunMandate = RecordIdentity & {
  supervisorId: string;
  targetDigest: string;
  expiresAt: string;
  grants: z.output<typeof grant>[];
  state: "active" | "expired" | "revoked" | "completed";
  monitorId?: string;
  automatic?: boolean;
  route?: string;
  requestKey?: string;
  budgetReceipt?: string;
  budgetState?: "reserving" | "held" | "settled" | "released";
  costMicros?: number;
  tokens?: number;
};
export type RunIncident = RecordIdentity & {
  fingerprint: string;
  workItemId?: string;
  attemptId?: string;
  state:
    | "open"
    | "resolved"
    | "paused"
    | "review_requested"
    | "escalated"
    | "reassigned";
  reason: string;
  createdAt: string;
  wake?: "pending" | "delivered";
  wakeRevision?: number;
};
export function currentMandate(run: WorkRun) {
  return run.mandates?.at(-1);
}
export function registerSupervision(
  plan: WorkRunPlan,
  run: WorkRun,
  profile: PlanTarget | undefined,
) {
  if (
    !plan.supervisorId ||
    profile?.target.kind !== "supervisor" ||
    !plan.supervisorDigest
  )
    return;
  run.mandates = [
    {
      id: randomUUID(),
      version: 1,
      name: profile.target.mandate.title,
      supervisorId: plan.supervisorId,
      targetDigest: plan.supervisorDigest,
      grants: [
        "observe",
        "pause",
        "request_review",
        "escalate",
        ...(profile.target.mandate.workAssignments?.length
          ? ["reassign" as const]
          : []),
      ],
      runId: run.runId,
      state: "active",
      expiresAt: new Date(
        Math.min(
          Date.parse(run.expiresAt),
          profile.target.mandate.limits.deadline ?? Infinity,
        ),
      ).toISOString(),
      automatic: true,
      history: [
        {
          actor: run.requester,
          at: run.startedAt,
          decisionId: run.decisionId,
          operation: "start",
          reason: "Approved supervised run",
        },
      ],
    },
  ];
}
export function incident(
  run: WorkRun,
  reason: string,
  member?: MemberExecution,
) {
  const fingerprint = canonicalDigest([
    run.runId,
    member?.workItemId,
    member?.generation,
    member?.version,
    member?.assignmentVersion,
    reason,
  ]);
  run.incidents ??= [];
  if (run.incidents.some((item) => item.fingerprint === fingerprint)) return;
  const mandate = currentMandate(run);
  const escalate =
    mandate?.state === "active" && mandate.grants.includes("escalate");
  run.incidents.push({
    id: randomUUID(),
    version: 1,
    runId: run.runId,
    name: reason.replaceAll("_", " "),
    reason,
    fingerprint,
    workItemId: member?.workItemId,
    attemptId: member?.attemptId,
    state: "open",
    createdAt: new Date().toISOString(),
    history: [],
    ...(escalate && { wake: "pending" }),
  });
}
export function refreshSupervision(run: WorkRun) {
  const mandate = currentMandate(run);
  if (mandate) {
    if (run.monitorId) mandate.monitorId = run.monitorId;
    if (mandate.state === "active" && finished.has(run.state)) {
      mandate.state = "completed";
      mandate.version++;
    }
  }
  const before = run.incidents?.length ?? 0;
  for (const member of run.members) {
    if (member.state === "failed")
      incident(run, member.waitReason ?? "execution_failed", member);
    else if (
      member.waitReason &&
      /uncertain|reconcil|budget|denied|approval|conflict|revoked|unavailable|blocked|needs_input|exhausted|failed|waiting_for_review/u.test(
        member.waitReason,
      )
    )
      incident(run, member.waitReason, member);
  }
  if (
    run.waitReason &&
    !run.waitReason.startsWith("incident_") &&
    run.state === "paused" &&
    (run.incidents?.length ?? 0) === before &&
    !run.members.some((m) => m.waitReason === run.waitReason)
  )
    incident(run, run.waitReason);
}
export function expireSupervision(run: WorkRun) {
  const mandate = currentMandate(run);
  if (mandate?.state !== "active" || Date.parse(mandate.expiresAt) > Date.now())
    return false;
  mandate.state = "expired";
  mandate.version++;
  if (!run.stopReason && !finished.has(run.state)) {
    run.stopGeneration++;
    run.state = "paused";
    run.waitReason = "supervision_expired";
  }
  return true;
}
export function mandateAllowsDispatch(run: WorkRun) {
  const grant = currentMandate(run);
  return (
    (!grant ||
      (grant.state === "active" &&
        !!run.monitorId &&
        Date.parse(grant.expiresAt) > Date.now())) &&
    Date.parse(run.expiresAt) > Date.now()
  );
}
export function withinScope(
  options: CoordinatorOptions,
  members: (PlanMember & Partial<Pick<MemberExecution, "reference">>)[],
  profile: PlanTarget,
) {
  if (profile.target.kind !== "supervisor") return false;
  const mandate = profile.target.mandate;
  // A saved enrollment can be reused on several projects. A grant must be
  // bound to this execution before handing any observation to the monitor.
  const refs = members.flatMap((m) => (m.reference ? [m.reference] : []));
  const agents = refs.filter(
    (r) => r.schema === "conductor.work-delegation-ref/v1",
  );
  const workflows = refs.filter(
    (r) => r.schema === "aixand.workflow-job-ref/v1",
  );
  const verified = (entry: {
    owner: string;
    workspaceId: string;
    workItemId: string;
    definitionRevision: number;
  }) =>
    entry.owner === options.owner.route &&
    entry.workspaceId === options.binding.workspaceId &&
    members.some(
      (m) =>
        entry.workItemId === m.workItemId &&
        entry.definitionRevision === m.definitionRevision,
    );
  const workflow = (entry: { key: string; jobId: string }) =>
    workflows.some((r) => r.key === entry.key && r.jobId === entry.jobId);
  return (
    !mandate.nesting &&
    !mandate.workflowGrants?.length &&
    !mandate.delegationActions?.some(
      (a) => a === "assign" || a === "reassign",
    ) &&
    (!mandate.assignment ||
      (mandate.assignment.kind === "project" &&
        mandate.assignment.id === options.binding.sentinelProjectId)) &&
    (!mandate.workVerification || verified(mandate.workVerification)) &&
    (!mandate.workflowVerification || workflow(mandate.workflowVerification)) &&
    mandate.followUpTargets.every((id) =>
      agents.some((a) => a.conversationId === id),
    ) &&
    !mandate.workAssignments?.some(
      (entry) =>
        entry.owner !== options.owner.route ||
        entry.workspaceId !== options.binding.workspaceId ||
        !members.some(
          (m) =>
            entry.workItemId === m.workItemId &&
            entry.assignmentId === m.assignmentId,
        ),
    ) &&
    mandate.watches.every((entry) => {
      switch (entry.kind) {
        case "timer":
          return true;
        case "work_verification":
          return verified(entry);
        case "workflow_job":
          return workflow(entry);
        case "delegated_report":
          return agents.some(
            (a) =>
              entry.assignmentId === a.assignmentId &&
              entry.attemptId === a.attemptId &&
              (!entry.ownerRoute || entry.ownerRoute === a.route) &&
              !entry.ownerConversationId,
          );
        case "conversation_turn":
          return agents.some(
            (a) =>
              entry.conversationId === a.conversationId &&
              entry.turnId === a.turnId,
          );
        case "conversation_history":
          return agents.some((a) => entry.conversationId === a.conversationId);
        default:
          return false;
      }
    })
  );
}
export function verifyScope(
  options: CoordinatorOptions,
  run: WorkRun,
  profile: PlanTarget,
  grants: string[],
) {
  if (
    profile.target.kind !== "supervisor" ||
    !withinScope(options, run.members, profile)
  )
    conflict("The supervisor mandate is outside the approved run.");
  const mandate = profile.target.mandate;
  if (grants.includes("reassign") && !mandate.workAssignments?.length)
    conflict("The supervisor has no reviewed replacement grant.");
}
function replacements(
  run: WorkRun,
  options: CoordinatorOptions,
  record: RunIncident,
) {
  const mandate = currentMandate(run),
    profile = mandate && options.targets[mandate.supervisorId];
  if (
    mandate?.state !== "active" ||
    Date.parse(mandate.expiresAt) <= Date.now() ||
    !mandate.grants.includes("reassign") ||
    profile?.target.kind !== "supervisor" ||
    canonicalDigest(profile) !== mandate.targetDigest
  )
    return [];
  const member = run.members.find((m) => m.workItemId === record.workItemId);
  if (
    !member?.assignmentId ||
    member.attemptId !== record.attemptId ||
    (member.dispatched && !member.ownerSettled)
  )
    return [];
  return (
    profile.target.mandate.workAssignments?.find(
      (entry) =>
        entry.owner === options.owner.route &&
        entry.workspaceId === run.workspaceId &&
        entry.assignmentId === member.assignmentId &&
        entry.workItemId === member.workItemId,
    )?.replacementActorIds ?? []
  );
}
function view(
  row: RunMandate | RunIncident,
  run: WorkRun,
  options: CoordinatorOptions,
) {
  const { history, ...fields } = row;
  return {
    ...fields,
    history: history.slice(-30),
    ...("grants" in row
      ? { allowedActions: row.state === "active" ? ["revoke"] : [] }
      : {
          replacementActorIds: replacements(run, options, row),
          allowedActions:
            row.state === "resolved"
              ? []
              : finished.has(run.state)
                ? ["resolve"]
                : ["intervene", "resolve"],
        }),
  };
}
export async function supervisionCommand(
  options: CoordinatorOptions,
  store: RunStore,
  action: Action,
  raw: unknown,
  disclose: (run: WorkRun) => Promise<unknown>,
  local: () => ReturnType<typeof openLocalWork>,
) {
  const input = supervisionActions[action].parse(raw);
  const mandates = action.startsWith("mandates.");
  if (!("operationKey" in input)) {
    const offset = Number(input.cursor ?? 0);
    if (!Number.isSafeInteger(offset) || offset < 0) conflict();
    const needle = input.query?.toLowerCase() ?? "";
    const rows = store
      .runs()
      .filter((r) => !input.runId || r.runId === input.runId)
      .flatMap((run) => {
        const values: (RunMandate | RunIncident)[] =
          (mandates ? run.mandates : run.incidents) ?? [];
        return [...values]
          .reverse()
          .filter(
            (row) =>
              (!input.workItemId ||
                ("workItemId" in row && row.workItemId === input.workItemId)) &&
              [row.name, row.state, row.id, row.runId].some((s) =>
                s.toLowerCase().includes(needle),
              ),
          )
          .map((row) => ({ row, run }));
      });
    const page = rows.slice(offset, offset + input.limit);
    for (const run of new Set(page.map((v) => v.run))) await disclose(run);
    const result = {
      items: page.map((r) => view(r.row, r.run, options)),
      nextCursor:
        offset + input.limit < rows.length
          ? String(offset + input.limit)
          : null,
    };
    await options.authorize("work.plan.inspect", {
      surface: action,
      page_digest: canonicalDigest(result),
      scope_digest: canonicalDigest(input),
    });
    return result;
  }
  const run =
    "runId" in input
      ? store.run(input.runId)
      : (store
          .runs()
          .find((r) =>
            (mandates ? r.mandates : r.incidents)?.some(
              (i) => i.id === input.id,
            ),
          ) ?? conflict());
  await disclose(run);
  const facts = {
    surface: action,
    scope_digest: canonicalDigest(input),
    run_id: run.runId,
    plan_digest: run.planDigest,
    run_revision: run.stopGeneration + 1,
  };
  const decisionId = await options.authorize("work.workspace.admin", facts);
  const record: Authorization = {
    operation: action,
    actor: options.principal,
    decisionId,
    reason: input.reason,
    at: new Date().toISOString(),
  };
  const active = currentMandate(run);
  const pause = async (reason: string) => {
    if (run.stopReason || finished.has(run.state))
      conflict("The run has already stopped.");
    await options.authorize("work.plan.pause", facts);
    if (run.state !== "paused") run.stopGeneration++;
    run.state = "paused";
    run.waitReason = reason;
  };
  let row: RunMandate | RunIncident;
  if ("runId" in input) {
    const profile =
      options.targets[input.supervisorId] ?? conflict("Unknown supervisor.");
    verifyScope(options, run, profile, input.grants);
    if (
      profile.target.kind !== "supervisor" ||
      !input.grants.includes("observe") ||
      active?.state === "active" ||
      active?.budgetState === "held" ||
      active?.budgetState === "reserving" ||
      (run.monitorId && !run.monitorStopped) ||
      run.stopReason ||
      finished.has(run.state) ||
      Date.parse(input.expiresAt) <= Date.now() ||
      Date.parse(input.expiresAt) >
        Math.min(
          Date.parse(run.expiresAt),
          profile.target.mandate.limits.deadline ?? Infinity,
        )
    )
      conflict(
        "Review the active mandate, observation grant and expiry first.",
      );
    await options.authorize("work.plan.start", {
      ...facts,
      target_kind: "supervisor",
      supervisor_digest: canonicalDigest(profile),
    });
    row = {
      id: randomUUID(),
      version: 1,
      runId: run.runId,
      state: "active",
      targetDigest: canonicalDigest(profile),
      supervisorId: input.supervisorId,
      name: input.name,
      expiresAt: input.expiresAt,
      grants: input.grants,
      history: [record],
    };
    run.mandates ??= [];
    run.mandates.push(row);
    delete run.monitorControl;
    delete run.monitorState;
    delete run.monitorId;
    delete run.monitorStopped;
  } else if (mandates) {
    if (
      !active ||
      active.id !== input.id ||
      active.version !== input.expectedVersion ||
      active.state !== "active"
    )
      conflict();
    row = active;
    await pause("supervision_revoked");
    active.state = "revoked";
    active.version++;
    active.history.push(record);
  } else {
    row = run.incidents?.find((i) => i.id === input.id) ?? conflict();
    if (row.version !== input.expectedVersion || row.state === "resolved")
      conflict();
    if ("intervention" in input) {
      if (run.stopReason || finished.has(run.state))
        conflict("The run has stopped.");
      const { intervention: op, replacementActorId } =
        supervisionActions["incidents.intervene"].parse(input);
      if (row.history.some((h) => h.operation === op))
        conflict("This intervention was already recorded.");
      if (
        active &&
        (active.state !== "active" ||
          Date.parse(active.expiresAt) <= Date.now() ||
          !active.grants.includes(op))
      )
        conflict("The mandate does not allow this intervention.");
      record.operation = op;
      if (op === "reassign") {
        const { workItemId } = row;
        const member = run.members.find((m) => m.workItemId === workItemId);
        if (
          run.state !== "paused" ||
          !member?.assignmentId ||
          !member.assignmentVersion ||
          !member.actorId ||
          !replacementActorId ||
          !replacements(run, options, row).includes(replacementActorId)
        )
          conflict(
            "Pause first, settle the prior attempt and select a reviewed replacement.",
          );
        const host = await local();
        try {
          if (
            !options.isActive() ||
            store.run(run.runId).version !== run.version
          )
            conflict();
          const receipt = await host.openWork().changeAssignment(
            {
              key: input.operationKey,
              change: {
                kind: "reassign",
                workItemId: member.workItemId,
                expectedVersion: member.version,
                assignmentId: member.assignmentId,
                expectedAssignmentVersion: member.assignmentVersion,
                fromActorId: member.actorId,
                toActorId: replacementActorId,
              },
              reason: input.reason,
            },
            () => {
              if (
                !options.isActive() ||
                store.run(run.runId).version !== run.version ||
                !replacements(run, options, row as RunIncident).includes(
                  replacementActorId,
                )
              )
                conflict("The replacement grant changed during review.");
            },
          );
          record.effectId = receipt.operationId;
        } finally {
          host.close();
        }
        row.state = "reassigned";
        run.waitReason = "fresh_assignment_review_required";
      } else if (op === "escalate") {
        await options.authorize("work.assistance.request", facts);
        row.state = "escalated";
        row.wake ??= "pending";
      } else {
        await pause(op === "pause" ? "incident_pause" : "review_requested");
        row.state = op === "pause" ? "paused" : "review_requested";
      }
    } else row.state = "resolved";
    row.version++;
    row.history.push(record);
  }
  if (!options.isActive()) conflict();
  const result = view(row, run, options);
  return store.commit(input.operationKey, () => {
    store.save(run, action);
    return result;
  });
}
