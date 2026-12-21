import { randomUUID } from "node:crypto";
import { canonicalDigest } from "@conductor/operations";
import type { z } from "zod";
import { assignmentRoles } from "./agent-tools.js";
import { CheckoutOwner, checkoutActions } from "./checkouts.js";
import { WorkError, type WorkExecutionReference } from "./contracts.js";
import { isFinal } from "./executions.js";
import type { WorkService } from "./index.js";
import { openLocalWork } from "./local.js";
import {
  attemptGetSchema,
  type CoordinatorOptions,
  type MemberExecution,
  type PlanItem,
  type PlanMember,
  type PlanRequest,
  planActions,
  planApproveSchema,
  planGetSchema,
  planPreviewSchema,
  planStartSchema,
  type RunBudget,
  runControlSchema,
  runGetSchema,
  runQuerySchema,
  type WorkRun,
  type WorkRunPlan,
} from "./plan-contracts.js";
import {
  capture,
  grantedDefinition,
  planDigest,
  preview,
  revalidate,
  scopedItems,
} from "./plans.js";
import { conflict, finished, type Occurrence, RunStore } from "./run-store.js";

import {
  currentMandate,
  expireSupervision,
  mandateAllowsDispatch,
  registerSupervision,
  supervisionActions,
  supervisionCommand,
  verifyScope,
} from "./supervision-commands.js";
export const coordinatorActions = {
  ...planActions,
  ...checkoutActions,
  ...supervisionActions,
};
type Pin = { runPlanId: string; planRevision: number; planDigest: string };
type Scope = Awaited<ReturnType<typeof openLocalWork>>;
type Action = keyof typeof coordinatorActions;
const settled = new Set(["completed", "failed", "cancelled"]);
const inFlight = new Set(["admitting", "executing"]);
const wait = (member: MemberExecution, reason: string) => {
  if (!inFlight.has(member.state) && member.state !== "review")
    member.state = "waiting";
  member.waitReason = reason;
};
function problem(error: unknown) {
  const code =
    error instanceof Error && "code" in error
      ? String(error.code)
      : "owner_unavailable";
  return /^[a-zA-Z_]{1,80}$/u.test(code) ? code : "owner_unavailable";
}
function reviewId(error: unknown) {
  if (
    problem(error) !== "policy_approval_required" ||
    !(error instanceof Error) ||
    !("decision" in error)
  )
    return;
  const id = (error.decision as { approval_id?: unknown } | undefined)
    ?.approval_id;
  return typeof id === "string" ? id : undefined;
}
function planRef(plan: Pin) {
  return {
    runPlanId: plan.runPlanId,
    planRevision: plan.planRevision,
    planDigest: plan.planDigest,
  };
}
function links(reference: WorkExecutionReference) {
  switch (reference.schema) {
    case "aixand.workflow-job-ref/v1":
      // Work submissions are scoped by Conductor. The Suite's native run
      // inspector addresses Runner jobs by their acknowledged external ID.
      return reference.jobId
        ? {
            workflow: `#/workflows/runs/${encodeURIComponent(reference.jobId)}`,
          }
        : {};
    case "conductor.work-delegation-ref/v1":
      return { chat: `#/chat/${encodeURIComponent(reference.conversationId)}` };
    case "conductor.work-monitor-ref/v1":
      return {
        supervisor: `#/chat/supervision/${encodeURIComponent(reference.monitorId)}`,
      };
  }
}
function currentMandateKey(run?: WorkRun) {
  if (!run) return undefined;
  const grant = currentMandate(run);
  return grant && !grant.automatic
    ? `work-monitor:${grant.id}`
    : `work-monitor:${run.runId}`;
}
function execution(
  plan: WorkRunPlan,
  member: PlanMember,
  runId: string,
  generation: number,
  released: boolean,
): MemberExecution {
  const requestKey = `work-plan:${canonicalDigest([plan.bindingId, runId, plan.planRevision, member.workItemId, generation])}`;
  return {
    ...member,
    state: "queued",
    requestKey,
    generation,
    released,
    planPin: planRef(plan),
  };
}
function createRun(
  plan: WorkRunPlan,
  startKey: string,
  decisionId: string,
  release?: string[],
  occurrence?: number,
): WorkRun {
  if (release?.some((id) => !plan.members.some((m) => m.workItemId === id)))
    conflict("Release only reviewed members.");
  const runId = randomUUID();
  const now = Date.now();
  const expiresAt = new Date(
    Math.min(
      Date.parse(plan.expiresAt),
      now + plan.limits.maxMinutes * 60_000,
      plan.schedule ? Date.parse(plan.schedule.expiresAt) : Infinity,
      plan.schedule ? now + plan.schedule.maxMinutes * 60_000 : Infinity,
    ),
  ).toISOString();
  if (Date.parse(expiresAt) <= now) conflict("The authorization expired.");
  return {
    bindingId: plan.bindingId,
    bindingRevision: plan.bindingRevision,
    workspaceId: plan.workspaceId,
    rootWorkItemId: plan.rootWorkItemId,
    conductorScope: plan.conductorScope,
    sentinelProjectId: plan.sentinelProjectId,
    repositoryId: plan.repositoryId,
    ...planRef(plan),
    runId,
    startKey,
    decisionId,
    requester: plan.requester,
    version: 0,
    mode: plan.mode,
    limits: plan.limits,
    startedAt: new Date(now).toISOString(),
    expiresAt,
    state: "running",
    stopGeneration: 0,
    history: [],
    occurrence,
    members: plan.members.map((member) =>
      execution(
        plan,
        member,
        runId,
        1,
        plan.mode !== "manual" || !!release?.includes(member.workItemId),
      ),
    ),
  };
}

export function aggregate(run: WorkRun) {
  const all = run.members.every((member) => settled.has(member.state));
  if (run.state === "paused" && !run.stopReason) return;
  if (
    all &&
    (!run.monitorId || run.monitorStopped) &&
    !["held", "reserving"].includes(currentMandate(run)?.budgetState ?? "")
  ) {
    const successes = run.members.filter(
      (member) => member.state === "completed",
    ).length;
    run.state =
      run.stopReason === "cancelled" || run.stopReason === "expired"
        ? run.stopReason
        : successes === run.members.length
          ? "completed"
          : successes
            ? "partial"
            : "failed";
    delete run.waitReason;
  } else if (run.stopReason) run.state = "stopping";
  else if (
    run.members.some(
      (member) => inFlight.has(member.state) && !member.waitReason,
    )
  ) {
    run.state = "running";
    delete run.waitReason;
  } else {
    run.state = "waiting";
    run.waitReason =
      run.members.find((member) => member.waitReason)?.waitReason ??
      (run.monitorId ? "supervision" : "capacity");
  }
}

function planView(plan: WorkRunPlan) {
  const { ownerRoute: _route, requester: _requester, ...visible } = plan;
  return {
    ...visible,
    allowedActions:
      plan.state === "ready"
        ? ["start"]
        : plan.state === "draft"
          ? ["preview"]
          : ["approve", "preview"],
  };
}
function memberView(member: MemberExecution) {
  // Earlier snapshots stored the submission key in the link. Repair only
  // existing navigation grants, including historical attempts, on read.
  return member.links &&
    member.reference?.schema === "aixand.workflow-job-ref/v1"
    ? { ...member, links: links(member.reference) }
    : member;
}
function runView(run: WorkRun, schedule?: Occurrence) {
  const {
    requester: _requester,
    incidents: _incidents,
    mandates: _mandates,
    ...visible
  } = run;
  const allowedActions = finished.has(run.state)
    ? ["reconcile"]
    : run.stopReason
      ? ["reconcile"]
      : run.state === "paused"
        ? ["resume", "cancel", "reconcile"]
        : [
            "pause",
            "cancel",
            "reconcile",
            ...(run.mode === "manual" ? ["resume"] : []),
          ];
  if (
    run.members.some(
      (m) => m.state === "failed" && m.generation <= run.limits.maxRetries,
    ) &&
    !run.stopReason &&
    run.state !== "paused" &&
    mandateAllowsDispatch(run) &&
    (!run.scheduleId ||
      (schedule?.state === "active" && schedule.lastRunId === run.runId))
  )
    allowedActions.push("retry");
  if (
    finished.has(run.state) &&
    schedule?.lastRunId === run.runId &&
    ["active", "paused"].includes(schedule.state)
  )
    allowedActions.push(
      schedule.state === "paused" ? "resume" : "pause",
      "cancel",
    );
  const members = [...run.members, ...run.history];
  const owners = [...members, ...(run.mandates ?? [])].filter(
    (row) =>
      row.budgetState !== "released" &&
      (row.budgetState ||
        ("reference" in row && row.reference) ||
        ("monitorId" in row && row.monitorId)),
  );
  const held =
    owners.filter(
      (row) => row.budgetState === "held" || row.budgetState === "reserving",
    ).length + members.reduce((sum, m) => sum + (m.testHolds ?? 0), 0);
  const unknown = owners.filter(
    (row) => row.costMicros === undefined || row.tokens === undefined,
  ).length;
  const usage = {
    held,
    unknown,
    costMicros:
      held || owners.some((row) => row.costMicros === undefined)
        ? null
        : owners.reduce((sum, row) => sum + (row.costMicros ?? 0), 0) +
          members.reduce((sum, m) => sum + (m.testCostMicros ?? 0), 0),
    tokens: owners.some((row) => row.tokens === undefined)
      ? null
      : owners.reduce((sum, row) => sum + (row.tokens ?? 0), 0),
  };
  return {
    ...visible,
    members: run.members.map(memberView),
    history: run.history.map(memberView),
    allowedActions,
    schedule,
    usage,
  };
}

export class WorkCoordinator {
  private readonly store: RunStore;
  private checkoutOwner?: CheckoutOwner;
  private ticking = false;
  private closed = false;
  constructor(private readonly options: CoordinatorOptions) {
    if (options.owner.workspaceId !== options.binding.workspaceId)
      conflict("The configured workspace does not match the current binding.");
    this.store = new RunStore(options);
  }
  close() {
    this.closed = true;
    if (!this.ticking) this.dispose();
  }
  private dispose() {
    this.store.close();
    this.checkoutOwner?.close();
  }
  private get checkouts() {
    this.checkoutOwner ??= new CheckoutOwner(this.options);
    return this.checkoutOwner;
  }
  private active() {
    if (this.closed || !this.options.isActive())
      throw new WorkError(
        "revoked",
        "This project binding is no longer active.",
      );
  }
  private checkEffect(run: WorkRun, member: MemberExecution, cleanup = false) {
    this.active();
    const live = this.store.run(run.runId);
    const current = live.members.find(
      (row) => row.requestKey === member.requestKey,
    );
    if (
      !current ||
      current.generation !== member.generation ||
      current.attemptId !== member.attemptId ||
      live.stopGeneration !== run.stopGeneration ||
      (cleanup
        ? !current.ownerSettled || current.state !== "completed"
        : live.stopReason ||
          !["running", "waiting"].includes(live.state) ||
          !mandateAllowsDispatch(live) ||
          settled.has(current.state) ||
          Date.parse(this.pin(current.planPin ?? live, false).expiresAt) <=
            Date.now())
    )
      conflict("This attempt no longer has authority for that operation.");
  }
  private view(run: WorkRun) {
    return runView(
      run,
      run.scheduleId
        ? this.store.schedules().find((s) => s.runPlanId === run.scheduleId)
        : undefined,
    );
  }
  private async permit(
    action: string,
    input: unknown,
    plan?: WorkRunPlan,
    run?: WorkRun,
    member?: MemberExecution,
  ) {
    this.active();
    const decision = await this.options.authorize(`work.plan.${action}`, {
      action,
      scope_digest: canonicalDigest(input),
      binding_id: this.options.binding.bindingId,
      binding_revision: this.options.binding.bindingRevision,
      ...(plan && {
        plan_digest: plan.planDigest,
        plan_revision: plan.planRevision,
        run_plan_id: plan.runPlanId,
        member_count: plan.members.length,
      }),
      ...(run && { run_id: run.runId, run_revision: run.stopGeneration + 1 }),
      ...(member && {
        work_item_id: member.workItemId,
        definition_revision: member.definitionRevision,
        expected_version: member.version,
        target_kind: member.targetKind,
        request_key: member.requestKey,
      }),
    });
    this.active();
    return decision;
  }
  private async disclose<T>(value: T, rows?: Map<string, PlanItem>) {
    const current = rows ?? (await scopedItems(this.options));
    const visible = (input: unknown) => {
      if (!input || typeof input !== "object") return;
      const record = input as Record<string, unknown>;
      if (
        typeof record.workItemId === "string" &&
        !current.has(record.workItemId)
      )
        throw new WorkError(
          "not_found",
          "This Work record is no longer available.",
        );
      if (
        Array.isArray(record.prerequisites) &&
        record.prerequisites.some((id) => !current.has(id))
      )
        throw new WorkError("not_found", "A dependency became unavailable.");
      for (const key of ["members", "history", "items", "excluded"])
        if (Array.isArray(record[key])) record[key].forEach(visible);
      for (const key of ["definition", "currentDefinition"])
        if (record[key]) visible(record[key]);
    };
    visible(value);
    await this.permit("inspect", { page_digest: canonicalDigest(value) });
    return value;
  }
  private pin(ref: Pin, latest = true) {
    const plan = this.store.plan(
      ref.runPlanId,
      latest ? undefined : ref.planRevision,
    );
    if (
      plan.planDigest !== ref.planDigest ||
      plan.planRevision !== ref.planRevision ||
      planDigest(plan) !== plan.planDigest ||
      plan.ownerRoute !== this.options.owner.route ||
      plan.bindingRevision !== this.options.binding.bindingRevision ||
      plan.requester !== this.options.principal
    )
      conflict();
    return plan;
  }
  private async expansion(plan: WorkRunPlan) {
    const prior =
      plan.planRevision > 1
        ? this.store.plan(plan.runPlanId, plan.planRevision - 1)
        : undefined;
    const members = new Map(prior?.members.map((m) => [m.workItemId, m]));
    const added = plan.members.filter((m) => {
      const old = members.get(m.workItemId);
      return (
        m.origin === "discovered" ||
        (!!prior &&
          (!old ||
            old.targetDigest !== m.targetDigest ||
            old.definitionRevision !== m.definitionRevision ||
            old.assignmentId !== m.assignmentId))
      );
    });
    if (!added.length) return;
    const oldDigest = prior?.planDigest ?? canonicalDigest([]);
    await this.options.authorize("work.scope.expand", {
      old_plan_digest: oldDigest,
      new_plan_digest: plan.planDigest,
      plan_digest: plan.planDigest,
      run_plan_id: plan.runPlanId,
      plan_revision: plan.planRevision,
      member_count: plan.members.length,
      expansion_count: added.length,
      scope_digest: canonicalDigest([oldDigest, plan.planDigest, added]),
      ...(added.length === 1 && {
        work_item_id: added[0]?.workItemId ?? conflict(),
      }),
    });
    this.active();
  }
  private async validate(plan: WorkRunPlan) {
    if (
      Date.parse(plan.expiresAt) <= Date.now() ||
      plan.diagnostics.length ||
      !plan.members.length
    )
      conflict("Refresh the expired or incomplete plan.");
    if (
      plan.supervisorId &&
      canonicalDigest(this.options.targets[plan.supervisorId] ?? null) !==
        plan.supervisorDigest
    )
      conflict("The supervisor mandate changed.");
    const current = await scopedItems(this.options);
    const pin = plan.members.some((m) => m.repositoryId)
      ? await this.checkouts.pin()
      : undefined;
    for (const member of plan.members) {
      if (
        member.repositoryId &&
        (pin?.repositoryDigest !== member.repositoryDigest ||
          pin?.baseCommit !== member.baseCommit)
      )
        conflict("The reviewed repository or target head changed.");
      await revalidate(
        this.options,
        member,
        current.get(member.workItemId),
        false,
      );
    }
  }
  private preview(input: PlanRequest, omit?: Set<string>) {
    // A required approval must recover the same generated plan ID and exact
    // expiry. Recapture live owner records so changed scope gets a new digest.
    const identity = this.store.previewIdentity(
      input.operationKey,
      input.limits.maxMinutes,
    );
    return preview(
      this.options,
      {
        ...input,
        runPlanId: input.runPlanId ?? identity.id,
        expiresAt:
          input.expiresAt ?? input.schedule?.expiresAt ?? identity.expires,
      },
      () => this.checkouts.pin(),
      omit,
    );
  }
  private async read(action: Action, raw: unknown): Promise<unknown> {
    if (action === "plans.get") {
      const request = planGetSchema.parse(raw);
      return this.disclose(
        planView(this.store.plan(request.runPlanId, request.planRevision)),
      );
    }
    if (action === "runs.get") {
      const request = runGetSchema.parse(raw);
      const run = this.store.run(request.runId);
      return this.disclose({
        ...this.view(run),
        ...(request.after !== undefined && {
          changes: this.store.changes(run.runId, request.after),
        }),
      });
    }
    if (action === "plans.query" || action === "runs.query") {
      const { cursor, limit, workItemId } = runQuerySchema.parse(raw);
      const current = await scopedItems(this.options);
      const records = (
        action === "plans.query"
          ? this.store.plans().map(planView)
          : this.store.runs().map((run) => this.view(run))
      ).filter(
        (record) =>
          record.members.every(
            (m) =>
              current.has(m.workItemId) &&
              m.prerequisites.every((id) => current.has(id)),
          ) &&
          (!workItemId ||
            record.members.some((m) => m.workItemId === workItemId)),
      );
      const signature = canonicalDigest([
        action,
        this.store.identity,
        workItemId ?? null,
        records.map((r) => ("runId" in r ? r.runId : r.planDigest)),
      ]);
      const offset = cursor ? Number(cursor.split(".")[1]) : 0;
      if (
        cursor &&
        (`${signature}.${offset}` !== cursor ||
          !Number.isSafeInteger(offset) ||
          offset < 0)
      )
        conflict("Refresh the changed result list.");
      return this.disclose(
        {
          items: records.slice(offset, offset + limit),
          nextCursor:
            offset + limit < records.length
              ? `${signature}.${offset + limit}`
              : null,
        },
        current,
      );
    }
    if (action === "attempts.get") {
      const { runId, attemptId } = attemptGetSchema.parse(raw);
      const run = this.store.run(runId);
      const member = this.member(runId, attemptId);
      const plan = this.pin(member.planPin ?? run, false);
      const frozen =
        plan.members.find((row) => row.workItemId === member.workItemId) ??
        conflict();
      const rows = await scopedItems(this.options);
      const row = rows.get(member.workItemId);
      if (!row) throw new WorkError("not_found", "This task is unavailable.");
      await this.disclose(member, rows);
      const context = await capture(this.options, row);
      const allowedActions = [
        "inspect",
        ...(member.checkout && member.checkout.state !== "released"
          ? [
              "files",
              "changes",
              "test-profiles",
              "test-receipts",
              ...(member.integration ? ["integration-preview"] : []),
            ]
          : []),
      ];
      const currentDefinition = grantedDefinition(
        context,
        frozen.definition?.exclusions ?? [],
        frozen.definition?.references ?? [],
      );
      return this.disclose(
        {
          ...memberView(member),
          runId,
          definition: frozen.definition,
          currentDefinition,
          limits: run.limits,
          expiresAt: run.expiresAt,
          allowedActions,
        },
        rows,
      );
    }
    throw new WorkError("invalid", "Unsupported Work command.");
  }
  private member(runId: string, attemptId: string) {
    const run = this.store.run(runId);
    const member = [...run.members, ...run.history].find(
      (m) => m.attemptId === attemptId,
    );
    if (!member)
      throw new WorkError("not_found", "The requested attempt is unavailable.");
    return member;
  }
  async receipt(operationKey: string): Promise<unknown | null> {
    this.active();
    const receipt = this.store.receipt(operationKey);
    if (!receipt) return null;
    if (Object.hasOwn(supervisionActions, receipt.action)) {
      const row = receipt.body as { runId: string };
      await this.disclose(this.store.run(row.runId));
    }
    if (receipt.action.startsWith("attempts.")) {
      if (!receipt.runId || !receipt.attemptId) conflict();
      await this.disclose(this.member(receipt.runId, receipt.attemptId));
      await this.options.authorize("work.change.inspect", {
        page_digest: canonicalDigest(receipt.body),
        attempt_id: receipt.attemptId,
      });
    }
    return this.disclose(receipt.body);
  }
  async execute(name: string, raw: unknown): Promise<unknown> {
    this.active();
    if (!Object.hasOwn(coordinatorActions, name))
      throw new WorkError("invalid", "Unsupported Work command.");
    const action = name as Action;
    const request = coordinatorActions[action].parse(raw);
    const { operationKey, bindingRevision } = request as {
      operationKey?: string;
      bindingRevision?: number;
    };
    if (
      bindingRevision !== undefined &&
      bindingRevision !== this.options.binding.bindingRevision
    )
      conflict("Refresh the project binding.");
    if (operationKey) {
      const replay = this.store.begin(operationKey, action, request);
      if (replay !== null) return this.receipt(operationKey);
    }
    if (Object.hasOwn(supervisionActions, action)) {
      return supervisionCommand(
        this.options,
        this.store,
        action as keyof typeof supervisionActions,
        request,
        (run) => this.disclose(run),
        () => this.local(),
      );
    }
    if (Object.hasOwn(checkoutActions, action)) {
      const { runId, attemptId } = attemptGetSchema.loose().parse(request);
      const source = this.store.run(runId);
      const member = await this.disclose(this.member(runId, attemptId));
      const response = await this.checkouts.execute(
        action as keyof typeof checkoutActions,
        request,
        member,
        () =>
          this.checkEffect(
            source,
            member,
            action === "attempts.cleanup" ||
              (!operationKey && member.state === "completed"),
          ),
      );
      if (!operationKey) return response;
      return this.store.commit(operationKey, () => {
        const run = this.store.run(runId);
        const current = run.members.find((m) => m.attemptId === attemptId);
        if (current) {
          if (action === "attempts.cleanup" && current.checkout)
            current.checkout.state = "released";
          if (
            ["attempts.save", "attempts.commit", "attempts.test"].includes(
              action,
            )
          ) {
            if (current.acceptanceId)
              current.verificationDigest = current.acceptanceId;
            delete current.verification;
            delete current.acceptanceId;
            delete current.integratedCommit;
          }
          if (
            action === "attempts.integrate" &&
            response &&
            "integratedCommit" in response &&
            typeof response.integratedCommit === "string"
          )
            current.integratedCommit = response.integratedCommit;
          delete current.retryAfter;
          this.store.save(run, action);
        }
        return response;
      });
    }
    if (!operationKey) return this.read(action, request);
    if (action === "plans.preview") {
      const input = planPreviewSchema.parse(request);
      await this.permit("preview", input);
      if (
        input.runPlanId &&
        this.store.plan(input.runPlanId).planRevision !== input.planRevision
      )
        conflict();
      const plan = await this.preview(input);
      plan.decisionId = await this.permit("preview", input, plan);
      return this.store.commit(operationKey, () =>
        planView(this.store.addPlan(plan)),
      );
    }
    if (action === "plans.approve" || action === "plans.start") {
      const input =
        action === "plans.approve"
          ? planApproveSchema.parse(request)
          : planStartSchema.parse(request);
      const plan = this.pin(input);
      await this.validate(plan);
      await this.expansion(plan);
      const decision = await this.permit(
        action === "plans.approve" ? "approve" : "start",
        input,
        plan,
      );
      if (Date.parse(plan.expiresAt) <= Date.now())
        conflict("Refresh the expired plan.");
      if (action === "plans.approve") {
        plan.state = "ready";
        plan.decisionId = decision;
        return this.store.commit(operationKey, () =>
          planView(this.store.approve(plan)),
        );
      }
      if (plan.state !== "ready" || !plan.decisionId)
        conflict("Approve the exact plan before starting.");
      const { release } = planStartSchema.parse(request);
      const run = createRun(
        plan,
        operationKey,
        decision,
        release,
        plan.schedule ? 1 : undefined,
      );
      registerSupervision(
        plan,
        run,
        plan.supervisorId ? this.options.targets[plan.supervisorId] : undefined,
      );
      return this.store.commit(operationKey, () => {
        this.pin(input);
        if (
          this.store
            .runs()
            .some((existing) => existing.planDigest === plan.planDigest)
        )
          conflict(
            "This plan revision already has a run. Reopen it or approve another revision.",
          );
        if (plan.schedule) {
          run.scheduleId = plan.runPlanId;
          this.store.schedule({
            runPlanId: plan.runPlanId,
            planRevision: plan.planRevision,
            occurrence: 1,
            due: Date.now() + plan.schedule.cadenceMinutes * 60_000,
            items: plan.members.length,
            retries: 0,
            failures: 0,
            lastRunId: run.runId,
            state: "active",
          });
        }
        return this.view(this.store.save(run, "start"));
      });
    }
    return this.control(action, runControlSchema.parse(request));
  }
  private async control(
    action: Action,
    request: z.output<typeof runControlSchema>,
  ) {
    const run = this.store.run(request.runId);
    if (run.version !== request.expectedVersion) conflict();
    const plan = this.pin(run, false);
    const command = action.slice("runs.".length);
    await this.disclose(run);
    // Resume can recapture a large plan. Authorize the release after the
    // owner checks so revoked write access cannot survive the validation.
    const decision =
      command === "resume"
        ? undefined
        : await this.permit(command, request, plan, run);
    if (command === "reconcile") {
      // A reconciliation request never drains the candidate queue.
      if (!this.ticking && this.store.acquire())
        await this.observe(run, plan, false);
      return this.store.commit(request.operationKey, () =>
        this.view(this.store.run(request.runId)),
      );
    }
    const schedule = this.store
      .schedules()
      .find((s) => s.lastRunId === run.runId);
    if (
      run.stopReason ||
      (schedule && !["active", "paused"].includes(schedule.state)) ||
      (run.scheduleId && !schedule)
    )
      conflict("This run or schedule has stopped.");
    if (finished.has(run.state) && command !== "retry" && !schedule)
      conflict("The run is already settled.");
    if (command === "retry") {
      const member = run.members.find(
        (m) => m.workItemId === request.workItemId,
      );
      if (
        run.state === "paused" ||
        schedule?.state === "paused" ||
        !mandateAllowsDispatch(run) ||
        member?.state !== "failed" ||
        !member.ownerSettled ||
        run.stopReason ||
        member.generation > run.limits.maxRetries ||
        Date.parse(run.expiresAt) <= Date.now()
      )
        conflict(
          "A retry requires a settled failed attempt and remaining authority.",
        );
      const next = this.pin(
        planApproveSchema.parse({
          operationKey: request.operationKey,
          bindingRevision: request.bindingRevision,
          runPlanId: request.runPlanId,
          planRevision: request.planRevision,
          planDigest: request.planDigest,
        }),
      );
      const replacement = next.members[0];
      if (
        next.state !== "ready" ||
        next.members.length !== 1 ||
        !replacement ||
        replacement.workItemId !== member.workItemId ||
        replacement.version <= member.version
      )
        conflict(
          "Approve a single newer rework or reopened version before retrying.",
        );
      await this.validate(next);
      await this.expansion(next);
      await this.permit("retry", request, next, run, member);
      if (Date.parse(next.expiresAt) <= Date.now())
        conflict("Refresh the expired retry plan.");
      if (schedule) {
        if (schedule.retries >= (plan.schedule?.maxRetries ?? 0))
          conflict("The schedule retry limit is exhausted.");
        schedule.retries++;
      }
      run.history.push(member);
      run.members[run.members.indexOf(member)] = execution(
        next,
        replacement,
        run.runId,
        member.generation + 1,
        true,
      );
      run.state = "running";
    } else if (command === "pause" || command === "cancel") {
      if (!finished.has(run.state)) {
        run.stopGeneration++;
        run.state = command === "pause" ? "paused" : "stopping";
        if (command === "cancel") run.stopReason = "cancelled";
      }
      if (schedule)
        schedule.state = command === "cancel" ? "cancelled" : "paused";
    } else if (command === "resume") {
      const mandate = currentMandate(run);
      if (
        mandate &&
        (mandate.state !== "active" ||
          Date.parse(mandate.expiresAt) <= Date.now())
      )
        conflict("Approve a replacement mandate before resuming.");
      if (run.stopReason || Date.parse(run.expiresAt) <= Date.now())
        conflict("A stopped or expired run cannot resume.");
      if (
        run.state !== "paused" &&
        run.mode !== "manual" &&
        schedule?.state !== "paused"
      )
        conflict("This run is not paused.");
      if (
        request.release?.some(
          (id) => !run.members.some((m) => m.workItemId === id),
        )
      )
        conflict("Release only reviewed members.");
      if (!finished.has(run.state)) {
        const current = await scopedItems(this.options);
        for (const member of run.members) {
          if (
            member.control?.action === "pause" &&
            member.control.state === "pending" &&
            !member.ownerSettled
          )
            conflict("Reconcile the outstanding owner hold before resuming.");
          if (!settled.has(member.state) && !member.ownerSettled)
            await revalidate(
              this.options,
              member,
              current.get(member.workItemId),
              false,
            );
          if (request.release?.includes(member.workItemId))
            member.released = true;
          delete member.retryAfter;
        }
        run.state = "running";
        delete run.reviewId;
      }
      if (schedule?.state === "paused") schedule.state = "active";
    } else throw new WorkError("invalid", "Unknown run control.");
    run.decisionId =
      decision ?? (await this.permit(command, request, plan, run));
    this.active();
    if (command === "resume" || command === "retry") {
      const mandate = currentMandate(run);
      if (
        Date.parse(run.expiresAt) <= Date.now() ||
        (mandate && Date.parse(mandate.expiresAt) <= Date.now())
      )
        conflict("The run or its mandate expired during validation.");
    }
    return this.store.commit(request.operationKey, () => {
      if (schedule) this.store.schedule(schedule);
      return this.view(this.store.save(run, command));
    });
  }
  private async local(member?: MemberExecution, run?: WorkRun): Promise<Scope> {
    const workspace = member?.checkout
      ? await this.checkouts.workspace(member)
      : undefined;
    return openLocalWork(this.options.owner, {
      scope: this.options.binding.conductorScope,
      supervisionKey: member?.requestKey ?? currentMandateKey(run),
      directory: this.options.directory,
      workspace:
        workspace ??
        this.options.workspace ??
        this.options.repository?.directory,
      focus: member
        ? {
            metered: !!(member.forecastTokens || member.forecastMicros),
            role: member.workerRole ?? member.targetKind,
            allowedPaths: member.allowedPaths ?? [],
            checks: member.testProfiles ?? [],
            exclusions: member.definition?.exclusions ?? [],
            references:
              this.options.targets[member.targetId]?.worker?.references ?? [],
            tools: member.availableTools ?? [],
            expiresAt: run?.expiresAt,
            maxTokens: run?.limits.maxMemberTokens ?? run?.limits.maxTokens,
            maxCostMicros:
              run?.limits.maxMemberCostMicros ?? run?.limits.maxCostMicros,
          }
        : undefined,
      assignmentRoles: member
        ? assignmentRoles(this.options.targets[member.targetId])
        : undefined,
    });
  }
  private async budget(
    action: "reserve" | "check" | "settle" | "release",
    run: WorkRun,
    member: MemberExecution,
  ) {
    const plan = this.store.plan(run.runPlanId, run.planRevision);
    if (!this.options.budget) {
      if (
        run.limits.maxCostMicros ||
        run.limits.maxTokens ||
        run.limits.maxMemberTokens ||
        run.limits.maxMemberCostMicros ||
        plan.schedule
      )
        throw new WorkError(
          "budget_unavailable",
          "A required usage owner is unavailable.",
        );
      return;
    }
    const input: RunBudget & { reference?: WorkExecutionReference } = {
      runId: run.runId,
      runPlanId: run.scheduleId ?? run.runPlanId,
      planDigest: member.planPin?.planDigest ?? run.planDigest,
      workItemId: member.workItemId,
      requestKey: member.requestKey,
      generation: member.generation,
      limits: run.limits,
      schedule: plan.schedule,
      reference: member.reference,
      targetId: member.targetId,
      forecastMicros: member.forecastMicros,
      forecastTokens: member.forecastTokens,
      receiptId: member.budgetReceipt,
    };
    if (member.budgetState === "reserving") {
      const recovered = await this.options.recoverBudget?.(input);
      if (!recovered || recovered.state === "settled")
        conflict("Reconcile the original admission receipt first.");
      if (recovered.state === "absent") {
        delete member.budgetState;
        if (action === "release") return;
      } else {
        member.budgetReceipt = input.receiptId = recovered.receiptId;
        member.budgetState = recovered.state;
        if (recovered.state === "released") {
          if (action === "release") return;
          conflict("The admission was released.");
        }
        if (action === "reserve") return;
      }
    }
    if (action === "reserve") {
      this.checkEffect(run, member);
      member.budgetState = "reserving";
      this.store.save(run, "admission_intent", true);
    }
    const receipt = await this.options.budget(action, input);
    member.budgetReceipt = receipt.receiptId;
    member.budgetState =
      action === "settle"
        ? "settled"
        : action === "release"
          ? "released"
          : "held";
    if (receipt.costMicros !== undefined)
      member.costMicros = receipt.costMicros;
    if (receipt.tokens !== undefined) member.tokens = receipt.tokens;
  }
  private async notify(
    run: WorkRun,
    member: MemberExecution,
    terminal = false,
    ownerOperationId?: string,
  ) {
    if (!member.attemptId || !this.options.onAttempt) return;
    await this.options.onAttempt({
      terminal,
      ownerOperationId,
      mode: run.mode,
      targetDigest: member.targetDigest,
      toolManifest: member.toolManifest,
      active: () => {
        if (this.closed || !this.options.isActive()) return false;
        const current = this.store.run(run.runId);
        return (
          mandateAllowsDispatch(current) &&
          !current.stopReason &&
          ["running", "waiting"].includes(current.state) &&
          current.members.some(
            (m) => m.attemptId === member.attemptId && !m.ownerSettled,
          )
        );
      },
      expectedVersion: member.version,
      runId: run.runId,
      attemptId: member.attemptId,
      requestKey: member.requestKey,
      workItemId: member.workItemId,
      definitionRevision: member.definitionRevision,
      assignmentId: member.assignmentId,
      assignmentVersion: member.assignmentVersion,
      actorId: member.actorId,
      expiresAt: run.expiresAt,
      targetId: member.targetId,
      reference: member.reference,
    });
  }
  private async guard(
    run: WorkRun,
    member: MemberExecution,
    plan: WorkRunPlan,
  ) {
    if (
      !this.store.canDispatch(run, member) ||
      Date.parse(plan.expiresAt) <= Date.now()
    )
      conflict("The approved dispatch authority expired or changed.");
    const rows = await scopedItems(this.options);
    await revalidate(this.options, member, rows.get(member.workItemId), true);
    if (member.checkout) {
      await this.checkouts.workspace(member);
      if (
        (await this.checkouts.pin()).baseCommit !== member.checkout.baseCommit
      )
        conflict("The target revision changed during handoff.");
    }
    member.decisionId = await this.permit(
      "start",
      member.requestKey,
      plan,
      run,
      member,
    );
    await this.budget("check", run, member);
    if (!this.store.canDispatch(run, member))
      conflict("Dispatch stopped before the owner accepted the request.");
  }
  private async launch(run: WorkRun, member: MemberExecution) {
    const plan = this.pin(member.planPin ?? run, false);
    const profile = this.options.targets[member.targetId];
    if (!profile || canonicalDigest(profile) !== member.targetDigest)
      conflict();
    const target = structuredClone(profile.target);
    const deadline = Math.min(
      Date.parse(run.expiresAt),
      Date.parse(plan.expiresAt),
    );
    if (!this.store.canDispatch(run, member) || Date.now() >= deadline)
      conflict();
    member.decisionId = await this.permit(
      "start",
      member.requestKey,
      plan,
      run,
      member,
    );
    if (!member.budgetReceipt) {
      await this.budget("reserve", run, member);
      this.store.save(run, "admission", true);
    }
    if (member.repositoryId && member.baseCommit) {
      const base = member.checkout?.baseCommit ?? member.baseCommit;
      const prerequisiteHeads = run.members
        .filter(
          (m) =>
            member.prerequisites.includes(m.workItemId) && m.integratedCommit,
        )
        .map((m) => m.integratedCommit);
      const current = await this.checkouts.pin();
      if (
        base !== current.baseCommit &&
        (profile.basePolicy !== "integrated" ||
          !prerequisiteHeads.includes(current.baseCommit))
      )
        conflict("A moved target needs a new reviewed base.");
      const { checkout, directory } = await this.checkouts.prepare(
        run.runId,
        member,
        current.baseCommit,
        {
          lane: "test",
          workItemId: member.workItemId,
          runId: run.runId,
          runPlanId: run.scheduleId ?? run.runPlanId,
          planDigest: plan.planDigest,
          requestKey: member.requestKey,
          generation: member.generation,
          targetId: member.targetId,
          limits: run.limits,
          schedule: plan.schedule,
        },
        () => {
          this.active();
          if (!this.store.canDispatch(run, member) || Date.now() >= deadline)
            conflict();
        },
      );
      member.checkout = checkout;
      if (target.kind === "workflow") {
        if (!profile.workflowWorkspaceInput)
          conflict("Missing enrolled workspace input.");
        target.inputs[profile.workflowWorkspaceInput] = directory;
      }
      this.store.save(run, "checkout", true);
    }
    const local = await this.local(member, run);
    try {
      const work = local.openWork();
      const route = work.executionBinding(target);
      if (member.nativeRoute && member.nativeRoute !== route)
        conflict("The execution owner changed.");
      member.nativeRoute = route;
      await this.guard(run, member, plan);
      const attempt = await work.run(
        {
          key: member.requestKey,
          workspaceId: run.workspaceId,
          workItemId: member.workItemId,
          expectedVersion: member.version,
          assignment:
            member.assignmentId && member.assignmentVersion
              ? {
                  id: member.assignmentId,
                  expectedVersion: member.assignmentVersion,
                }
              : undefined,
          target,
        },
        {
          deadline,
          canDispatch: () =>
            this.options.isActive() && this.store.canDispatch(run, member),
          checkBudgetBeforeHandoff: async (ownerOperationId) => {
            await this.guard(run, member, plan);
            if (ownerOperationId)
              await this.notify(run, member, false, ownerOperationId);
          },
          onReserved: async (attemptId) => {
            member.attemptId = attemptId;
            member.dispatched = true;
            this.store.save(run, "handoff", true);
            await this.notify(run, member);
          },
        },
      );
      member.attemptId = attempt.id;
      if (attempt.reference) {
        member.reference = attempt.reference;
        member.links = links(attempt.reference);
        member.state = "executing";
        await this.notify(run, member);
      } else wait(member, "reconciliation");
      this.store.save(run, "submitted", true);
    } finally {
      local.close();
    }
  }
  private async intervene(
    run: WorkRun,
    member: MemberExecution,
    work: WorkService,
  ) {
    const action = run.stopReason
      ? "cancel"
      : run.state === "paused"
        ? "pause"
        : (member.control?.action === "pause" &&
              member.control.state === "recorded") ||
            (member.control?.action === "resume" &&
              member.control.state === "pending")
          ? "resume"
          : undefined;
    if (!action || !member.reference) return;
    const key = `work-control:${canonicalDigest([member.requestKey, run.stopGeneration, action])}`;
    if (member.control?.key === key && member.control.state !== "pending")
      return;
    if (action === "resume") {
      await this.budget("check", run, member);
      if (Date.now() >= Date.parse(run.expiresAt)) conflict();
    }
    member.control = { key, action, state: "pending" };
    this.store.save(run, "control_intent", true);
    const receipt = await work.controlPlannedExecution(
      member.requestKey,
      action,
      key,
      () => {
        this.active();
        if (
          !this.store.fenced() ||
          this.store.run(run.runId).stopGeneration !== run.stopGeneration
        )
          conflict();
        if (action === "resume") this.checkEffect(run, member);
      },
      () =>
        this.permit(
          "resume",
          { key, reference: member.reference },
          this.pin(member.planPin ?? run, false),
          run,
          member,
        ),
    );
    if (receipt) member.control.state = receipt.state;
    this.store.save(run, "control_receipt", true);
  }
  private async closeout(
    run: WorkRun,
    member: MemberExecution,
    work: WorkService,
  ) {
    this.checkEffect(run, member);
    if (member.workerRole && member.workerRole !== "worker") {
      // A planner proposal, review or supervisor checkpoint cannot replace the task result.
      member.state = "completed";
      member.executionState = "handoff_recorded";
      delete member.waitReason;
      return;
    }
    const key = member.requestKey;
    const guard = () => {
      this.checkEffect(run, member);
      if (
        !this.store.fenced() ||
        this.store.run(run.runId).version !== run.version
      )
        conflict("Reconcile changed attempt evidence.");
    };
    const view = await work.sync({ key }, guard);
    if (view?.writeback?.state !== "recorded") {
      wait(member, "result_writeback");
      return;
    }
    member.resultId = view.writeback.receipt.resultId;
    if (!member.progressId) {
      const lifecycle = await this.options.owner.lifecycle(member.workItemId);
      this.checkEffect(run, member);
      const report = await work.syncProgress(
        {
          key,
          expectedVersion: lifecycle.version,
          reportKey: `work-progress:${member.attemptId}`,
          percent: 100,
        },
        guard,
      );
      if (report?.writeback.state === "recorded")
        member.progressId = report.writeback.receipt.operationId;
      else {
        wait(member, "progress_writeback");
        return;
      }
    }
    if (member.checkout) {
      const evidence = await this.checkouts.evidence(member);
      if (!evidence) conflict("The checkout evidence cannot be verified.");
      member.checkout = evidence.checkout;
      member.testCostMicros = evidence.testCostMicros;
      member.testReceiptIds = evidence.testReceiptIds;
      member.testHolds = evidence.testHolds;
      member.changedPaths = evidence.changedPaths;
      member.integratedCommit = evidence.integratedCommit;
      const digest = canonicalDigest([
        evidence.changeDigest,
        evidence.artifacts,
      ]);
      if (member.evidenceDigest !== digest) {
        if (member.evidenceDigest && member.acceptanceId)
          member.verificationDigest = member.acceptanceId;
        member.evidenceDigest = digest;
        delete member.evidenceIds;
      }
      // Persist one evidence operation per observation. A later rerun must
      // neither erase a failed candidate nor register a second copy of it.
      member.testEvidence ??= {};
      for (const artifact of evidence.artifacts) {
        if (member.testEvidence[artifact.id]) continue;
        if (!this.options.evidence || !member.attemptId) {
          wait(member, "evidence_unavailable");
          return;
        }
        this.checkEffect(run, member);
        const response = await this.options.evidence(
          {
            operationKey: `work-evidence:${canonicalDigest([key, artifact])}`,
            workItemId: member.workItemId,
            resultId: member.resultId,
            attemptId: member.attemptId,
            definitionRevision: member.definitionRevision,
            criteria: member.criteria.map(({ id, revision }) => ({
              id,
              revision,
            })),
            artifacts: [artifact],
          },
          async () => guard(),
        );
        const evidenceId = response.evidenceIds[0];
        if (!evidenceId || response.evidenceIds.length !== 1)
          conflict("The check was not linked to a single evidence receipt.");
        member.testEvidence[artifact.id] = evidenceId;
      }
      member.evidenceIds = Object.values(member.testEvidence);
      if (!evidence.passed) {
        wait(member, "verification_required");
        return;
      }
    }
    const latest = await this.options.owner.capture(member.workItemId);
    if (latest.readiness.explicitBlockers) {
      wait(member, "blocked");
      return;
    }
    const review = await work.review({ key });
    if (!review) conflict();
    const {
      work_item: item,
      acceptance,
      verification,
      current_result: result,
    } = review.outcome;
    member.verification = verification.status;
    member.acceptanceState = acceptance.state;
    if (
      item.definition_revision !== member.definitionRevision ||
      !result ||
      typeof result !== "object" ||
      !("id" in result) ||
      result.id !== member.resultId
    ) {
      wait(member, "stale_definition_or_result");
      return;
    }
    if (acceptance.state === "rejected") {
      member.state = "failed";
      member.waitReason = "rejected";
      return;
    }
    const record = acceptance.record;
    if (
      acceptance.state !== "accepted" ||
      !record ||
      record.work_result_id !== member.resultId ||
      record.definition_revision !== member.definitionRevision
    ) {
      wait(member, "acceptance_required");
      return;
    }
    member.acceptanceId = record.id;
    if (record.exception) {
      member.acceptanceState = "accepted_with_exception";
      wait(member, "exception_review");
      return;
    }
    if (
      verification.status !== "verified" ||
      record.id === member.verificationDigest
    ) {
      wait(member, "verification_required");
      return;
    }
    member.reviewerId =
      typeof record.decided_by === "string" ? record.decided_by : undefined;
    if (member.independentReview) {
      const reviewerId = member.reviewerId;
      if (
        !reviewerId ||
        reviewerId === this.options.owner.actorId ||
        reviewerId === member.actorId ||
        !this.options.owner.verification
      ) {
        wait(member, "independent_review");
        return;
      }
      const proof = await this.options.owner.verification({
        owner: this.options.owner.route,
        workspaceId: run.workspaceId,
        workItemId: member.workItemId,
        definitionRevision: member.definitionRevision,
        reviewerId,
      });
      if (
        proof?.acceptanceId !== record.id ||
        proof.workResultId !== member.resultId
      ) {
        wait(member, "independent_review");
        return;
      }
    }
    if (member.integration && !member.integratedCommit) {
      wait(member, "integration_required");
      return;
    }
    if (
      !item.completed_at ||
      member.completionIntent?.acceptanceId === record.id
    ) {
      guard();
      if (
        !item.completed_at &&
        (member.completionIntent?.acceptanceId !== record.id ||
          member.completionIntent.expectedVersion !== item.version)
      ) {
        member.completionIntent = {
          decisionKey: `work-close:${canonicalDigest([key, record.id, item.version])}`,
          expectedVersion: item.version,
          acceptanceId: record.id,
        };
        this.store.save(run, "completion_intent", true);
      }
      const intent = member.completionIntent ?? conflict();
      const complete = () =>
        work.complete(
          {
            key,
            ...intent,
            reason: "Complete the reviewed work against its verified outcome.",
          },
          guard,
        );
      const receipt = member.checkout
        ? await this.checkouts.complete(member, complete)
        : await complete();
      if (!receipt?.completed) {
        wait(member, "completion_pending");
        return;
      }
      member.completionId = receipt.operationId;
    }
    member.state = "completed";
    member.closed = true;
    delete member.waitReason;
  }
  private async poll(run: WorkRun, member: MemberExecution, dispatch: boolean) {
    if (
      !member.dispatched &&
      !member.attemptId &&
      member.state === "admitting"
    ) {
      if (run.stopReason) {
        if (member.budgetReceipt || member.budgetState === "reserving")
          await this.budget("release", run, member);
        member.state = "cancelled";
        member.ownerSettled = true;
        this.store.release(run, member);
      } else if (dispatch && run.state !== "paused")
        await this.launch(run, member);
      return;
    }
    const local = await this.local(member, run);
    try {
      const work = local.openWork();
      const view = await work.inspect(member.requestKey);
      if (!view) {
        wait(member, "reconciliation");
        return;
      }
      member.attemptId = view.attempt.id;
      member.executionState = view.state ?? view.attempt.admissionState;
      if (view.attempt.reference) {
        member.reference = view.attempt.reference;
        member.links = links(view.attempt.reference);
        if (!member.ownerSettled) member.state = "executing";
        if (!member.ownerSettled && !isFinal(view.result))
          await this.notify(run, member, !!run.stopReason);
      }
      if (
        !member.ownerSettled &&
        (isFinal(view.result) || view.attempt.admissionState === "rejected")
      ) {
        await this.notify(run, member, true);
        if (
          member.targetKind === "agent" &&
          (member.forecastTokens || member.forecastMicros)
        )
          await local.reconcileWorkSpend?.(view.attempt.workflowKey);
        if (member.budgetReceipt)
          await this.budget(
            member.reference ? "settle" : "release",
            run,
            member,
          );
        member.ownerSettled = true;
        if (view.state === "completed") {
          member.state = "review";
          member.waitReason = "verification";
        } else {
          member.state = view.state === "cancelled" ? "cancelled" : "failed";
          member.waitReason =
            view.attempt.admissionError?.code ??
            view.state ??
            "admission_rejected";
        }
        this.store.release(run, member);
      }
      if (member.state === "review") {
        if (run.stopReason) {
          if (member.checkout) {
            Object.assign(member, await this.checkouts.reconcile(member));
            if (member.testHolds) {
              wait(member, "test_reconciliation");
              return;
            }
          }
          member.state = "cancelled";
          member.waitReason = "review_outstanding";
        } else if (run.state !== "paused")
          await this.closeout(run, member, work);
        return;
      }
      if (member.ownerSettled) return;
      if (!member.reference) {
        if (run.stopReason) {
          const sealed = await work.closeUnsubmittedAutomationHandoff(
            member.requestKey,
            "event_source_revoked",
          );
          if (sealed) {
            await this.notify(run, member, true);
            if (member.budgetReceipt || member.budgetState === "reserving")
              await this.budget("release", run, member);
            member.state = "cancelled";
            member.ownerSettled = true;
            this.store.release(run, member);
            return;
          }
        } else if (dispatch && run.state !== "paused" && view.state === null) {
          // WorkService consults the native operation journal by the original key first.
          await this.launch(run, member);
          return;
        }
        wait(member, "reconciliation");
        return;
      }
      if (
        member.targetKind === "supervisor" &&
        dispatch &&
        !run.stopReason &&
        run.state !== "paused"
      ) {
        this.checkEffect(run, member);
        await local.monitor?.tick();
      }
      if (dispatch || run.stopReason || run.state === "paused")
        await this.intervene(run, member, work);
      if (
        view.state === "uncertain" ||
        view.state === "awaiting_report" ||
        view.state === "needs_input"
      )
        member.waitReason = view.state;
      else delete member.waitReason;
      if (
        member.workerRole &&
        !run.stopReason &&
        (await this.options.owner.capture(member.workItemId)).readiness
          .explicitBlockers
      )
        wait(member, "blocked");
    } finally {
      local.close();
    }
  }
  private async observe(run: WorkRun, plan: WorkRunPlan, dispatch: boolean) {
    const before = canonicalDigest(run);
    if (
      Date.parse(run.expiresAt) <= Date.now() &&
      !run.stopReason &&
      !finished.has(run.state)
    ) {
      run.stopReason = "expired";
      run.state = "stopping";
      run.stopGeneration++;
      this.store.save(run, "expire", true);
    }
    for (const member of run.members) {
      if (settled.has(member.state)) continue;
      if (!inFlight.has(member.state) && member.state !== "review") {
        if (run.stopReason) {
          member.state = "cancelled";
          member.ownerSettled = true;
        }
        continue;
      }
      if (
        dispatch &&
        member.retryAfter &&
        Date.now() < member.retryAfter &&
        !run.stopReason &&
        run.state !== "paused"
      )
        continue;
      try {
        await this.permit("reconcile", member.requestKey, plan, run, member);
        delete member.retryAfter;
        delete member.reviewId;
        await this.poll(run, member, dispatch);
        delete member.meterPendingSince;
        if (member.state === "review" || member.waitReason === "reconciliation")
          member.retryAfter = Date.now() + 10_000;
      } catch (error) {
        if (
          !this.store.fenced() ||
          run.version !== this.store.run(run.runId).version
        )
          throw error;
        member.reviewId = reviewId(error);
        const reason = problem(error);
        if (reason === "meter_pending") {
          // Native tokens and the posting of a provider charge are separate.
          // Preserve the hold while waiting, escalating one overdue receipt.
          const now = Date.now();
          member.meterPendingSince ??= now;
          const overdue = now - member.meterPendingSince >= 60_000;
          wait(member, overdue ? "meter_unavailable" : reason);
          member.retryAfter = now + (overdue ? 30_000 : 3_000);
        } else {
          wait(member, reason);
          member.retryAfter = Date.now() + 30_000;
        }
      }
    }
    if (
      run.limits.stopOnFailure &&
      run.members.some((m) => m.state === "failed") &&
      !run.stopReason
    ) {
      run.state = "stopping";
      run.stopReason = "failed";
      run.stopGeneration++;
    }
    aggregate(run);
    if (canonicalDigest(run) !== before) this.store.save(run, "observe", true);
  }
  private async supervisor(run: WorkRun, plan: WorkRunPlan) {
    const grant = currentMandate(run);
    const supervisorId = grant?.supervisorId ?? plan.supervisorId;
    if (!supervisorId) return;
    const revoked =
      !!grant &&
      (grant.state !== "active" || Date.parse(grant.expiresAt) <= Date.now());
    const profile = this.options.targets[supervisorId];
    if (
      profile?.target.kind !== "supervisor" ||
      canonicalDigest(profile) !==
        (grant?.targetDigest ?? plan.supervisorDigest)
    )
      conflict("Supervisor authority changed.");
    const local = await this.local(undefined, run);
    try {
      const monitor = local.monitor;
      if (!monitor)
        throw new WorkError(
          "owner_unconfigured",
          "Configure the run supervisor.",
        );
      const key = currentMandateKey(run) ?? conflict();
      const before = canonicalDigest(run);
      const permitted = () =>
        this.options.isActive() &&
        this.store.fenced() &&
        this.store.run(run.runId).stopGeneration === run.stopGeneration &&
        ["running", "waiting"].includes(this.store.run(run.runId).state) &&
        !revoked &&
        Date.parse(grant?.expiresAt ?? run.expiresAt) > Date.now() &&
        !run.stopReason &&
        Date.parse(run.expiresAt) > Date.now();
      const existing = monitor.lookup(key);
      if (grant?.route && grant.route !== monitor.operationBinding)
        conflict("The enrolled supervisor owner changed.");
      const hold = async (
        action: "reserve" | "check" | "release" | "settle",
      ) => {
        if (!grant || !this.options.budget) return;
        const input: RunBudget = {
          lane: "monitor",
          workItemId: run.rootWorkItemId,
          runId: run.runId,
          runPlanId: run.scheduleId ?? run.runPlanId,
          planDigest: run.planDigest,
          limits: run.limits,
          schedule: plan.schedule,
          generation: run.mandates?.length ?? 1,
          targetId: supervisorId,
          requestKey: key,
          forecastMicros: profile.forecastMicros,
          forecastTokens: profile.forecastTokens,
          receiptId: grant.budgetReceipt,
        };
        if (grant.budgetState === "reserving") {
          const recovered = await this.options.recoverBudget?.(input);
          if (!recovered || recovered.state === "settled")
            conflict("Reconcile the monitor hold.");
          if (recovered.state === "absent") {
            delete grant.budgetState;
            if (action === "release") {
              this.store.save(run, "monitor_unreserved", true);
              return;
            }
          } else {
            grant.budgetReceipt = input.receiptId = recovered.receiptId;
            grant.budgetState = recovered.state;
            this.store.save(run, "monitor_recovered", true);
            if (recovered.state === "released") {
              if (action === "release") return;
              conflict();
            }
            if (action === "reserve") return;
          }
        }
        if (action === "reserve") {
          if (!permitted()) conflict();
          grant.budgetState = "reserving";
          this.store.save(run, "monitor_reserving", true);
        }
        const receipt = await this.options.budget(action, {
          ...input,
          ...(action === "settle" && {
            reference: {
              schema: "conductor.work-monitor-ref/v1",
              key,
              route: monitor.operationBinding,
              monitorId: run.monitorId ?? conflict(),
            },
          }),
        });
        if (action === "check") return;
        grant.budgetReceipt = receipt.receiptId;
        grant.route = monitor.operationBinding;
        grant.requestKey = key;
        grant.budgetState =
          action === "settle"
            ? "settled"
            : action === "release"
              ? "released"
              : "held";
        grant.costMicros = receipt.costMicros;
        grant.tokens = receipt.tokens;
        this.store.save(run, `monitor_${action}`, true);
      };
      if (
        !existing &&
        !run.monitorId &&
        (grant?.budgetState === "held" || grant?.budgetState === "reserving") &&
        (revoked ||
          run.stopReason ||
          run.members.every((m) => settled.has(m.state))) &&
        monitor.confirmUnsubmittedCreation(key)
      )
        await hold("release");
      if (
        !existing &&
        !revoked &&
        !run.monitorId &&
        !run.stopReason &&
        run.state !== "paused" &&
        !run.members.every((m) => settled.has(m.state))
      ) {
        await this.permit("start", key, plan, run);
        verifyScope(this.options, run, profile, grant?.grants ?? []);
        const mandate = structuredClone(profile.target.mandate);
        if (grant && !grant.automatic) {
          mandate.title = grant.name;
          mandate.followUpTargets = [];
          delete mandate.assignment;
          delete mandate.nesting;
          delete mandate.allowSteering;
          delete mandate.workflowActions;
          delete mandate.delegationActions;
          delete mandate.workflowGrants;
          if (!grant.grants.includes("reassign"))
            delete mandate.workAssignments;
          if (!grant.grants.includes("escalate")) {
            delete mandate.humanEscalation;
            delete mandate.humanEscalationFallback;
          }
        }
        mandate.limits.deadline = Math.min(
          mandate.limits.deadline ?? Infinity,
          Date.parse(grant?.expiresAt ?? run.expiresAt),
          Date.parse(run.expiresAt),
        );
        mandate.instruction += `\nObserve only approved run ${run.runId} at plan digest ${run.planDigest}. Do not add work or widen authority. Escalate once per unresolved incident. Members (${run.members.length} total, up to 100 shown): ${run.members
          .slice(0, 100)
          .map((m) => m.workItemId)
          .join(", ")}.`;
        if (grant && !grant.budgetReceipt) await hold("reserve");
        if (!permitted()) conflict();
        const created = await monitor.create(
          { key, mandate },
          permitted,
          undefined,
          async () => {
            await this.permit("start", key, plan, run);
            await hold("check");
          },
        );
        run.monitorId = created.monitor.id;
      } else if (existing) run.monitorId = existing.monitor.id;
      if (run.monitorId) {
        if (grant && grant.monitorId !== run.monitorId) {
          grant.monitorId = run.monitorId;
          this.store.save(run, "monitor_bound", true);
        }
        const current = monitor.inspect(run.monitorId);
        run.monitorState = current.monitor.state;
        run.monitorStopped = ["cancelled", "completed"].includes(
          run.monitorState,
        );
        if (run.monitorStopped && grant?.budgetState === "held") {
          // A terminal monitor can still have an in-flight evaluation receipt.
          await monitor.tick();
          await hold("settle");
        }
        const action =
          revoked ||
          run.stopReason ||
          run.members.every((m) => settled.has(m.state))
            ? "cancel"
            : run.state === "paused"
              ? "pause"
              : run.monitorControl === "pause"
                ? "resume"
                : null;
        if (action && !run.monitorStopped && run.monitorControl !== action) {
          await this.permit(action, key, plan, run);
          if (action === "resume") {
            if (!permitted()) conflict();
            await hold("check");
          }
          await monitor.applyOperatorControl(
            {
              name: action,
              key: `${key}:${run.stopGeneration}:${action}`,
              monitorId: run.monitorId,
            },
            action === "resume" ? permitted : undefined,
          );
          run.monitorControl = action;
        }
        if (
          !revoked &&
          !run.monitorStopped &&
          !run.stopReason &&
          run.state !== "paused" &&
          action !== "cancel"
        ) {
          if (grant?.budgetState === "held") await hold("check");
          const pending = run.incidents?.find(
            (i) => i.wake === "pending" && i.state !== "resolved",
          );
          // A monitor awaiting input must be resumed by its operator. Retain
          // the incident for that monitor without pausing unrelated members.
          if (
            pending &&
            grant?.grants.includes("escalate") &&
            (current.monitor.state === "waiting" ||
              current.monitor.state === "running")
          ) {
            await this.options.authorize("work.assistance.request", {
              run_id: run.runId,
              incident_id: pending.id,
              scope_digest: pending.fingerprint,
              plan_digest: run.planDigest,
            });
            if (pending.wakeRevision === undefined) {
              pending.wakeRevision = current.monitor.revision;
              this.store.save(run, "escalation_pending", true);
            }
            await monitor.applyOperatorControl(
              {
                name: "wake",
                key: `work-incident:${pending.id}`,
                monitorId: run.monitorId,
                expectedRevision: pending.wakeRevision,
              },
              permitted,
            );
            pending.wake = "delivered";
            pending.version++;
          }
          if (!permitted()) conflict();
          await monitor.tick();
        }
        if (
          run.monitorStopped &&
          !run.stopReason &&
          !run.members.every((m) => settled.has(m.state))
        ) {
          if (run.state !== "paused") run.stopGeneration++;
          run.state = "paused";
          run.waitReason = "supervision_required";
        }
      }
      if (before !== canonicalDigest(run))
        this.store.save(run, "supervision", true);
    } finally {
      local.close();
    }
  }
  private async drain(run: WorkRun, items: Map<string, PlanItem>) {
    if (
      run.stopReason ||
      run.state === "paused" ||
      finished.has(run.state) ||
      Date.parse(run.expiresAt) <= Date.now()
    )
      return;
    const before = canonicalDigest(run);
    const candidates = run.members.filter(
      (member) => member.state === "queued" || member.state === "waiting",
    );
    const matches = new Map<string, number>();
    for (let index = 0; index < candidates.length; index += 100) {
      const ids = candidates
        .slice(index, index + 100)
        .filter((member) => items.has(member.workItemId))
        .map((m) => m.workItemId);
      if (ids.length)
        for (const row of await this.options.owner.prioritized(ids))
          if (ids.includes(row.workItemId))
            matches.set(row.workItemId, row.version);
    }
    for (const member of candidates.sort(
      (a, b) =>
        b.priority - a.priority || a.workItemId.localeCompare(b.workItemId),
    )) {
      if (
        run.members.filter((m) => inFlight.has(m.state)).length >=
        run.limits.concurrency
      )
        break;
      if (member.retryAfter && Date.now() < member.retryAfter) continue;
      if (!member.released) {
        wait(member, "manual_release");
        continue;
      }
      const dependencies = run.members.filter((m) =>
        member.prerequisites.includes(m.workItemId),
      );
      if (
        dependencies.some(
          (m) =>
            m.state !== "completed" || (m.integration && !m.integratedCommit),
        )
      ) {
        wait(member, "dependency");
        continue;
      }
      const current = items.get(member.workItemId);
      if (!current || current.version !== member.version) {
        wait(member, "version_conflict");
        continue;
      }
      if (matches.get(member.workItemId) !== member.version) {
        wait(
          member,
          current.plannedStartAt &&
            Date.parse(current.plannedStartAt) > Date.now()
            ? "planned_start"
            : "not_actionable",
        );
        continue;
      }
      try {
        const plan = this.pin(member.planPin ?? run, false);
        await this.permit("start", member.requestKey, plan, run, member);
        await revalidate(this.options, member, current, true);
        const profile = this.options.targets[member.targetId];
        if (!profile) conflict();
        if (!this.store.claim(run, member, profile.maxConcurrency ?? 16)) {
          wait(member, "capacity");
          continue;
        }
        delete member.retryAfter;
        delete member.reviewId;
        await this.launch(run, member);
      } catch (error) {
        if (
          !this.store.fenced() ||
          run.version !== this.store.run(run.runId).version
        )
          throw error;
        const reason = problem(error);
        member.reviewId = reviewId(error);
        if (
          !member.dispatched &&
          member.state === "admitting" &&
          reason !== "policy_approval_required" &&
          member.budgetState !== "reserving"
        ) {
          if (member.budgetReceipt) {
            try {
              await this.budget("release", run, member);
              member.state = "failed";
              member.ownerSettled = true;
              member.waitReason = reason;
            } catch {
              wait(member, "budget_reconciliation");
              continue;
            }
          }
          if (!member.ownerSettled) member.state = "waiting";
          this.store.release(run, member);
          if (member.ownerSettled) {
            if (run.limits.stopOnFailure) {
              run.stopGeneration++;
              run.stopReason = "failed";
              break;
            }
            continue;
          }
        }
        wait(member, reason);
        member.retryAfter = Date.now() + 30_000;
      }
    }
    aggregate(run);
    if (canonicalDigest(run) !== before) this.store.save(run, "dispatch", true);
  }
  private async wake() {
    for (const source of this.store.schedules()) {
      if (source.state !== "active" || source.due > Date.now()) continue;
      const original = this.store.plan(source.runPlanId, source.planRevision);
      const schedule = original.schedule;
      const last = this.store.run(source.lastRunId);
      if (!schedule || !finished.has(last.state)) continue;
      const deadline = Math.min(
        Date.parse(schedule.expiresAt),
        Date.parse(original.expiresAt),
        Date.parse(
          this.store.runs().find((r) => r.runPlanId === source.runPlanId)
            ?.startedAt ?? last.startedAt,
        ) +
          schedule.maxMinutes * 60_000,
      );
      const failures =
        source.failures +
        Number(last.state === "failed" || last.state === "partial");
      if (
        Date.now() >= deadline ||
        source.occurrence >= schedule.maxBatches ||
        source.items >= schedule.maxItems ||
        failures >= schedule.maxFailures ||
        last.stopReason
      ) {
        source.state = "suspended";
        source.reason =
          last.stopReason ??
          (Date.now() >= deadline
            ? "expired"
            : failures >= schedule.maxFailures
              ? "failure_limit"
              : source.items >= schedule.maxItems
                ? "item_limit"
                : "batch_limit");
        this.store.updateActiveSchedule(source);
        continue;
      }
      const key = `work-wake:${canonicalDigest([original.planDigest, source.occurrence + 1])}`;
      this.store.wake(
        {
          ...source,
          occurrence: source.occurrence + 1,
          cursor: this.store.cursor() ?? undefined,
        },
        key,
      );
      const previous = this.store
        .runs()
        .filter((run) => run.scheduleId === source.runPlanId);
      const omit = new Set(
        previous.flatMap((run) => run.members.map((m) => m.workItemId)),
      );
      const request: PlanRequest = {
        operationKey: key,
        bindingRevision: original.bindingRevision,
        mode: "continuous",
        source: original.source,
        targetId: original.targetId,
        targetIds: original.targetIds,
        schedule,
        limits: {
          ...original.limits,
          maxItems: Math.min(
            original.limits.maxItems,
            schedule.maxItems - source.items,
          ),
        },
        expiresAt: new Date(deadline).toISOString(),
      };
      try {
        await this.permit("start", key, original);
        const next = await this.preview(request, omit);
        delete source.reviewId;
        delete source.reason;
        source.due = Date.now() + schedule.cadenceMinutes * 60_000;
        if (!next.members.length) {
          this.store.updateActiveSchedule(source);
          continue;
        }
        if (
          next.diagnostics.length ||
          next.members.some(
            (m) =>
              m.origin === "discovered" ||
              original.excluded.some((e) => e.workItemId === m.workItemId),
          )
        )
          conflict("Previously excluded work requires a separate review.");
        const previousTargets = new Map(
          original.members.map((m) => [m.targetId, m.targetDigest]),
        );
        if (
          next.members.some(
            (m) => m.targetDigest !== previousTargets.get(m.targetId),
          )
        )
          conflict("A new target requires explicit approval.");
        next.decisionId = await this.permit(
          "approve",
          { source: original.planDigest, key },
          next,
        );
        next.state = "ready";
        const decision = await this.permit("start", key, next);
        const run = createRun(
          next,
          key,
          decision,
          undefined,
          source.occurrence + 1,
        );
        run.scheduleId = source.runPlanId;
        this.store.atomic(() => {
          if (
            !this.store.fenced() ||
            !this.store
              .schedules()
              .some(
                (s) =>
                  s.runPlanId === source.runPlanId &&
                  s.lastRunId === source.lastRunId &&
                  s.state === "active",
              )
          )
            conflict();
          this.store.addPlan(next);
          this.store.save(run, "occurrence", true);
          this.store.schedule({
            ...source,
            occurrence: source.occurrence + 1,
            failures,
            items: source.items + next.members.length,
            lastRunId: run.runId,
          });
        });
      } catch (error) {
        if (!this.store.fenced()) throw error;
        source.reviewId = reviewId(error);
        if (source.reviewId) source.due = Date.now() + 30_000;
        else source.state = "suspended";
        source.reason = problem(error);
        this.store.updateActiveSchedule(source);
      }
    }
  }
  eventPage(after: number) {
    this.active();
    if (!Number.isSafeInteger(after) || after < 0)
      throw new WorkError("invalid", "Invalid event sequence.");
    return this.store.eventPage(after);
  }
  canDetach() {
    return (
      !this.ticking &&
      !this.store.runs(true).length &&
      !this.store
        .schedules()
        .some((schedule) => ["active", "paused"].includes(schedule.state))
    );
  }
  async tick(): Promise<void> {
    if (this.ticking || this.closed || !this.options.isActive()) return;
    if (
      !this.store.hasActiveRun() &&
      !this.store.schedules().some((s) => s.state === "active")
    )
      return;
    if (!this.store.acquire()) return;
    this.ticking = true;
    const renew = setInterval(() => {
      if (!this.closed && this.store.fenced()) this.store.acquire();
    }, 20_000);
    try {
      const active = this.store.runs(true);
      let items: Map<string, PlanItem>;
      try {
        await this.permit("inspect", { purpose: "dispatch" });
        items = await scopedItems(this.options);
      } catch (error) {
        const reason = problem(error);
        if (
          [
            "policy_denied",
            "access_denied",
            "revoked",
            "stale_binding",
          ].includes(reason) &&
          this.store.fenced()
        ) {
          for (const source of this.store.schedules())
            if (source.state === "active") {
              source.state = "suspended";
              source.reason = reason;
              this.store.updateActiveSchedule(source);
            }
          for (const run of this.store.runs(true)) {
            if (run.stopReason || run.state === "paused") continue;
            run.stopGeneration++;
            run.state = "paused";
            run.waitReason = reason;
            this.store.save(run, "authorization_revoked", true);
          }
        }
        throw error;
      }
      // The managed adapter cannot read a global workspace event feed. The fully paginated,
      // authorized snapshot is also the occurrence checkpoint used after a process restart.
      const checkpoint = canonicalDigest(Array.from(items.values()));
      for (const run of active) {
        if (!this.store.fenced()) return;
        try {
          const plan = this.pin(run, false);
          if (run.members.some((member) => !items.has(member.workItemId)))
            conflict("A member left the managed project.");
          if (expireSupervision(run))
            this.store.save(run, "supervision_expired", true);
          await this.observe(run, plan, true);
          if (run.mode === "supervised" || currentMandate(run))
            await this.supervisor(run, plan);
        } catch (error) {
          if (
            this.store.fenced() &&
            this.store.run(run.runId).version === run.version
          ) {
            run.waitReason = problem(error);
            run.reviewId = reviewId(error);
            if (!run.stopReason && run.state !== "paused") {
              run.stopGeneration++;
              run.state = "paused";
            }
            this.store.save(run, "reconciliation_required", true);
          }
        }
      }
      if (!this.store.fenced()) return;
      this.store.cursor(checkpoint);
      for (const run of this.store.runs(true)) {
        if (!this.store.fenced()) return;
        try {
          await this.drain(run, items);
        } catch (error) {
          if (!this.store.fenced()) return;
          if (this.store.run(run.runId).version === run.version) throw error;
        }
      }
      if (this.store.fenced()) await this.wake();
    } finally {
      clearInterval(renew);
      this.ticking = false;
      if (this.closed) this.dispose();
    }
  }
}
