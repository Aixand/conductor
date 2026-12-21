import type { AutomationService } from "@conductor/automation";
import {
  automationOriginSchema,
  type OperationLink,
  type OperationSnapshot,
  OperationViewError,
} from "@conductor/operations";
import type { SupervisionService } from "@conductor/supervision";
import type { WorkDispatcher, WorkService } from "@conductor/work";
import { z } from "zod";
import type { OperationSource } from "./index.js";
import { adaptChanges, finalPhase, link, phase } from "./sources.js";

const id = z.string().min(1).max(256);
const optional = id.nullish();
const monitorEvidence = z.object({
  id,
  key: optional,
  state: id,
  revision: z.int().positive(),
  generation: z.int().nonnegative(),
  evaluationId: optional,
  conversationId: optional,
  turnId: optional,
  parentId: optional,
  automationOrigin: automationOriginSchema.nullish(),
  evaluationOrigin: automationOriginSchema.nullish(),
});
const humanDeliveryEvidence = z.object({
  id,
  actionId: id,
  monitorId: id,
  evaluationId: id,
  primaryId: optional,
  route: id,
  messageId: z.int().positive(),
  acknowledgedAt: z.int().nonnegative().nullish(),
  automationOrigin: automationOriginSchema.nullish(),
});

export function supervisionOperations(
  service: SupervisionService,
  conversationBinding?: string,
): OperationSource {
  const binding = service.operationBinding;
  const project = (
    entry: z.output<typeof monitorEvidence>,
    ownerSequence: number | undefined,
  ): OperationSnapshot => {
    const links: OperationLink[] = [];
    link(links, "parent", "monitor", binding, entry.parentId);
    link(links, "attempt", "evaluation", binding, entry.evaluationId);
    if (conversationBinding) {
      link(
        links,
        "target",
        "conversation",
        conversationBinding,
        entry.conversationId,
      );
      link(links, "turn", "turn", conversationBinding, entry.turnId);
    }
    const current = phase(entry.state);
    return {
      key: entry.id,
      intentKey: entry.key ?? undefined,
      owner: { kind: "monitor", route: binding, id: entry.id },
      externalId: entry.id,
      phase: current,
      ownerState: entry.state,
      ownerRevision: entry.revision,
      ownerSequence,
      admitted: true,
      settled: finalPhase(current),
      result: current === "completed" ? "available" : "pending",
      links,
      automationOrigin: entry.automationOrigin ?? undefined,
      eventLineage: entry.evaluationOrigin?.lineage,
    };
  };
  const delivery = (
    entry: z.output<typeof humanDeliveryEvidence>,
    ownerSequence: number | undefined,
  ): OperationSnapshot => {
    const links: OperationLink[] = [];
    link(links, "parent", "monitor", binding, entry.monitorId);
    link(links, "attempt", "evaluation", binding, entry.evaluationId);
    link(links, "parent", "human_delivery", binding, entry.primaryId);
    link(
      links,
      "delivery",
      "carrier_message",
      entry.route,
      String(entry.messageId),
    );
    return {
      key: entry.id,
      intentKey: entry.actionId,
      owner: { kind: "human_delivery", route: binding, id: entry.id },
      externalId: String(entry.messageId),
      phase: "completed",
      ownerState: entry.acknowledgedAt == null ? "stored" : "acknowledged",
      ownerSequence,
      admitted: true,
      settled: true,
      result: "unsupported",
      links,
      eventLineage: entry.automationOrigin?.lineage,
    };
  };
  return {
    kind: "supervision",
    binding,
    changes: (after, limit) =>
      adaptChanges(
        service.operationChanges(after, limit),
        z.union([humanDeliveryEvidence, monitorEvidence]),
        (entry, sequence) =>
          "messageId" in entry
            ? delivery(entry, sequence)
            : project(entry, sequence),
      ),
    async observe(view) {
      if (view.owner.kind === "human_delivery") {
        const { delivery: exact, sequence } = service.humanDeliveryStatus(
          view.key,
        );
        return delivery(exact, sequence);
      }
      const { exact, sequence } = service.operationStatus(view.key);
      return project(
        {
          ...exact.monitor,
          parentId: exact.parent?.parentId,
          evaluationId: exact.evaluation?.id,
          conversationId:
            exact.evaluation?.conversationId ?? exact.monitor.supervisorId,
          turnId: exact.evaluation?.turnId,
        },
        sequence,
      );
    },
    result: (view) => service.completion(view.key),
    events: (view, after, limit) => {
      if (view.owner.kind === "human_delivery")
        throw new OperationViewError(
          "unsupported",
          "Use the recorded operation events for this delivery.",
        );
      return service.activity(view.key, { after, limit });
    },
    canCancel: (view) => view.owner.kind === "monitor",
    async cancel(view, ownerKey) {
      await service.applyOperatorControl({
        name: "cancel",
        monitorId: view.key,
        key: ownerKey,
        expectedRevision: view.ownerRevision,
      });
    },
  };
}

const workEvidence = z.object({
  id,
  key: id,
  workItemId: id,
  workspaceId: id,
  version: z.int().positive(),
  route: id,
  state: optional,
  admission: id,
  detail: optional,
  assignmentId: optional,
  workResultId: optional,
  controlState: optional,
  controlVersion: z.int().nonnegative().nullish(),
  controlAction: optional,
  definition: z.object({ definitionId: id, digest: id }).nullish(),
  reference: z
    .object({
      key: id,
      route: id,
      jobId: optional,
      assignmentId: optional,
      monitorId: optional,
    })
    .nullish(),
});
const escalationEvidence = z.object({
  kind: z.literal("escalation"),
  key: id,
  workItemId: optional,
  blockerId: optional,
  blockerVersion: z.int().nonnegative().nullish(),
  monitorId: optional,
  supervisorRoute: id,
});

export function workOperations(
  service: WorkService,
  resolveRoute: (route: string) => string = (route) => route,
  dispatcher?: WorkDispatcher,
): OperationSource {
  const binding = service.operationBinding;
  function project(entry: z.output<typeof workEvidence>): OperationSnapshot {
    const links: OperationLink[] = [];
    link(links, "work_item", "work_item", binding, entry.workItemId);
    link(links, "target", "work_workspace", binding, entry.workspaceId);
    link(links, "attempt", "work_attempt", binding, entry.id);
    link(links, "target", "work_assignment", binding, entry.assignmentId);
    link(links, "report", "work_result", binding, entry.workResultId);
    if (
      entry.controlState &&
      entry.controlVersion !== undefined &&
      entry.controlAction
    )
      link(
        links,
        "attempt",
        "work_lifecycle_control",
        binding,
        `work-lifecycle:${entry.id}:${entry.controlVersion}:${entry.controlAction}`,
      );
    const dispatch = dispatcher?.operationAttempt(entry.key);
    if (dispatcher && dispatch) {
      link(
        links,
        "occurrence",
        "work_dispatch_occurrence",
        dispatcher.operationBinding,
        dispatch.id,
      );
      link(
        links,
        "schedule",
        "work_dispatch_policy",
        dispatcher.operationBinding,
        dispatch.policyKey,
      );
    }
    link(
      links,
      "definition",
      "definition_revision",
      binding,
      entry.definition
        ? `${entry.definition.definitionId}:${entry.definition.digest}`
        : null,
    );
    if (entry.reference) {
      const route = resolveRoute(entry.reference.route);
      link(links, "child", "runner_job", route, entry.reference.jobId);
      link(links, "child", "assignment", route, entry.reference.assignmentId);
      link(links, "child", "monitor", route, entry.reference.monitorId);
    }
    const current = entry.state
      ? phase(entry.state)
      : entry.admission === "rejected"
        ? "failed"
        : entry.reference
          ? "accepted"
          : entry.admission === "submitting"
            ? "uncertain"
            : "pending";
    return {
      key: entry.key,
      owner: { kind: "work_attempt", route: binding, id: entry.id },
      externalId: entry.id,
      phase: current,
      ownerState: entry.state ?? entry.admission,
      ownerRevision: entry.version,
      admitted: Boolean(entry.reference),
      settled: finalPhase(current),
      result: entry.state && finalPhase(current) ? "available" : "pending",
      links,
      detail: entry.detail ?? undefined,
      automationOrigin:
        service.operationOrigin(entry.key) ??
        (dispatch && dispatcher?.occurrenceOrigin(dispatch.id)),
    };
  }
  function projectEscalation(
    entry: z.output<typeof escalationEvidence>,
  ): OperationSnapshot {
    const links: OperationLink[] = [];
    link(links, "work_item", "work_item", binding, entry.workItemId);
    link(links, "target", "work_blocker", binding, entry.blockerId);
    link(
      links,
      "child",
      "monitor",
      resolveRoute(entry.supervisorRoute),
      entry.monitorId,
    );
    return {
      key: entry.key,
      owner: { kind: "work_blocker_escalation", route: binding, id: entry.key },
      externalId: entry.monitorId ?? undefined,
      phase: entry.monitorId ? "completed" : "uncertain",
      ownerState: entry.monitorId ? "monitor_bound" : "pending_monitor",
      ownerRevision: entry.blockerVersion ?? undefined,
      admitted: Boolean(entry.monitorId),
      settled: Boolean(entry.monitorId),
      result: entry.monitorId ? "available" : "pending",
      links,
    };
  }
  return {
    kind: "work",
    binding,
    automationOrigin: ({ key }) => {
      const dispatch = dispatcher?.operationAttempt(key);
      return (
        service.operationOrigin(key) ??
        (dispatch && dispatcher?.occurrenceOrigin(dispatch.id))
      );
    },
    changes: (after, limit) =>
      adaptChanges(
        service.operationChanges(after, limit),
        z.union([escalationEvidence, workEvidence]),
        (entry) =>
          "kind" in entry ? projectEscalation(entry) : project(entry),
      ),
    async observe(view) {
      if (view.owner.kind === "work_blocker_escalation") {
        const exact = service.operationEscalation(view.key);
        if (!exact)
          throw new OperationViewError(
            "not_found",
            "The recorded Work escalation is unavailable.",
          );
        return projectEscalation({ ...exact, kind: "escalation" });
      }
      const exact = await service.inspect(view.key);
      if (!exact)
        throw new OperationViewError(
          "not_found",
          "The recorded Work attempt is unavailable.",
        );
      const attempt = exact.attempt;
      const receipts = service.operationReceipts(view.key);
      const snapshot = project(
        workEvidence.parse({
          ...attempt,
          state: exact.state,
          admission: attempt.admissionState,
          definition:
            attempt.intent.target.kind === "workflow"
              ? attempt.intent.target.reference
              : null,
          assignmentId: attempt.intent.assignment?.id,
          workResultId:
            receipts?.writeback?.state === "recorded"
              ? receipts.writeback.receipt.resultId
              : null,
          detail: attempt.admissionError?.code,
        }),
      );
      for (const control of receipts?.controls ?? [])
        link(
          snapshot.links,
          "attempt",
          "work_lifecycle_control",
          binding,
          `work-lifecycle:${attempt.id}:${control.version}:${control.action}`,
        );
      return snapshot;
    },
    async result(view) {
      if (view.owner.kind === "work_blocker_escalation")
        return service.operationEscalation(view.key);
      const exact = await service.inspect(view.key);
      const receipts = service.operationReceipts(view.key);
      return (
        exact && {
          attemptId: exact.attempt.id,
          result: exact.result,
          writeback: exact.writeback,
          controls: receipts?.controls,
          policyDecisions: receipts?.policyDecisions,
        }
      );
    },
  };
}

const target = z.object({ kind: id, reference: id, route: optional });
const scheduleEvidence = z.object({
  id,
  requestKey: optional,
  revision: z.int().positive(),
  enabled: z.union([z.int(), z.boolean()]),
  cancelled: z.union([z.int(), z.boolean()]),
  target,
});
const occurrenceEvidence = z.object({
  id,
  scheduleId: id,
  revision: z.int().positive(),
  state: id,
  ownerState: optional,
  detail: optional,
  target,
  receipt: z.unknown().optional(),
});
const occurrenceReceipt = z.object({
  operationId: optional,
  conversationId: optional,
  monitorId: optional,
  reference: z
    .object({ jobId: optional, route: optional, key: optional })
    .nullish(),
  occurrenceId: optional,
});

export function automationOperations(
  service: AutomationService,
  resolveRoute: (route: string) => string = (route) => route,
  workDispatchBinding?: string,
): OperationSource[] {
  const binding = service.operationBinding;
  const occurrenceBinding = `${binding}:occurrence`;
  const schedule = (
    entry: z.output<typeof scheduleEvidence>,
  ): OperationSnapshot => {
    const links: OperationLink[] = [];
    link(
      links,
      "target",
      entry.target.kind,
      entry.target.route ?? binding,
      entry.target.reference,
    );
    return {
      key: entry.id,
      intentKey: entry.requestKey ?? undefined,
      owner: { kind: "automation_schedule", route: binding, id: entry.id },
      externalId: entry.id,
      phase: entry.cancelled ? "cancelled" : "waiting",
      ownerState: entry.cancelled
        ? "cancelled"
        : entry.enabled
          ? "enabled"
          : "disabled",
      ownerRevision: entry.revision,
      admitted: true,
      settled: Boolean(entry.cancelled),
      result: "unsupported",
      links,
    };
  };
  const occurrence = (
    entry: z.output<typeof occurrenceEvidence>,
  ): OperationSnapshot => {
    const links: OperationLink[] = [];
    link(links, "schedule", "automation_schedule", binding, entry.scheduleId);
    const receipt = occurrenceReceipt.safeParse(entry.receipt).data;
    const route = resolveRoute(
      receipt?.reference?.route ?? entry.target.route ?? binding,
    );
    link(links, "child", "runner_job", route, receipt?.reference?.jobId);
    link(links, "child", "conversation", route, receipt?.conversationId);
    link(links, "child", "monitor", route, receipt?.monitorId);
    link(
      links,
      "occurrence",
      "work_dispatch_occurrence",
      workDispatchBinding ?? route,
      entry.target.kind === "work" ? receipt?.occurrenceId : undefined,
    );
    const current =
      entry.state === "admitted"
        ? entry.ownerState === "active"
          ? "running"
          : "completed"
        : entry.state === "skipped"
          ? "cancelled"
          : entry.state === "dispatching"
            ? "running"
            : phase(entry.state);
    return {
      key: entry.id,
      owner: {
        kind: "automation_occurrence",
        route: occurrenceBinding,
        id: entry.id,
      },
      externalId: entry.id,
      phase: current,
      ownerState: entry.ownerState ?? entry.state,
      ownerRevision: entry.revision,
      admitted: entry.state === "admitted",
      settled: finalPhase(current),
      result:
        entry.receipt !== null && entry.receipt !== undefined
          ? "available"
          : "pending",
      links,
      detail: entry.detail ?? undefined,
      automationOrigin: service.occurrenceOrigin(entry.id),
    };
  };
  return [
    {
      kind: "schedule",
      binding,
      changes: (after, limit) =>
        adaptChanges(
          service.operationChanges("schedule", after, limit),
          scheduleEvidence,
          schedule,
        ),
      async observe(view) {
        const exact = service.inspect(view.key, 0, 1);
        if (!exact)
          throw new OperationViewError(
            "not_found",
            "The scheduler has no such definition.",
          );
        return schedule(exact.schedule);
      },
      events: (view, after, limit) => service.inspect(view.key, after, limit),
      async cancel(view) {
        const current = service.inspect(view.key, 0, 1)?.schedule;
        if (!current)
          throw new OperationViewError(
            "not_found",
            "The scheduler has no such definition.",
          );
        if (current.cancelled) return;
        if (view.ownerRevision === undefined)
          throw new OperationViewError(
            "revision_conflict",
            "The scheduler revision is unavailable.",
          );
        await service.cancelAuthorized(view.key, view.ownerRevision);
      },
    },
    {
      kind: "occurrence",
      binding: occurrenceBinding,
      automationOrigin: ({ key }) => service.occurrenceOrigin(key),
      changes: (after, limit) =>
        adaptChanges(
          service.operationChanges("occurrence", after, limit),
          occurrenceEvidence,
          occurrence,
        ),
      async observe(view) {
        const exact = service.inspectOccurrence(view.key);
        if (!exact)
          throw new OperationViewError(
            "not_found",
            "The scheduler has no such occurrence.",
          );
        return occurrence(exact);
      },
      result: (view) => service.inspectOccurrence(view.key)?.receipt ?? null,
    },
  ];
}

export function workDispatchOperations(
  dispatcher: WorkDispatcher,
): OperationSource {
  const binding = dispatcher.operationBinding;
  const project = (
    entry: z.output<typeof occurrenceEvidence>,
  ): OperationSnapshot => {
    const links: OperationLink[] = [];
    link(
      links,
      "schedule",
      "work_dispatch_policy",
      binding,
      entry.target.reference,
    );
    const current =
      entry.state === "admitted"
        ? "completed"
        : entry.state === "skipped"
          ? "cancelled"
          : entry.state === "dispatching"
            ? "running"
            : phase(entry.state);
    return {
      key: entry.id,
      owner: { kind: "work_dispatch_occurrence", route: binding, id: entry.id },
      externalId: entry.id,
      phase: current,
      ownerState: entry.state,
      ownerRevision: entry.revision,
      admitted: entry.state === "admitted",
      settled: finalPhase(current),
      result: entry.receipt != null ? "available" : "pending",
      links,
      detail: entry.detail ?? undefined,
      automationOrigin: dispatcher.occurrenceOrigin(entry.id),
    };
  };
  return {
    kind: "occurrence",
    binding,
    automationOrigin: ({ key }) => dispatcher.occurrenceOrigin(key),
    changes: (after, limit) =>
      adaptChanges(
        dispatcher.operationChanges(after, limit),
        occurrenceEvidence,
        project,
      ),
    async observe(view) {
      const exact = dispatcher.operationOccurrence(view.key);
      if (!exact)
        throw new OperationViewError(
          "not_found",
          "The Work dispatch occurrence is unavailable.",
        );
      return project(exact);
    },
    result: (view) => {
      const exact = dispatcher.operationOccurrence(view.key);
      if (!exact)
        throw new OperationViewError(
          "not_found",
          "The Work dispatch occurrence is unavailable.",
        );
      return exact.receipt;
    },
  };
}
