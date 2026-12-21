import type { ConversationService } from "@conductor/conversation";
import type { DelegationService } from "@conductor/delegation";
import {
  automationOriginSchema,
  type FeedChange,
  type OperationLink,
  type OperationPhase,
  type OperationSnapshot,
  type OperationView,
  OperationViewError,
} from "@conductor/operations";
import type { WorkflowControl } from "@conductor/workflows";
import { z } from "zod";
import type { OperationSource } from "./index.js";

export function link(
  links: OperationLink[],
  relation: OperationLink["relation"],
  kind: string,
  route: string,
  id?: string | null,
) {
  if (id) links.push({ relation, target: { kind, route, id } });
}

export function adaptChanges<Evidence>(
  rows: FeedChange[],
  schema: z.ZodType<Evidence>,
  project: (entry: Evidence, sequence: number) => OperationSnapshot,
) {
  return rows.map(({ sequence, evidence }) => ({
    cursor: sequence,
    snapshot: project(schema.parse(JSON.parse(evidence)), sequence),
  }));
}

function target(view: OperationView, kind: string) {
  const found = view.links.find(({ target }) => target.kind === kind);
  if (!found)
    throw new OperationViewError(
      "not_found",
      "The operation has no confirmed target with this kind.",
    );
  return found.target.id;
}

export function phase(status: string): OperationPhase {
  switch (status) {
    case "accepted":
    case "running":
    case "waiting":
    case "blocked":
    case "uncertain":
    case "completed":
    case "failed":
    case "cancelled":
      return status;
    case "unsupported":
    case "rejected":
      return "failed";
    case "queued":
    case "created":
    case "creating":
    case "pending":
      return "pending";
    case "awaiting_report":
    case "needs_input":
    case "paused":
      return "waiting";
    default:
      return "uncertain";
  }
}

export function finalPhase(state: OperationPhase) {
  return ["completed", "failed", "cancelled"].includes(state);
}

function requireAcceptance(outcome: {
  status: string;
  error?: { code: string } | null;
}) {
  if (outcome.status !== "accepted" && outcome.status !== "completed")
    throw new OperationViewError(
      outcome.error?.code ?? outcome.status,
      "The owner did not confirm this cancellation request.",
    );
}

const identifier = z.string().min(1).max(256);
const optional = identifier.nullish();
const conversationEvidence = z.object({
  key: identifier,
  kind: identifier,
  status: identifier,
  ownerOperationId: identifier,
  ownerAttemptId: optional,
  conversationId: optional,
  executionId: optional,
  turnId: optional,
  parentConversationId: optional,
  memberOperationIds: z.array(identifier).max(32).nullish(),
  detail: optional,
  automationOrigin: automationOriginSchema.nullish(),
});
const ledgerResult = z.object({ turn_id: identifier, status: identifier });
const queuedDelivery = z.object({
  item: z.object({ queue_id: identifier, status: identifier }),
  outcome: identifier,
  receipt: z
    .object({
      result: z.object({ turn_id: optional }).nullish(),
    })
    .nullish(),
});
const conversationPage = z.looseObject({
  cursor: z.int().nonnegative(),
  events: z.array(z.looseObject({ sequence: z.int().positive() })),
});

export function conversationOperations(
  service: ConversationService,
): OperationSource {
  const binding = service.scheduledRoute;
  const project = (
    entry: z.output<typeof conversationEvidence>,
  ): OperationSnapshot => {
    const links: OperationLink[] = [];
    link(links, "target", "conversation", binding, entry.conversationId);
    link(links, "parent", "conversation", binding, entry.parentConversationId);
    link(links, "turn", "turn", binding, entry.turnId);
    if (entry.kind === "queue" && entry.status === "accepted")
      link(links, "delivery", "delivery", binding, entry.ownerAttemptId);
    link(links, "target", "native_execution", binding, entry.executionId);
    for (const member of entry.memberOperationIds ?? [])
      link(links, "child", "conversation_operation", binding, member);
    const current =
      entry.kind === "native-start" && entry.executionId
        ? "accepted"
        : phase(entry.status);
    return {
      key: entry.key,
      phase: current,
      ownerState: entry.status,
      owner: { kind: entry.kind, id: entry.ownerOperationId, route: binding },
      externalId: entry.ownerAttemptId ?? undefined,
      admitted: ["accepted", "completed"].includes(entry.status),
      settled: finalPhase(current),
      result:
        entry.turnId || entry.kind === "queue" ? "pending" : "unsupported",
      links,
      detail: entry.detail ?? undefined,
      automationOrigin: entry.automationOrigin ?? undefined,
    };
  };
  const readTurn = async (view: OperationSnapshot) => {
    const conversation = view.links.find(
      ({ target }) => target.kind === "conversation",
    )?.target.id;
    const turn = view.links.find(({ target }) => target.kind === "turn")?.target
      .id;
    if (!conversation || !turn)
      throw new OperationViewError("not_found", "No turn is bound.");
    const value = await service.result(conversation, turn);
    const evidence = ledgerResult.parse(value);
    if (evidence.turn_id !== turn)
      throw new OperationViewError(
        "owner_conflict",
        "The owner returned another turn's result.",
      );
    return { value, status: evidence.status };
  };
  return {
    kind: "conversation",
    binding,
    automationOrigin: ({ key }) => service.operationOrigin(key),
    changes: (after, limit) =>
      adaptChanges(
        service.operationChanges(after, limit),
        conversationEvidence,
        project,
      ),
    async observe(view) {
      const receipt = await service.inspectOperation(view.key);
      const snapshot = project({
        ...receipt,
        key: receipt.operationId,
        detail: receipt.error?.code,
      });
      if (receipt.error?.code === "host_unavailable")
        throw new OperationViewError(
          "host_unavailable",
          "The manager host could not confirm this receipt.",
        );
      if (receipt.kind === "native-start" && receipt.executionId) {
        const { lifecycle } = z
          .object({ lifecycle: identifier })
          .parse(await service.inspectNative(receipt.executionId));
        const current =
          lifecycle === "stopped" || lifecycle === "exited"
            ? "completed"
            : phase(lifecycle);
        return {
          ...snapshot,
          ownerState: lifecycle,
          phase: current,
          settled: finalPhase(current),
        };
      }
      if (
        receipt.kind === "queue" &&
        receipt.status === "accepted" &&
        !receipt.turnId &&
        receipt.conversationId &&
        receipt.ownerAttemptId
      ) {
        const delivery = queuedDelivery.parse(
          await service.delivery(
            receipt.conversationId,
            receipt.ownerAttemptId,
          ),
        );
        if (delivery.item.queue_id !== receipt.ownerAttemptId)
          throw new OperationViewError(
            "owner_conflict",
            "The delivery belongs to another queue item.",
          );
        const turnId = delivery.receipt?.result?.turn_id;
        if (turnId) link(snapshot.links, "turn", "turn", binding, turnId);
        if (
          ["removed", "failed", "expired"].includes(delivery.item.status) &&
          !turnId
        )
          return {
            ...snapshot,
            ownerState: delivery.item.status,
            phase: delivery.item.status === "removed" ? "cancelled" : "failed",
            settled: true,
            result: "unsupported",
          };
      }
      if (
        !snapshot.links.some(({ relation }) => relation === "turn") ||
        !["send", "queue", "queue-dispatch"].includes(receipt.kind)
      )
        return snapshot;
      try {
        const { status } = await readTurn(snapshot);
        const current = phase(status);
        return {
          ...snapshot,
          phase: current,
          ownerState: status,
          settled: finalPhase(current),
          result: finalPhase(current) ? "available" : "pending",
        };
      } catch (error) {
        if (
          error instanceof Error &&
          "code" in error &&
          ["not_found", "result_unavailable", "turn_not_completed"].includes(
            String(error.code),
          )
        )
          return snapshot;
        throw error;
      }
    },
    async result(view) {
      return (await readTurn(view)).value;
    },
    async events(view, after, limit) {
      const raw = conversationPage.parse(
        await service.events(target(view, "conversation"), after),
      );
      if (raw.events.length <= limit) return raw;
      const events = raw.events.slice(0, limit);
      return {
        ...raw,
        events,
        cursor: events.at(-1)?.sequence ?? after,
        hasMore: true,
      };
    },
    canCancel(snapshot) {
      return snapshot.owner.kind === "native-start"
        ? snapshot.links.some(
            ({ target }) => target.kind === "native_execution",
          )
        : ["send", "queue", "queue-dispatch"].includes(snapshot.owner.kind) &&
            snapshot.links.some(({ target }) => target.kind === "turn");
    },
    async cancel(view, ownerKey) {
      if (view.owner.kind === "native-start") {
        requireAcceptance(
          await service.stopNative({
            operationId: ownerKey,
            executionId: target(view, "native_execution"),
          }),
        );
      } else if (
        ["send", "queue", "queue-dispatch"].includes(view.owner.kind)
      ) {
        requireAcceptance(
          await service.control({
            action: "interrupt",
            operationId: ownerKey,
            conversationId: target(view, "conversation"),
            turnId: target(view, "turn"),
          }),
        );
      } else
        throw new OperationViewError(
          "unsupported",
          "This conversation receipt has no cancellation control.",
        );
    },
  };
}

const workflowEvidence = z.object({
  key: identifier,
  operationId: identifier,
  ownerKey: identifier,
  jobId: optional,
  parentOperationId: optional,
  cancellationRequested: z.union([z.boolean(), z.int()]),
});

export function workflowOperations(control: WorkflowControl): OperationSource {
  const binding = control.operationBinding;
  function project(
    entry: z.output<typeof workflowEvidence>,
  ): OperationSnapshot {
    const links: OperationLink[] = [];
    link(links, "target", "runner_job", binding, entry.jobId);
    link(links, "target", "workflow_operation", binding, entry.operationId);
    link(
      links,
      "parent",
      "workflow_operation",
      binding,
      entry.parentOperationId,
    );
    return {
      key: entry.key,
      owner: { kind: "runner_submission", id: entry.ownerKey, route: binding },
      externalId: entry.jobId ?? undefined,
      phase: entry.jobId ? "accepted" : "pending",
      ownerState: entry.cancellationRequested
        ? "cancellation_requested"
        : entry.jobId
          ? "accepted"
          : "reserved",
      admitted: Boolean(entry.jobId),
      settled: false,
      result: "pending",
      links,
      automationOrigin: control.automationOrigin(entry.key),
    };
  }
  function continuationSnapshot(
    entry: z.output<typeof workflowEvidence>,
    observed?: NonNullable<
      Awaited<ReturnType<WorkflowControl["inspectRetainedContinuation"]>>
    >,
  ): OperationSnapshot {
    const links: OperationLink[] = [];
    const retained = observed?.continuation;
    link(
      links,
      "parent",
      "workflow_operation",
      binding,
      entry.parentOperationId,
    );
    link(links, "parent", "runner_job", binding, observed?.parent.externalId);
    link(links, "child", "runner_job", binding, retained?.child_id);
    const state = retained?.state ?? (entry.jobId ? "registered" : "pending");
    const current =
      state === "submitted"
        ? "completed"
        : state === "skipped"
          ? "cancelled"
          : ["registered", "ready"].includes(state)
            ? "waiting"
            : phase(state);
    return {
      key: entry.operationId,
      intentKey: entry.key,
      owner: {
        kind: "runner_continuation",
        id: entry.operationId,
        route: binding,
      },
      externalId: entry.jobId ?? undefined,
      phase: current,
      ownerState: state,
      admitted: Boolean(entry.jobId),
      settled: finalPhase(current),
      result: retained ? "available" : "pending",
      links,
    };
  }
  async function observeContinuation(id: string) {
    const observed = await control.inspectRetainedContinuation(id);
    if (!observed)
      throw new OperationViewError(
        "not_found",
        "The retained continuation is unavailable.",
      );
    return observed;
  }
  const isContinuation = (view: OperationSnapshot) =>
    view.owner.kind === "runner_continuation";
  return {
    kind: "workflow",
    binding,
    requiresLiveResult: true,
    automationOrigin: (view) =>
      control.automationOrigin(view.intentKey ?? view.key),
    changes: (after, limit) =>
      control
        .operationChanges(after, limit)
        .map(({ sequence, kind, evidence }) => {
          const entry = workflowEvidence.parse(JSON.parse(evidence));
          return {
            cursor: sequence,
            snapshot: kind.startsWith("workflow-continuation:")
              ? continuationSnapshot(entry)
              : project(entry),
          };
        }),
    async observe(view) {
      if (isContinuation(view)) {
        const observed = await observeContinuation(view.key);
        return continuationSnapshot(
          {
            ...observed.record,
            operationId: observed.record.id,
            jobId: observed.record.externalId,
          },
          observed,
        );
      }
      const looked = await control.lookup(view.key);
      if (!looked)
        throw new OperationViewError(
          "not_found",
          "The retained submission is unavailable.",
        );
      const { reference, job, cancellationRequested } = looked;
      const previous = view.links.filter(
        ({ relation }) => relation === "parent",
      );
      const snapshot = project({
        key: reference.key,
        operationId: reference.operationId,
        ownerKey: view.owner.id,
        jobId: reference.jobId,
        cancellationRequested,
      });
      const links = [...previous, ...snapshot.links];
      link(links, "attempt", "runner_attempt", binding, job?.attempt_id);
      const current = job
        ? phase(job.state)
        : cancellationRequested && view.cancellation?.state === "acknowledged"
          ? "cancelled"
          : "pending";
      if (job && job.submission.key !== view.owner.id)
        throw new OperationViewError(
          "owner_conflict",
          "Runner returned another submission's owner key.",
        );
      const effectOrigin =
        job?.control_sequence === undefined
          ? undefined
          : await control.workflowObservationOrigin(reference.key, job);
      return {
        ...snapshot,
        links,
        phase: current,
        ownerState: job?.state ?? snapshot.ownerState,
        ownerRevision: job?.updated_at,
        ownerSequence: job?.control_sequence,
        eventLineage: effectOrigin?.lineage,
        settled: finalPhase(current) || job?.state === "uncertain",
        reconcilable: job?.state === "uncertain" ? true : undefined,
        result:
          job && (finalPhase(current) || job.state === "uncertain")
            ? "available"
            : "pending",
      };
    },
    result: async (view) =>
      isContinuation(view)
        ? (await observeContinuation(view.key)).continuation
        : control.result(view.key),
    events: async (view, after, limit) => {
      if (!isContinuation(view))
        return control.events(view.key, { after, limit });
      const observed = await observeContinuation(view.key);
      const page = await control.events(observed.parent.key, { after, limit });
      const continuationId = observed.continuation?.id;
      return {
        ...page,
        events: page.events.filter(
          ({ kind, data }) =>
            kind.startsWith("continuation_") &&
            data !== null &&
            typeof data === "object" &&
            !Array.isArray(data) &&
            data.id === continuationId,
        ),
      };
    },
    canCancel: (view) =>
      !isContinuation(view) || Boolean(view.externalId && !view.settled),
    async cancel(view) {
      if (isContinuation(view)) {
        if (!view.externalId || view.owner.id !== view.key)
          throw new OperationViewError(
            "owner_conflict",
            "The continuation is not bound to this operation.",
          );
        await control.cancelRetainedContinuation(view.key, view.externalId);
        return;
      }
      await control.cancel(view.key);
    },
  };
}

const delegationEvidence = conversationEvidence.extend({
  assignmentId: optional,
  attemptId: optional,
  predecessorOperationId: optional,
});

export function delegationOperations(
  service: DelegationService,
  conversationBinding?: string,
): OperationSource {
  const binding = service.scheduledRoute;
  const project = (
    entry: z.output<typeof delegationEvidence>,
  ): OperationSnapshot => {
    const links: OperationLink[] = [];
    link(links, "target", "assignment", binding, entry.assignmentId);
    link(links, "attempt", "assignment_attempt", binding, entry.attemptId);
    link(
      links,
      "parent",
      "delegation_operation",
      binding,
      entry.predecessorOperationId,
    );
    if (conversationBinding) {
      link(
        links,
        "parent",
        "conversation",
        conversationBinding,
        entry.parentConversationId,
      );
      link(
        links,
        "child",
        "conversation",
        conversationBinding,
        entry.conversationId,
      );
      link(links, "turn", "turn", conversationBinding, entry.turnId);
    }
    const current = entry.assignmentId ? "accepted" : phase(entry.status);
    return {
      key: entry.key,
      phase: current,
      ownerState: entry.status,
      admitted: Boolean(entry.assignmentId),
      owner: { kind: "delegation", route: binding, id: entry.key },
      externalId: entry.assignmentId ?? undefined,
      settled: finalPhase(current),
      result: "pending",
      links,
      detail: entry.detail ?? undefined,
      automationOrigin: entry.automationOrigin ?? undefined,
    };
  };
  return {
    kind: "delegation",
    binding,
    automationOrigin: ({ key }) => service.operationOrigin(key),
    changes: (after, limit) =>
      adaptChanges(
        service.operationChanges(after, limit),
        delegationEvidence,
        project,
      ),
    async observe(view) {
      const receipt = await service.inspectOperation(view.key);
      const predecessor = view.links.find(
        ({ target }) => target.kind === "delegation_operation",
      )?.target.id;
      const snapshot = project({
        key: view.key,
        kind: "delegate",
        status: receipt.status,
        ownerOperationId: view.key,
        assignmentId: receipt.assignmentId,
        attemptId: receipt.attemptId,
        parentConversationId: receipt.parentConversationId,
        conversationId: receipt.childConversationId,
        turnId: receipt.turnId,
        predecessorOperationId: predecessor,
        detail: receipt.error?.code,
        automationOrigin: receipt.automationOrigin,
      });
      if (receipt.error?.code === "host_unavailable")
        throw new OperationViewError(
          "host_unavailable",
          "The assignment owner is unavailable.",
        );
      if (!receipt.assignmentId) return snapshot;
      const record = await service.inspect(receipt.assignmentId);
      if (record.attemptId !== receipt.attemptId)
        throw new OperationViewError(
          "owner_conflict",
          "The report belongs to a different attempt.",
        );
      const current =
        record.status === "completed" && !record.reportAccepted
          ? "waiting"
          : phase(record.status);
      link(
        snapshot.links,
        "report",
        "carrier_report",
        binding,
        record.carrierMessageId?.toString(),
      );
      return {
        ...snapshot,
        phase: current,
        ownerState: record.status,
        settled: finalPhase(current),
        eventLineage: record.cancellationLineage,
        result: record.reportAccepted ? "available" : "pending",
      };
    },
    result: (view) => service.result(target(view, "assignment")),
    events: (view, afterSequence, limit) =>
      service.events({
        assignmentId: target(view, "assignment"),
        afterSequence,
        limit,
      }),
    canCancel: (view) =>
      Boolean(
        view.externalId &&
          view.links.some(({ target }) => target.kind === "assignment_attempt"),
      ),
    async cancel(view, ownerKey) {
      requireAcceptance(
        await service.cancelAssignment({
          operationId: ownerKey,
          assignmentId: target(view, "assignment"),
          attemptId: target(view, "assignment_attempt"),
        }),
      );
    },
  };
}
