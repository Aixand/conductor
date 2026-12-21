import {
  type AutomationDispatchAuthority,
  AutomationError,
  type AutomationInvocation,
  type AutomationObservation,
  type AutomationSource,
  type AutomationTarget,
  type AutomationTargetSpec,
  automationOrigin,
} from "@conductor/automation";
import {
  ConversationError,
  type ConversationOperation,
  type ConversationService,
  startConversationSchema,
} from "@conductor/conversation";
import type { DelegationService } from "@conductor/delegation";
import {
  automationOriginMetadata,
  automationOriginSchema,
} from "@conductor/operations";
import {
  emergencyCapacityMetadata,
  emergencyCapacitySchema,
  SentinelPolicyError,
} from "@conductor/operations/sentinel";
import { RunnerError, runnerJsonObject } from "@conductor/runner";
import type { SupervisionService } from "@conductor/supervision";
import { type WorkDispatcher, WorkError } from "@conductor/work";
import {
  definitionReferenceSchema,
  WorkflowDefinitionError,
} from "@conductor/workflow-definitions";
import type {
  WorkflowControl,
  WorkflowJobReference,
} from "@conductor/workflows";
import { z } from "zod";

const workflowInput = z.strictObject({
  definition: definitionReferenceSchema,
  inputs: runnerJsonObject.default({}),
  emergency_capacity: emergencyCapacitySchema.optional(),
});
const conversationInput = startConversationSchema.omit({ operationId: true });

function checkBeforeHandoff(authority?: AutomationDispatchAuthority) {
  const budget = authority?.checkBudgetBeforeHandoff;
  const source = authority?.checkSourceBeforeHandoff;
  if (!source) return budget;
  return async () => {
    await budget?.();
    if (!(await source()))
      throw new AutomationError(
        "authority_revoked",
        "The scheduled event source lost authority before owner handoff.",
      );
  };
}

function bindRoute(target: AutomationTargetSpec, route: string) {
  if (target.route && target.route !== route)
    throw new AutomationError(
      "owner_changed",
      "This operation belongs to a different owner route.",
    );
  return { ...target, route };
}

function workflowObservation(
  invocation: AutomationInvocation,
  reference: WorkflowJobReference,
  state: string,
): AutomationObservation {
  if (
    reference.key !== invocation.key ||
    reference.route !== invocation.target.route ||
    !reference.jobId
  )
    throw new AutomationError(
      "owner_receipt",
      "Runner returned an unrelated job reference.",
    );
  const active = ["queued", "running", "uncertain"].includes(state);
  const receipt = { reference, state };
  if (active) return { state: "active", receipt };
  return {
    state: "settled",
    receipt,
    outcome:
      state === "failed"
        ? "failed"
        : state === "completed"
          ? undefined
          : "ignored",
  };
}

const incidentReceipt = z.object({
  reference: z.object({
    key: z.string(),
    route: z.string(),
    jobId: z.string(),
    runDecisionId: z.string(),
  }),
});

export function scheduledWorkflow(options: {
  control: Pick<WorkflowControl, "lookup" | "submit"> &
    Partial<
      Pick<
        WorkflowControl,
        | "inspectActiveRunIncident"
        | "supportsUsageExtensions"
        | "withdrawPendingBudget"
        | "expireUnsubmitted"
      >
    >;
  scope: string;
  route: string;
}): AutomationTarget {
  const inspectRunIncident = options.control.supportsUsageExtensions
    ? options.control.inspectActiveRunIncident?.bind(options.control)
    : undefined;
  const expireUnsubmitted = options.control.expireUnsubmitted?.bind(
    options.control,
  );
  const inspect: AutomationTarget["inspect"] = async (invocation) => {
    const view = await options.control.lookup(invocation.key);
    if (!view) return { state: "absent" };
    if (view.job)
      return workflowObservation(invocation, view.reference, view.job.state);
    if (view.cancellationRequested)
      return {
        state: "rejected",
        detail: "workflow_cancelled",
        outcome: "ignored",
      };
    if (view.reference.jobId)
      return { state: "uncertain", detail: "runner_job_unavailable" };
    return { state: "absent" };
  };
  const settleUnsubmitted = expireUnsubmitted
    ? async (invocation: AutomationInvocation) => {
        await expireUnsubmitted(invocation.key);
        return inspect(invocation);
      }
    : undefined;
  return {
    ...(inspectRunIncident
      ? {
          async inspectRunIncident(invocation, receipt, kind) {
            const retained = incidentReceipt.safeParse(receipt);
            if (!retained.success) return null;
            const { reference } = retained.data;
            if (
              reference.key !== invocation.key ||
              reference.route !== invocation.target.route
            )
              return null;
            const incident = await inspectRunIncident(
              invocation.key,
              reference.jobId,
              kind,
            );
            if (
              !incident ||
              incident.kind !== kind ||
              incident.decision_id !== reference.runDecisionId
            )
              return null;
            const costOverrun = incident.usage?.find(
              ({ metric }) => metric === "cost",
            );
            return {
              id: incident.id,
              runDecisionId: incident.decision_id,
              costOverrun,
            };
          },
        }
      : {}),
    ...(settleUnsubmitted
      ? {
          expireUnsubmitted: settleUnsubmitted,
          settleUnsubmittedBudgetHandoff: settleUnsubmitted,
        }
      : {}),
    ...(options.control.withdrawPendingBudget
      ? {
          withdrawPendingBudget: (invocation: AutomationInvocation) =>
            options.control.withdrawPendingBudget?.(invocation.key) ??
            Promise.resolve(),
        }
      : {}),
    workflowDigest(target) {
      const input = workflowInput.safeParse(target.input);
      if (!input.success || target.route !== options.route) return null;
      const { definition } = input.data;
      return definition.scope === options.scope &&
        definition.definitionId === target.reference
        ? definition.digest
        : null;
    },
    validate(target) {
      const input = workflowInput.parse(target.input);
      if (
        input.definition.definitionId !== target.reference ||
        input.definition.scope !== options.scope
      )
        throw new AutomationError(
          "target_scope",
          "The workflow definition must match this target and workspace.",
        );
      return bindRoute({ ...target, input }, options.route);
    },
    inspect,
    async admit(invocation, authority) {
      const input = workflowInput.parse(invocation.target.input);
      try {
        const accepted = await options.control.submit(
          {
            key: invocation.key,
            reference: input.definition,
            inputs: input.inputs,
            metadata: {
              ...(input.emergency_capacity
                ? { [emergencyCapacityMetadata]: input.emergency_capacity }
                : {}),
            },
          },
          {
            admit: authority?.admit ?? (() => true),
            admissionDeadline: authority?.admissionDeadline,
            checkBeforeHandoff: checkBeforeHandoff(authority),
            automation: automationOrigin(invocation),
          },
        );
        return workflowObservation(
          invocation,
          accepted.reference,
          accepted.job.state,
        );
      } catch (error) {
        if (
          authority &&
          error instanceof RunnerError &&
          error.code === "authority_revoked" &&
          z.object({ sealed: z.literal(true) }).safeParse(error.details).success
        )
          return { state: "rejected", detail: "event_source_revoked" };
        if (
          (error instanceof WorkflowDefinitionError ||
            error instanceof RunnerError) &&
          [
            "definition_scope",
            "definition_not_found",
            "definition_digest_mismatch",
            "definition_retired",
          ].includes(error.code)
        )
          return { state: "rejected", detail: error.code };
        throw error;
      }
    },
  };
}

const workflowEventInput = z.strictObject({
  jobId: z.string().min(1).max(128),
});
export function workflowSettlementSource(
  control: Pick<WorkflowControl, "lookup"> &
    Partial<
      Pick<WorkflowControl, "automationOrigin" | "workflowObservationOrigin">
    >,
  route: string,
): AutomationSource {
  const read = async (source: AutomationTargetSpec) => {
    const input = workflowEventInput.parse(source.input);
    if (source.route !== route)
      throw new AutomationError(
        "owner_changed",
        "The workflow event belongs to a different Runner route.",
      );
    const view = await control.lookup(source.reference);
    if (!view?.job) return undefined;
    const { reference, job } = view;
    if (
      reference.route !== route ||
      reference.jobId !== input.jobId ||
      reference.key !== source.reference
    )
      throw new AutomationError(
        "owner_receipt",
        "Runner returned a different event-source job.",
      );
    const id = ["queued", "running", "uncertain"].includes(job.state)
      ? undefined
      : `${job.id}:${job.attempt_id ?? job.sequence}:${job.state}${job.control_sequence === undefined ? "" : `:${job.control_sequence}`}`;
    return { reference, job, id };
  };
  return {
    validate(source) {
      return bindRoute(
        { ...source, input: workflowEventInput.parse(source.input) },
        route,
      );
    },
    async observe(source, checkpoint) {
      const view = await read(source);
      if (!view)
        return {
          checkpoint,
          events: [],
          ...(checkpoint && { gap: "runner_receipt_unavailable" }),
        };
      const { reference, job, id } = view;
      if (!id || checkpoint === id) return { checkpoint, events: [] };
      const retained = control.workflowObservationOrigin
        ? await control.workflowObservationOrigin(reference.key, job)
        : control.automationOrigin?.(reference.key);
      const legacy = automationOriginSchema.safeParse(
        job.submission.metadata[automationOriginMetadata],
      ).data;
      const provenance =
        retained ??
        (legacy && reference.key === `automation:${legacy.occurrenceId}`
          ? legacy
          : undefined);
      return {
        checkpoint: id,
        events: [
          {
            id,
            lineage: provenance?.lineage ?? [],
            data: {
              jobId: job.id,
              key: reference.key,
              state: job.state,
              result: job.result,
            },
          },
        ],
      };
    },
    async authorizeDispatch(source, eventId) {
      try {
        return (await read(source))?.id === eventId;
      } catch (error) {
        if (
          (error instanceof RunnerError && error.code === "policy_denied") ||
          (error instanceof AutomationError &&
            ["owner_changed", "owner_receipt"].includes(error.code))
        )
          return false;
        throw error;
      }
    },
  };
}

export function conversationReceiptSource(
  conversations: Pick<
    ConversationService,
    "scheduledRoute" | "inspectOperation"
  >,
): AutomationSource {
  const states = ["accepted", "completed", "failed", "unsupported"];
  const read = async (source: AutomationTargetSpec) => {
    if (source.route !== conversations.scheduledRoute)
      throw new AutomationError(
        "owner_changed",
        "The event belongs to a different conversation route.",
      );
    const receipt = await conversations.inspectOperation(source.reference);
    if (receipt.operationId !== source.reference)
      throw new AutomationError(
        "owner_receipt",
        "The conversation service returned a different receipt.",
      );
    return receipt;
  };
  return {
    validate(source) {
      if (source.input !== undefined)
        throw new AutomationError(
          "source_input",
          "A conversation receipt source accepts its operation ID.",
        );
      return bindRoute(source, conversations.scheduledRoute);
    },
    async observe(source, checkpoint) {
      let receipt: ConversationOperation;
      try {
        receipt = await read(source);
      } catch (error) {
        if (
          error instanceof Error &&
          "code" in error &&
          error.code === "not_found"
        )
          return {
            checkpoint,
            events: [],
            ...(checkpoint && { gap: "conversation_receipt_unavailable" }),
          };
        throw error;
      }
      if (!states.includes(receipt.status)) return { checkpoint, events: [] };
      const id = `${receipt.ownerOperationId}:${receipt.status}`;
      if (checkpoint === id) return { checkpoint, events: [] };
      return {
        checkpoint: id,
        events: [
          {
            id,
            lineage: receipt.automationOrigin?.lineage ?? [],
            data: {
              operationId: receipt.operationId,
              kind: receipt.kind,
              status: receipt.status,
              conversationId: receipt.conversationId,
              turnId: receipt.turnId,
            },
          },
        ],
      };
    },
    async authorizeDispatch(source, eventId) {
      try {
        const receipt = await read(source);
        // The captured phase belongs to the same operation after it settles.
        return states.some(
          (status) => eventId === `${receipt.ownerOperationId}:${status}`,
        );
      } catch (error) {
        if (
          (error instanceof SentinelPolicyError &&
            error.code === "policy_denied") ||
          ((error instanceof AutomationError ||
            error instanceof ConversationError) &&
            ["not_found", "owner_changed", "owner_receipt"].includes(
              error.code,
            ))
        )
          return false;
        throw error;
      }
    },
  };
}

const delegationEventInput = z.strictObject({
  attemptId: z.string().min(1).max(256),
});

export function delegationReportSource(
  service: Pick<DelegationService, "scheduledRoute" | "resultForAttempt">,
): AutomationSource {
  const read = async (source: AutomationTargetSpec) => {
    const { attemptId } = delegationEventInput.parse(source.input);
    if (source.route !== service.scheduledRoute)
      throw new AutomationError(
        "owner_changed",
        "The report belongs to a different delegation route.",
      );
    const view = await service
      .resultForAttempt(source.reference, attemptId)
      .catch((error) => {
        if (
          error instanceof ConversationError &&
          error.code === "receipt_mismatch"
        )
          throw new AutomationError("owner_receipt", error.message);
        throw error;
      });
    if (view.assignmentId !== source.reference || view.attemptId !== attemptId)
      throw new AutomationError(
        "owner_receipt",
        "The report does not belong to the pinned assignment attempt.",
      );
    return view;
  };
  return {
    validate(source) {
      return bindRoute(
        { ...source, input: delegationEventInput.parse(source.input) },
        service.scheduledRoute,
      );
    },
    async observe(source, checkpoint) {
      let view: Awaited<ReturnType<DelegationService["result"]>>;
      try {
        view = await read(source);
      } catch (error) {
        if (
          error instanceof Error &&
          "code" in error &&
          error.code === "not_found"
        )
          return {
            checkpoint,
            events: [],
            ...(checkpoint && { gap: "delegated_report_unavailable" }),
          };
        throw error;
      }
      if (!view.result) return { checkpoint, events: [] };
      const id = String(view.result.carrierMessageId);
      if (checkpoint === id) return { checkpoint, events: [] };
      return {
        checkpoint: id,
        events: [
          {
            id,
            lineage: view.automationOrigin?.lineage ?? [],
            data: {
              assignmentId: view.assignmentId,
              attemptId: view.attemptId,
              outcome: view.result.outcome,
              report: view.result.report,
              carrierMessageId: view.result.carrierMessageId,
            },
          },
        ],
      };
    },
    async authorizeDispatch(source, eventId) {
      try {
        const { result } = await read(source);
        return result !== null && String(result.carrierMessageId) === eventId;
      } catch (error) {
        if (
          (error instanceof SentinelPolicyError &&
            error.code === "policy_denied") ||
          ((error instanceof AutomationError ||
            error instanceof ConversationError) &&
            ["not_found", "owner_changed", "owner_receipt"].includes(
              error.code,
            ))
        )
          return false;
        throw error;
      }
    },
  };
}

const supervisorInput = z.strictObject({
  expectedRevision: z.int().positive(),
});

export function scheduledSupervision(
  service: Pick<
    SupervisionService,
    "inspectOperatorControl" | "applyOperatorControl"
  >,
  route: string,
): AutomationTarget {
  const control = ({ key, target }: AutomationInvocation) => ({
    name: "wake" as const,
    key,
    monitorId: target.reference,
    ...supervisorInput.parse(target.input),
  });
  return {
    validate(target) {
      z.uuid().parse(target.reference);
      return bindRoute(
        { ...target, input: supervisorInput.parse(target.input) },
        route,
      );
    },
    async inspect(invocation) {
      const request = control(invocation);
      try {
        const receipt = service.inspectOperatorControl(
          request,
          automationOrigin(invocation),
        );
        return receipt
          ? {
              state: "settled",
              receipt: {
                ...receipt,
                monitorId: request.monitorId,
                operationId: request.key,
              },
            }
          : { state: "absent" };
      } catch (error) {
        if (
          error instanceof Error &&
          "code" in error &&
          error.code === "not_found"
        )
          return { state: "rejected", detail: error.code };
        throw error;
      }
    },
    async admit(invocation, authority) {
      const request = control(invocation);
      try {
        const receipt = await service.applyOperatorControl(
          request,
          authority?.admit,
          automationOrigin(invocation),
          checkBeforeHandoff(authority),
        );
        return {
          state: "settled",
          receipt: {
            ...receipt,
            monitorId: request.monitorId,
            operationId: request.key,
          },
        };
      } catch (error) {
        if (
          authority &&
          error instanceof Error &&
          "code" in error &&
          error.code === "authority_revoked"
        )
          return { state: "rejected", detail: "event_source_revoked" };
        if (
          error instanceof Error &&
          "code" in error &&
          typeof error.code === "string" &&
          ["revision_conflict", "state", "not_found", "wake_limit"].includes(
            error.code,
          )
        )
          return { state: "rejected", detail: error.code };
        throw error;
      }
    },
  };
}

function launchObservation(
  key: string,
  operation: ConversationOperation | null,
): AutomationObservation {
  if (!operation) return { state: "absent" };
  if (operation.operationId !== key || operation.kind !== "start")
    throw new AutomationError(
      "owner_receipt",
      "The conversation service returned an unrelated launch.",
    );
  if (operation.status === "failed" || operation.status === "unsupported")
    return {
      state: "rejected",
      detail:
        operation.error?.code === "authority_revoked"
          ? "event_source_revoked"
          : (operation.error?.code ?? operation.status),
    };
  if (operation.status === "completed" && operation.conversationId)
    return {
      state: "settled",
      receipt: {
        operationId: operation.operationId,
        ownerOperationId: operation.ownerOperationId,
        conversationId: operation.conversationId,
      },
    };
  return {
    state: "uncertain",
    detail: operation.error?.code ?? "conversation_launch_unconfirmed",
  };
}

export function scheduledWork(
  dispatcher: Pick<WorkDispatcher, "automationBinding" | "automationWake"> &
    Partial<
      Pick<
        WorkDispatcher,
        "supportsAutomationRunIncidents" | "inspectAutomationRunIncidents"
      >
    >,
): AutomationTarget {
  async function wake(
    invocation: AutomationInvocation,
    submit: boolean,
    canDispatch?: () => boolean,
    admissionDeadline?: number,
    admission?: Parameters<WorkDispatcher["automationWake"]>[6],
  ): Promise<AutomationObservation> {
    const { key, target } = invocation;
    try {
      const receipt = await dispatcher.automationWake(
        target.reference,
        key,
        submit,
        canDispatch,
        admissionDeadline,
        automationOrigin(invocation),
        admission,
      );
      if (!receipt) return { state: "absent" };
      const {
        admissionExpired,
        admissionDeadline: retainedDeadline,
        pendingAdmission,
        budgetGuarded,
        pendingBudgetHandoff,
        accepted,
        ...retained
      } = receipt;
      const skipped = z
        .object({
          reason: z.enum(["event_source_revoked", "admission_expired"]),
        })
        .safeParse(retained.receipt);
      if (
        admissionExpired ||
        (retained.state === "skipped" &&
          skipped.data?.reason === "admission_expired")
      )
        return {
          state: "rejected",
          detail: "admission_expired",
          admissionDeadline: retainedDeadline ?? undefined,
        };
      if (retained.state === "skipped" && skipped.success)
        return { state: "rejected", detail: skipped.data.reason };
      if (pendingBudgetHandoff)
        return {
          state: "uncertain",
          detail: "work_budget_handoff_pending",
          ...(accepted && { receipt: retained }),
        };
      if (budgetGuarded && admission?.closeUnsubmitted && !accepted)
        return { state: "rejected", detail: admission.closeUnsubmitted };
      if (pendingAdmission)
        return { state: "uncertain", detail: "work_admission_pending" };
      return {
        state: retained.active ? "active" : "settled",
        receipt: retained,
      };
    } catch (error) {
      if (error instanceof WorkError && error.code === "schedule_cancelled")
        return { state: "rejected", detail: error.code, outcome: "ignored" };
      throw error;
    }
  }
  const inspectRunIncidents =
    dispatcher.inspectAutomationRunIncidents?.bind(dispatcher);
  return {
    ...(inspectRunIncidents && {
      supportsRunIncidents: (target: AutomationTargetSpec) =>
        dispatcher.supportsAutomationRunIncidents?.(target.reference) === true,
      async inspectRunIncidents(invocation, receipt, kind) {
        const { key, target } = invocation;
        const exact = z.object({
          operationId: z.literal(key),
          policyKey: z.literal(target.reference),
        });
        if (
          !exact.safeParse(receipt).success ||
          dispatcher.automationBinding(target.reference) !== target.route
        )
          return { incidents: [], complete: false };
        return inspectRunIncidents(target.reference, key, kind);
      },
    }),
    validate(target) {
      if (target.input !== undefined)
        throw new AutomationError(
          "target_input",
          "Use the approved Work dispatch policy key.",
        );
      return bindRoute(target, dispatcher.automationBinding(target.reference));
    },
    inspect: (invocation, deadline, budgetGuarded) =>
      wake(invocation, false, undefined, deadline, { budgetGuarded }),
    admit: (invocation, authority) =>
      wake(invocation, true, authority?.admit, authority?.admissionDeadline, {
        ...(authority?.checkBudgetBeforeHandoff
          ? { checkBudgetBeforeHandoff: checkBeforeHandoff(authority) }
          : { checkSourceBeforeHandoff: authority?.checkSourceBeforeHandoff }),
      }),
    expireUnsubmitted: (invocation) => wake(invocation, false),
    revokeUnsubmitted: (invocation) =>
      wake(invocation, true, () => false, undefined, {
        closeUnsubmitted: "event_source_revoked",
      }),
    settleUnsubmittedBudgetHandoff: (invocation) =>
      wake(invocation, false, undefined, undefined, {
        closeUnsubmitted: "automation_project_budget_reached",
      }),
    settleUnsubmittedIncidentHandoff: (invocation) =>
      wake(invocation, false, undefined, undefined, {
        closeUnsubmitted: "verified_run_incident",
      }),
  };
}

export function scheduledConversation(
  service: Pick<
    ConversationService,
    | "scheduledRoute"
    | "inspectScheduledStart"
    | "startScheduled"
    | "revokeScheduledStart"
  > &
    Partial<
      Pick<ConversationService, "conversationHandoff" | "conversationTemplate">
    >,
): AutomationTarget {
  const launch = ({ key, target }: AutomationInvocation) => ({
    ...conversationInput.parse(target.input),
    operationId: key,
  });
  const revoke = async (
    invocation: AutomationInvocation,
  ): Promise<AutomationObservation> => {
    const observed = await service.revokeScheduledStart(
      launch(invocation),
      automationOrigin(invocation),
    );
    return observed
      ? launchObservation(invocation.key, observed)
      : { state: "rejected", detail: "event_source_revoked" };
  };
  return {
    conversationTemplate(target) {
      return service.conversationTemplate?.(
        conversationInput.parse(target.input),
      );
    },
    conversationHandoff(invocation) {
      return service.conversationHandoff?.(launch(invocation));
    },
    validate(target) {
      const input = conversationInput.parse(target.input);
      if (input.environmentId !== target.reference)
        throw new AutomationError(
          "target_scope",
          "The environment must match the scheduled conversation target.",
        );
      return bindRoute({ ...target, input }, service.scheduledRoute);
    },
    async inspect(invocation) {
      return launchObservation(
        invocation.key,
        await service.inspectScheduledStart(invocation.key, {
          input: launch(invocation),
          origin: automationOrigin(invocation),
        }),
      );
    },
    revokeUnsubmitted: revoke,
    settleUnsubmittedBudgetHandoff: revoke,
    async admit(invocation, authority) {
      try {
        return launchObservation(
          invocation.key,
          await service.startScheduled(
            launch(invocation),
            authority?.admit,
            automationOrigin(invocation),
            checkBeforeHandoff(authority),
            authority?.startAuthorityId,
          ),
        );
      } catch (error) {
        if (
          authority &&
          (error instanceof ConversationError ||
            error instanceof AutomationError) &&
          error.code === "authority_revoked"
        )
          return revoke(invocation);
        if (
          error instanceof ConversationError &&
          error.code === "workspace_scope"
        )
          return { state: "rejected", detail: error.code };
        throw error;
      }
    },
  };
}
