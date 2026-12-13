import {
  AutomationError,
  type AutomationInvocation,
  type AutomationObservation,
  type AutomationSource,
  type AutomationTarget,
  type AutomationTargetSpec,
} from "@conductor/automation";
import {
  ConversationError,
  type ConversationOperation,
  type ConversationService,
  startConversationSchema,
} from "@conductor/conversation";
import type { DelegationService } from "@conductor/delegation";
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
});
const conversationInput = startConversationSchema.omit({ operationId: true });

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
  return {
    state: active ? "active" : "settled",
    receipt: { reference, state },
  };
}

export function scheduledWorkflow(options: {
  control: Pick<WorkflowControl, "lookup" | "submit">;
  scope: string;
  route: string;
}): AutomationTarget {
  return {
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
    async inspect(invocation) {
      const view = await options.control.lookup(invocation.key);
      if (!view) return { state: "absent" };
      if (view.job)
        return workflowObservation(invocation, view.reference, view.job.state);
      if (view.cancellationRequested)
        return { state: "rejected", detail: "workflow_cancelled" };
      if (view.reference.jobId)
        return { state: "uncertain", detail: "runner_job_unavailable" };
      return { state: "absent" };
    },
    async admit(invocation) {
      const input = workflowInput.parse(invocation.target.input);
      try {
        const accepted = await options.control.submit({
          key: invocation.key,
          reference: input.definition,
          inputs: input.inputs,
          metadata: {
            "conductor.automation": {
              scope: invocation.scope,
              scheduleId: invocation.scheduleId,
              occurrenceId: invocation.occurrenceId,
              revision: invocation.revision,
              lineage: [
                ...(invocation.event?.lineage ?? []),
                invocation.scheduleId,
              ],
            },
          },
        });
        return workflowObservation(
          invocation,
          accepted.reference,
          accepted.job.state,
        );
      } catch (error) {
        if (
          (error instanceof WorkflowDefinitionError ||
            error instanceof RunnerError) &&
          [
            "definition_scope",
            "definition_not_found",
            "definition_digest_mismatch",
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
const originHistory = z.object({ lineage: z.array(z.uuid()).max(16) });

export function workflowSettlementSource(
  control: Pick<WorkflowControl, "lookup">,
  route: string,
): AutomationSource {
  return {
    validate(source) {
      return bindRoute(
        { ...source, input: workflowEventInput.parse(source.input) },
        route,
      );
    },
    async observe(source, checkpoint) {
      const input = workflowEventInput.parse(source.input);
      const view = await control.lookup(source.reference);
      if (!view?.job)
        return {
          checkpoint,
          events: [],
          ...(checkpoint && { gap: "runner_receipt_unavailable" }),
        };
      const { reference, job } = view;
      if (
        reference.route !== source.route ||
        reference.jobId !== input.jobId ||
        reference.key !== source.reference
      )
        throw new AutomationError(
          "owner_receipt",
          "Runner returned a different event-source job.",
        );
      if (["queued", "running", "uncertain"].includes(job.state))
        return { checkpoint, events: [] };
      const id = `${job.id}:${job.attempt_id ?? job.sequence}:${job.state}`;
      if (checkpoint === id) return { checkpoint, events: [] };
      const provenance = originHistory.safeParse(
        job.submission.metadata["conductor.automation"],
      );
      return {
        checkpoint: id,
        events: [
          {
            id,
            lineage: provenance.data?.lineage ?? [],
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
  };
}

export function conversationReceiptSource(
  conversations: Pick<
    ConversationService,
    "scheduledRoute" | "inspectOperation"
  >,
): AutomationSource {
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
        receipt = await conversations.inspectOperation(source.reference);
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
      if (receipt.operationId !== source.reference)
        throw new AutomationError(
          "owner_receipt",
          "The conversation service returned a different receipt.",
        );
      if (
        !["accepted", "completed", "failed", "unsupported"].includes(
          receipt.status,
        )
      )
        return { checkpoint, events: [] };
      const id = `${receipt.ownerOperationId}:${receipt.status}`;
      if (checkpoint === id) return { checkpoint, events: [] };
      return {
        checkpoint: id,
        events: [
          {
            id,
            lineage: [],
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
  };
}

const delegationEventInput = z.strictObject({
  attemptId: z.string().min(1).max(256),
});

export function delegationReportSource(
  service: Pick<DelegationService, "scheduledRoute" | "result">,
): AutomationSource {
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
        view = await service.result(source.reference);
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
      if (
        view.assignmentId !== source.reference ||
        view.attemptId !== delegationEventInput.parse(source.input).attemptId
      )
        throw new AutomationError(
          "owner_receipt",
          "The report does not belong to the pinned assignment attempt.",
        );
      if (!view.result) return { checkpoint, events: [] };
      const id = String(view.result.carrierMessageId);
      if (checkpoint === id) return { checkpoint, events: [] };
      return {
        checkpoint: id,
        events: [
          {
            id,
            lineage: [],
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
  };
}

const supervisorInput = z.strictObject({
  expectedRevision: z.int().positive(),
});

export function scheduledSupervision(
  service: Pick<
    SupervisionService,
    "inspectOperatorControl" | "operatorControl"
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
        const receipt = service.inspectOperatorControl(request);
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
    async admit(invocation) {
      const request = control(invocation);
      try {
        const receipt = service.operatorControl(request);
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
          error instanceof Error &&
          "code" in error &&
          typeof error.code === "string" &&
          ["revision_conflict", "state", "not_found"].includes(error.code)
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
      detail: operation.error?.code ?? operation.status,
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
  dispatcher: Pick<WorkDispatcher, "automationBinding" | "automationWake">,
): AutomationTarget {
  async function wake(
    { key, target }: AutomationInvocation,
    submit: boolean,
  ): Promise<AutomationObservation> {
    try {
      const receipt = await dispatcher.automationWake(
        target.reference,
        key,
        submit,
      );
      if (!receipt) return { state: "absent" };
      return { state: receipt.active ? "active" : "settled", receipt };
    } catch (error) {
      if (error instanceof WorkError && error.code === "schedule_cancelled")
        return { state: "rejected", detail: error.code };
      throw error;
    }
  }
  return {
    validate(target) {
      if (target.input !== undefined)
        throw new AutomationError(
          "target_input",
          "Use the approved Work dispatch policy key.",
        );
      return bindRoute(target, dispatcher.automationBinding(target.reference));
    },
    inspect: (invocation) => wake(invocation, false),
    admit: (invocation) => wake(invocation, true),
  };
}

export function scheduledConversation(
  service: Pick<
    ConversationService,
    "scheduledRoute" | "inspectScheduledStart" | "startScheduled"
  >,
): AutomationTarget {
  return {
    validate(target) {
      const input = conversationInput.parse(target.input);
      if (input.environmentId !== target.reference)
        throw new AutomationError(
          "target_scope",
          "The environment must match the scheduled conversation target.",
        );
      return bindRoute({ ...target, input }, service.scheduledRoute);
    },
    async inspect({ key }) {
      return launchObservation(key, await service.inspectScheduledStart(key));
    },
    async admit({ key, target }) {
      const launch = conversationInput.parse(target.input);
      try {
        return launchObservation(
          key,
          await service.startScheduled({ ...launch, operationId: key }),
        );
      } catch (error) {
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
