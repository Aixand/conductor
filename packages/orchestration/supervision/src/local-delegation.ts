import type { ConversationService } from "@conductor/conversation";
import type { DelegationService } from "@conductor/delegation";
import { delegationInterventionLineageSchema } from "@conductor/operations/sentinel";
import { SupervisionError } from "./contracts.js";
import type {
  DelegatedAttempt,
  DelegationActionOwner,
  DelegationActionReceipt,
  DelegationOperation,
} from "./interventions.js";
import { missing, type ObservationOwners } from "./sources.js";

export function localSupervisionDelegation(
  delegations: DelegationService,
  conversations: Pick<ConversationService, "delegationLaunch">,
) {
  const ownerRoute = delegations.scheduledRoute;

  function exact(target: DelegatedAttempt) {
    if (target.ownerRoute !== undefined && target.ownerRoute !== ownerRoute)
      throw new SupervisionError(
        "owner_changed",
        "Use the original delegation owner route.",
      );
    const binding = delegations.assignmentBinding(target.assignmentId);
    if (
      binding.attemptId !== target.attemptId ||
      (target.ownerConversationId !== undefined &&
        binding.parentConversationId !== target.ownerConversationId)
    )
      throw new SupervisionError(
        "scope",
        "Use the original delegation attempt and parent.",
      );
    return binding;
  }

  function verifyTarget({
    request,
    target,
    ownerConversationId,
  }: DelegationOperation) {
    if (request.kind === "delegate") return;
    if (
      !target ||
      target.assignmentId !== request.assignmentId ||
      target.attemptId !== request.attemptId ||
      exact(target).parentConversationId !== ownerConversationId
    )
      throw new SupervisionError(
        "scope",
        "The delegation action requires an exact attempt owned by its parent.",
      );
  }

  function launch(
    { operationId, ownerConversationId }: DelegationOperation,
    request: {
      objective: string;
      title?: string;
    },
  ) {
    return {
      ...conversations.delegationLaunch(ownerConversationId),
      operationId,
      objective: request.objective,
      title: request.title,
    };
  }

  function receipt(
    input: DelegationOperation,
    value: Pick<
      DelegationActionReceipt,
      "operationId" | "assignmentId" | "attemptId" | "error"
    > & { status: DelegationActionReceipt["status"] | "queued" },
  ): DelegationActionReceipt {
    return {
      kind: input.request.kind,
      operationId: value.operationId,
      status: value.status === "queued" ? "pending" : value.status,
      assignmentId: value.assignmentId,
      attemptId: value.attemptId,
      error: value.error,
      ownerConversationId: input.ownerConversationId,
      ownerRoute,
    };
  }

  const owner: DelegationActionOwner = {
    async interventionLineage(target) {
      exact(target);
      return delegationInterventionLineageSchema.parse(
        delegations.interventionLineage(target.assignmentId, target.attemptId),
      );
    },
    async lookup(input) {
      verifyTarget(input);
      const { request, operationId, ownerConversationId, automationOrigin } =
        input;
      const value =
        request.kind === "cancel_delegation"
          ? await delegations
              .inspectCancellation(operationId)
              .catch((error: unknown) => {
                if (!missing(error)) throw error;
                return null;
              })
          : await delegations.lookupSupervisedAssignment(
              request.kind === "delegate"
                ? {
                    ...launch(input, request),
                    parentConversationId: ownerConversationId,
                  }
                : {
                    ...launch(input, request),
                    assignmentId: request.assignmentId,
                    attemptId: request.attemptId,
                  },
              ownerConversationId,
              automationOrigin,
            );
      // Let the original mutation path validate whether an unresolved handoff
      // can be retried. That path rechecks the current evaluation authority.
      return value && value.status !== "pending" && value.status !== "uncertain"
        ? receipt(input, value)
        : null;
    },
    async dispatch(input, admit) {
      verifyTarget(input);
      const { request, operationId, ownerConversationId, automationOrigin } =
        input;
      if (request.kind === "delegate")
        return receipt(
          input,
          await delegations.assign(
            {
              ...launch(input, request),
              parentConversationId: ownerConversationId,
            },
            admit,
            automationOrigin,
          ),
        );
      const attempt = {
        assignmentId: request.assignmentId,
        attemptId: request.attemptId,
      };
      if (request.kind === "cancel_delegation")
        return receipt(
          input,
          await delegations.cancelAssignment(
            { operationId, ...attempt },
            admit,
            automationOrigin,
          ),
        );
      return receipt(
        input,
        await delegations.reassign(
          { ...launch(input, request), ...attempt },
          admit,
          automationOrigin,
        ),
      );
    },
  };

  const observations: NonNullable<ObservationOwners["delegations"]> = {
    inspect(assignmentId, target) {
      if (target) exact({ ...target, assignmentId });
      return delegations.inspect(assignmentId);
    },
    result(assignmentId, target) {
      if (target) {
        exact({ ...target, assignmentId });
        return delegations.resultForAttempt(assignmentId, target.attemptId);
      }
      return delegations.result(assignmentId);
    },
  };

  return { owner, observations };
}
