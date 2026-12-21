import { hash } from "@conductor/conversation/scope";
import { automationOriginMetadata } from "@conductor/operations";
import type { LocalWorkflowDefinitions } from "@conductor/workflow-definitions/local";
import {
  type WorkflowControl,
  workflowSupervisionMetadata,
} from "@conductor/workflows";
import { SupervisionError } from "./contracts.js";
import type { WorkflowLaunchOwner, WorkflowRun } from "./interventions.js";

const definitionField = "conductor.definition_ref";

export function localWorkflowLaunch(
  workflow: WorkflowControl,
  definitions: LocalWorkflowDefinitions,
  scope: string,
  route: string,
): WorkflowLaunchOwner {
  function definition({ reference, runnerRoute }: WorkflowRun["grant"]) {
    if (!("definitionId" in reference) || reference.scope !== scope)
      throw new SupervisionError(
        "definition_scope",
        "Use a published definition in this supervisor's workflow registry.",
      );
    if (runnerRoute !== route)
      throw new SupervisionError(
        "owner_changed",
        "Use the Runner route authorized by the workflow grant.",
      );
    return reference;
  }

  function source(input: WorkflowRun) {
    return {
      monitorId: input.monitorId,
      conversationId: input.conversationId,
      projectId: input.grant.projectId,
    };
  }

  function receipt(
    input: WorkflowRun,
    {
      reference: jobRef,
      job,
    }: Pick<
      Awaited<ReturnType<WorkflowControl["submit"]>>,
      "reference" | "job"
    >,
  ) {
    const reference = definition(input.grant);
    if (
      jobRef.key !== input.operationId ||
      jobRef.route !== route ||
      jobRef.jobId !== job.id ||
      hash(job.submission.metadata[definitionField] ?? null) !==
        hash(reference) ||
      hash(job.submission.metadata[workflowSupervisionMetadata] ?? null) !==
        hash(source(input)) ||
      (input.automationOrigin &&
        hash(job.submission.metadata[automationOriginMetadata] ?? null) !==
          hash(input.automationOrigin)) ||
      hash(job.submission.inputs) !== hash(input.inputs)
    )
      throw new SupervisionError(
        "owner_receipt",
        "The Runner job belongs to a different supervised submission.",
      );
    return {
      kind: "workflow_launch",
      status: "completed",
      operationId: input.operationId,
      key: input.operationId,
      jobId: job.id,
      reference,
    } as const;
  }

  return {
    validateGrant(grant) {
      definitions.assertActive([definition(grant)]);
    },
    async lookup(input) {
      definition(input.grant);
      const result = await workflow.lookup(input.operationId);
      return result?.job
        ? receipt(input, { reference: result.reference, job: result.job })
        : null;
    },
    async dispatch(input, admit) {
      const reference = definition(input.grant);
      const { capabilities } = await workflow.health();
      const admission = capabilities.workflow_definition_admission;
      if (!Array.isArray(admission) || !admission.includes(1))
        throw new SupervisionError(
          "definition_unavailable",
          "Enable workflow definition admission on this Runner.",
        );
      return receipt(
        input,
        await workflow.submit(
          {
            key: input.operationId,
            reference,
            inputs: input.inputs,
          },
          {
            admit,
            supervision: source(input),
            automation: input.automationOrigin,
          },
        ),
      );
    },
  };
}
