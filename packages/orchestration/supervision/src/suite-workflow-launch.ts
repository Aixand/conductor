import { createHash } from "node:crypto";
import { isAbsolute } from "node:path";
import { OperationJournal } from "@conductor/operations";
import {
  type JsonObject,
  localRunnerTransport,
  runnerJsonObject,
} from "@conductor/runner";
import { savedWorkflowReference } from "@conductor/workflow-definitions";
import { WorkflowControl } from "@conductor/workflows";
import { SupervisionError } from "./contracts.js";
import type { WorkflowLaunchOwner, WorkflowRun } from "./interventions.js";
import { openSuiteWorkflowLibrary } from "./suite-library.js";

const metadataField = "conductor.saved_workflow_ref";

export function suiteWorkflowLaunch(options: {
  directory: string;
  scope: string;
  socket?: string;
  prepare: (
    input: WorkflowRun & { title: string; workflow: JsonObject },
  ) => Promise<unknown>;
}): WorkflowLaunchOwner {
  async function use<T>(
    input: WorkflowRun,
    action: (owner: WorkflowControl) => Promise<T>,
  ) {
    const { socket } = options;
    if (!socket || !isAbsolute(socket))
      throw new SupervisionError(
        "runner_unavailable",
        "The local Suite Runner route is unavailable.",
      );
    const route = createHash("sha256").update(socket).digest("hex");
    if (route !== input.grant.runnerRoute)
      throw new SupervisionError(
        "owner_changed",
        "Recover this launch on the original Runner route.",
      );
    const journal = new OperationJournal(options.directory);
    try {
      return await action(
        new WorkflowControl({
          journal,
          scope: options.scope,
          route: {
            id: route,
            request: localRunnerTransport(socket),
            preserveSubmissionKeys: true,
          },
        }),
      );
    } finally {
      journal.close();
    }
  }

  function receipt(
    input: WorkflowRun,
    job: Awaited<ReturnType<WorkflowControl["submit"]>>["job"],
  ) {
    const reference = savedWorkflowReference.parse(
      job.submission.metadata[metadataField],
    );
    if (
      job.submission.key !== input.operationId ||
      reference.digest !== input.grant.reference.digest ||
      reference.scope !== input.grant.reference.scope ||
      reference.workflowId !== input.workflowId ||
      reference.revision !== input.revision
    )
      throw new SupervisionError(
        "owner_receipt",
        "The Runner job belongs to a different saved revision.",
      );
    return {
      kind: "workflow_launch",
      status: "completed",
      operationId: input.operationId,
      key: job.submission.key,
      jobId: job.id,
      reference,
    } as const;
  }

  return {
    lookup: (input) =>
      use(input, async (owner) => {
        const result = await owner.lookup(input.operationId);
        return result?.job ? receipt(input, result.job) : null;
      }),
    dispatch: (input, admit) =>
      use(input, async (owner) => {
        const store = openSuiteWorkflowLibrary();
        let saved: ReturnType<typeof store.library.resolve>;
        try {
          saved = store.library.resolve(input.grant.reference);
        } finally {
          store.close();
        }
        const workflow = runnerJsonObject.parse(
          await options.prepare({
            ...input,
            title: saved.title,
            workflow: saved.workflow,
          }),
        );
        if (!admit()) return null;
        const { job } = await owner.submit({
          key: input.operationId,
          workflow,
          inputs: input.inputs,
          metadata: {
            [metadataField]: saved.reference,
            workflowId: saved.id,
            title: saved.title,
          },
        });
        return receipt(input, job);
      }),
  };
}
