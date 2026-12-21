import { createHash } from "node:crypto";
import { isAbsolute } from "node:path";
import {
  automationOriginMetadata,
  canonicalDigest,
} from "@conductor/operations";
import { type JsonObject, runnerJsonObject } from "@conductor/runner";
import { savedWorkflowReference } from "@conductor/workflow-definitions";
import {
  savedWorkflowMetadata,
  type WorkflowControl,
} from "@conductor/workflows";
import { openLocalWorkflowControl } from "@conductor/workflows/local";
import { z } from "zod";
import { SupervisionError } from "./contracts.js";
import type {
  WorkflowInterventionOwner,
  WorkflowLaunchOwner,
  WorkflowRun,
} from "./interventions.js";
import {
  openSuiteWorkflowLibrary,
  requireSavedWorkflowAdmission,
  runSuiteWorkflowLibrary,
} from "./suite-library.js";

type SavedRun = Extract<WorkflowRun, { workflowId: string }>;

type ReconciliationCursor = {
  jobs: number;
  notices: { runs: number; notices: number };
};

export const suiteSavedContinuation = z.strictObject({
  name: z.literal("workflow-continue-saved"),
  key: z.string().min(1).max(256),
  parentKey: z.string().min(1).max(256),
  parentJobId: z.string().min(1).max(100),
  sourceChatId: z.uuid(),
  projectId: z.uuid(),
  reference: savedWorkflowReference,
  inputs: runnerJsonObject.default({}),
  inputMap: z.record(z.string(), z.string().max(2000)).default({}),
});

export async function continueSuiteSavedWorkflow(
  request: z.output<typeof suiteSavedContinuation>,
  options: {
    directory: string;
    scope: string;
    socket?: string;
    prepare: (input: {
      operationId: string;
      sourceChatId: string;
      projectId: string;
      title: string;
      workflow: JsonObject;
      inputs: JsonObject;
    }) => Promise<unknown>;
  },
) {
  const { socket, directory, scope } = options;
  if (!socket || !isAbsolute(socket))
    throw new SupervisionError(
      "runner_unavailable",
      "The local Suite Runner route is unavailable.",
    );
  const { reference } = request;
  const saved = z
    .object({
      reference: savedWorkflowReference,
      title: z.string(),
      workflow: runnerJsonObject,
    })
    .parse(
      await runSuiteWorkflowLibrary(
        {
          name: "workflow-get",
          workflowId: reference.workflowId,
          revision: reference.revision,
        },
        directory,
      ),
    );
  if (
    saved.reference.scope !== reference.scope ||
    saved.reference.digest !== reference.digest
  )
    throw new SupervisionError(
      "definition_digest_mismatch",
      "The selected saved revision changed.",
    );
  const registry = openSuiteWorkflowLibrary();
  let host: ReturnType<typeof openLocalWorkflowControl> | undefined;
  try {
    host = openLocalWorkflowControl({
      directory,
      scope,
      route: {
        id: createHash("sha256").update(socket).digest("hex"),
        socket,
        preserveSubmissionKeys: true,
      },
      runnerBudgetScope: process.env.CONDUCTOR_WORKFLOW_SCOPE,
      reconcileInBackground: false,
    });
    const retained = host.control.referenceForId(request.parentJobId);
    if (retained?.key !== request.parentKey)
      await host.control.adoptRetained({
        key: request.parentKey,
        jobId: request.parentJobId,
      });
    const workflow = runnerJsonObject.parse(
      await options.prepare({
        operationId: request.key,
        sourceChatId: request.sourceChatId,
        projectId: request.projectId,
        title: saved.title,
        workflow: saved.workflow,
        inputs: request.inputs,
      }),
    );
    return await host.control.continue(
      request.parentKey,
      {
        key: request.key,
        input_map: request.inputMap,
        target: {
          key: request.key,
          workflow,
          inputs: request.inputs,
          metadata: { workflowId: reference.workflowId, title: saved.title },
        },
      },
      {
        reference,
        registry: registry.library.registry,
        assertActive: () => registry.library.assertActive(reference),
        retainExecutable: (fingerprint) =>
          registry.library.recordExecutable(reference, fingerprint),
      },
    );
  } finally {
    host?.close();
    registry.close();
  }
}

export function suiteWorkflowLaunch(options: {
  directory: string;
  scope: string;
  socket?: string;
  prepare: (
    input: Omit<SavedRun, "automationOrigin"> & {
      title: string;
      workflow: JsonObject;
    },
  ) => Promise<unknown>;
}) {
  const { socket } = options;
  const route =
    socket && isAbsolute(socket)
      ? { id: createHash("sha256").update(socket).digest("hex"), socket }
      : undefined;
  let host: ReturnType<typeof openLocalWorkflowControl> | undefined;
  function open() {
    if (!route)
      throw new SupervisionError(
        "runner_unavailable",
        "The local Suite Runner route is unavailable.",
      );
    host ??= openLocalWorkflowControl({
      directory: options.directory,
      scope: options.scope,
      runnerBudgetScope: process.env.CONDUCTOR_WORKFLOW_SCOPE,
      route: { ...route, preserveSubmissionKeys: true },
      reconcileInBackground: false,
    });
    return host;
  }

  async function use<T>(
    input: WorkflowRun,
    action: (owner: WorkflowControl, request: SavedRun) => Promise<T>,
  ) {
    if (!("workflowId" in input))
      throw new SupervisionError(
        "scope",
        "Suite supervision requires a Suite saved workflow reference.",
      );
    if (route && route.id !== input.grant.runnerRoute)
      throw new SupervisionError(
        "owner_changed",
        "Recover this launch on the original Runner route.",
      );
    return action(open().control, input);
  }

  function receipt(
    input: SavedRun,
    job: Awaited<ReturnType<WorkflowControl["submit"]>>["job"],
  ) {
    const reference = savedWorkflowReference.parse(
      job.submission.metadata[savedWorkflowMetadata],
    );
    if (
      job.submission.key !== input.operationId ||
      canonicalDigest(
        job.submission.metadata[automationOriginMetadata] ?? null,
      ) !== canonicalDigest(input.automationOrigin ?? null) ||
      canonicalDigest(job.submission.inputs) !==
        canonicalDigest(input.inputs) ||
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

  const owner: WorkflowLaunchOwner = {
    async revise(input, grant, evidence, commit) {
      const reference = savedWorkflowReference.parse(grant.reference);
      if (
        !grant.allowRevision ||
        !grant.projectId ||
        route?.id !== grant.runnerRoute ||
        input.workflowId !== reference.workflowId ||
        input.expectedRevision !== reference.revision
      )
        throw new SupervisionError(
          "scope",
          "The granted workflow revision or its Runner route has changed.",
        );
      const { kind: _, ...request } = input;
      const saved = await runSuiteWorkflowLibrary(
        {
          ...request,
          name: "workflow-save",
          key: `supervised-revision:${canonicalDigest([evidence, grant])}`,
        },
        options.directory,
        {
          base: reference,
          projectId: grant.projectId,
          facts: {
            monitor_id: evidence.monitorId,
            evaluation_id: evidence.evaluationId,
            generation: evidence.generation,
            mandate_revision: evidence.revision,
            action_id: evidence.operationId,
            runner_route: grant.runnerRoute,
            base_digest: reference.digest,
          },
          commit,
        },
      );
      if (!saved) return null;
      const receipt = z
        .object({
          reference: savedWorkflowReference,
          policyDecisionId: z.string().min(1),
        })
        .parse(saved);
      return {
        kind: "workflow_revision",
        status: "completed",
        operationId: evidence.operationId,
        ...receipt,
      };
    },
    validateGrant({ reference }) {
      if (!("workflowId" in reference))
        throw new SupervisionError(
          "scope",
          "Suite supervision requires a Suite saved workflow reference.",
        );
    },
    async authorizeGrant(grant, target) {
      if (route?.id !== grant.runnerRoute)
        throw new SupervisionError(
          "owner_changed",
          "Use the Runner route retained by this saved workflow grant.",
        );
      await runSuiteWorkflowLibrary(
        {
          name: "workflow-grant",
          reference: savedWorkflowReference.parse(grant.reference),
          runnerRoute: grant.runnerRoute,
          projectId: grant.projectId,
          ...(grant.allowRevision && { allowRevision: true }),
          ...target,
        },
        options.directory,
      );
    },
    withActiveGrants(grants, commit) {
      const store = openSuiteWorkflowLibrary();
      try {
        return store.library.withActiveReferences(
          grants.map(({ reference }) =>
            savedWorkflowReference.parse(reference),
          ),
          commit,
        );
      } finally {
        store.close();
      }
    },
    lookup: (input) =>
      use(input, async (owner, request) => {
        const result = await owner.lookup(request.operationId);
        return result?.job ? receipt(request, result.job) : null;
      }),
    dispatch: (input, admit) =>
      use(input, async (owner, request) => {
        const store = openSuiteWorkflowLibrary();
        try {
          const reference = savedWorkflowReference.parse(
            request.grant.reference,
          );
          store.library.assertActive(reference);
          requireSavedWorkflowAdmission(
            store.library.registry,
            await owner.health(),
          );
          if (!admit()) return null;
          const saved = store.library.resolve(reference);
          const { automationOrigin, ...preparation } = request;
          const workflow = runnerJsonObject.parse(
            await options.prepare({
              ...preparation,
              title: saved.title,
              workflow: saved.workflow,
            }),
          );
          const { job } = await owner.submit(
            {
              key: request.operationId,
              workflow,
              inputs: request.inputs,
              metadata: {
                workflowId: saved.id,
                title: saved.title,
              },
            },
            {
              admit,
              automation: automationOrigin,
              savedWorkflow: {
                reference,
                registry: store.library.registry,
                assertActive: () => store.library.assertActive(reference),
                retainExecutable: (fingerprint) =>
                  store.library.recordExecutable(reference, fingerprint),
              },
              supervision: {
                monitorId: request.monitorId,
                conversationId: request.conversationId,
                projectId: request.grant.projectId,
              },
            },
          );
          return receipt(request, job);
        } finally {
          store.close();
        }
      }),
  };
  const intervene: WorkflowInterventionOwner["dispatch"] = async (
    input,
    admit,
    origin,
  ) => {
    const { control } = open();
    const { workflowKey: key, jobId } = input;
    // A monitor may watch a Suite job originally launched outside Conductor.
    // Adopt only the exact key and job proven by the private Runner route.
    if (!control.referenceForId(jobId))
      await control.adoptRetained({ key, jobId });
    return control.intervene(key, input, admit, origin);
  };
  return {
    owner,
    intervene,
    async workflowObservationOrigin(
      key: string,
      snapshot: { id: string; control_sequence?: number },
    ) {
      if (!route) return undefined;
      const { control } = open();
      // A Suite monitor can also watch jobs launched outside this journal.
      // Only inherit ancestry from the retained submission on this route.
      const reference = control.referenceForId(snapshot.id);
      if (!reference) return undefined;
      if (reference.key !== key)
        throw new SupervisionError(
          "owner_receipt",
          "The observed job belongs to a different submission.",
        );
      return control.workflowObservationOrigin(key, snapshot);
    },
    async reconcile(after: ReconciliationCursor) {
      if (
        process.env.CONDUCTOR_SENTINEL_WORKFLOW_HEARTBEAT_SECONDS === undefined
      )
        return { after, nextCheck: null };
      if (!route) return { after, nextCheck: Date.now() + 1_000 };
      const { control, budgetInterval } = open();
      if (!budgetInterval) return { after, nextCheck: null };
      const started = Date.now();
      const jobs = await control.reconcileJobBudgets(after.jobs);
      const notices = await control.reconcileIncidentNotices(after.notices);
      return {
        after: { jobs: jobs.nextAfter, notices: notices.nextAfter },
        nextCheck: started + budgetInterval,
      };
    },
    close() {
      host?.close();
    },
  };
}
