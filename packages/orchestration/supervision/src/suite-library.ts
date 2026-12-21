import { createHash } from "node:crypto";
import { homedir } from "node:os";
import { delimiter, isAbsolute, join, resolve } from "node:path";
import { canonicalDigest, OperationJournal } from "@conductor/operations";
import {
  type GovernedOperation,
  openSentinelPolicy,
  SentinelPolicyError,
} from "@conductor/operations/sentinel";
import { localRunnerTransport } from "@conductor/runner";
import {
  listWorkflowTemplates,
  publicationEffects,
  retireWorkflowTemplate,
  type SavedWorkflowReference,
  savedWorkflowReference,
  saveWorkflowTemplate,
  WorkflowDefinitionError,
  workflowTemplateTarget,
} from "@conductor/workflow-definitions";
import { openLocalWorkflowDefinitions } from "@conductor/workflow-definitions/local";
import { z } from "zod";

export const suiteLibraryCommand = z.discriminatedUnion("name", [
  listWorkflowTemplates.extend({ name: z.literal("workflows") }),
  saveWorkflowTemplate.extend({ name: z.literal("workflow-save") }),
  retireWorkflowTemplate.extend({ name: z.literal("workflow-retire") }),
  workflowTemplateTarget.extend({ name: z.literal("workflow-get") }),
  z.strictObject({
    name: z.literal("workflow-grant"),
    reference: savedWorkflowReference,
    runnerRoute: z.string().min(1).max(256),
    projectId: z.uuid().nullable(),
    monitorKey: z.string().min(1).max(256),
    mandateDigest: z.string().regex(/^[a-f0-9]{64}$/),
    supervisorConversationId: z.string().min(1).max(256).nullable(),
    parentMonitorId: z.uuid().nullable(),
    allowRevision: z.literal(true).optional(),
  }),
  listWorkflowTemplates.extend({ name: z.literal("legacy-workflows") }),
  workflowTemplateTarget.extend({
    name: z.literal("legacy-workflow-get"),
    retainedRevision: z.int().positive().nullable(),
    digest: z
      .string()
      .regex(/^[a-f0-9]{64}$/)
      .nullable(),
  }),
]);

function suiteLibraryScope() {
  const database =
    process.env.AIXAND_AUTH_DATABASE ??
    join(homedir(), ".aixand/suite/auth/auth.db");
  const scope = createHash("sha256").update(resolve(database)).digest("hex");
  return `suite-workspace:${scope}`;
}

export function openSuiteWorkflowLibrary() {
  const {
    SUITE_CONDUCTOR_DEFINITIONS_HOME: directory,
    SUITE_CONDUCTOR_IR_CLI: irCliPath,
    WORKFLOW_CATALOG_PATHS: catalogs,
    WORKFLOW_CWD: cwd,
  } = process.env;
  if (
    !directory ||
    !irCliPath ||
    !isAbsolute(directory) ||
    !isAbsolute(irCliPath)
  )
    throw new WorkflowDefinitionError(
      "definition_unavailable",
      "Configure the Suite workflow definition registry.",
    );
  const scope = suiteLibraryScope();
  return openLocalWorkflowDefinitions({
    directory,
    scope,
    irCliPath,
    catalogPaths: catalogs
      ?.split(delimiter)
      .map((path) => resolve(cwd ?? ".", path)),
  });
}

type Registry = ReturnType<
  typeof openSuiteWorkflowLibrary
>["library"]["registry"];

const savedRegistryHealth = z.looseObject({
  capabilities: z.looseObject({
    saved_workflow_definition_admission: z.strictObject({
      version: z.literal(1),
      identity: z.uuid(),
      scope: z.string(),
    }),
  }),
});

export function requireSavedWorkflowAdmission(
  registry: Registry,
  health: unknown,
) {
  const status = savedRegistryHealth.safeParse(health);
  const bound = status.data?.capabilities.saved_workflow_definition_admission;
  if (bound?.identity !== registry.identity || bound.scope !== registry.scope)
    throw new WorkflowDefinitionError(
      "definition_unavailable",
      "Configure the selected Runner to enforce this Suite saved workflow registry.",
    );
}

type Facts = NonNullable<GovernedOperation["context"]>;

function submissionFacts(
  request: z.output<typeof saveWorkflowTemplate>,
): Facts {
  const { workflow, title } = request;
  const format = z
    .enum(["aixand.chat-workflow", "aixand.workflow-graph"])
    .safeParse(workflow.format);
  const context = z.record(z.string(), z.unknown()).safeParse(workflow.context);
  const project = z
    .uuid()
    .safeParse(workflow.project_id ?? context.data?.projectId);
  return {
    workflow_id: request.workflowId ?? null,
    expected_revision: request.expectedRevision ?? null,
    definition_digest: canonicalDigest([title, workflow]),
    format: format.data ?? null,
    project_id: project.data ?? null,
  };
}

export async function runSuiteWorkflowLibrary(
  command: z.infer<typeof suiteLibraryCommand>,
  stateDirectory: string,
  revision?: {
    base: SavedWorkflowReference;
    projectId: string;
    facts: Facts;
    commit?: <T>(write: () => T) => Promise<T>;
  },
) {
  const policy = openSentinelPolicy();
  const scope = suiteLibraryScope();
  const legacy =
    command.name === "legacy-workflows" ||
    command.name === "legacy-workflow-get";
  const route = legacy
    ? `suite-workflow-history:${canonicalDigest(resolve(process.env.SUITE_SUPERVISION_LEGACY_DATABASE ?? stateDirectory))}`
    : `suite-workflow-library:${canonicalDigest(process.env.SUITE_CONDUCTOR_DEFINITIONS_HOME ?? null)}`;
  let journal: OperationJournal | undefined;
  async function authorize(
    action: "list" | "read" | "save" | "grant" | "retire",
    target: string,
    facts: Facts,
    request?:
      | z.output<typeof saveWorkflowTemplate>
      | z.output<typeof retireWorkflowTemplate>,
  ) {
    const operation = `workflow.template.${action}`;
    const intentDigest = canonicalDigest([
      operation,
      scope,
      route,
      target,
      facts,
      request ?? null,
    ]);
    const operationKey = request?.key ?? `template:${intentDigest}`;
    const identity = { scope, kind: operation, key: operationKey };
    if (!policy && !request) return;
    if (!policy) {
      // Preserve an outstanding review when a host is restarted without its policy route.
      journal ??= new OperationJournal(stateDirectory);
      const existing = journal.lookup(identity);
      if (existing)
        throw new SentinelPolicyError(
          "policy_unavailable",
          "The retained workflow change requires its Sentinel policy route.",
        );
      return;
    }
    journal ??= new OperationJournal(stateDirectory);
    const record = journal.admit(
      identity,
      { owner: "saved-workflow-library", route },
      { digest: intentDigest },
    );
    const approvalId = journal.controlApproval(record, intentDigest);
    try {
      let reviewed = false;
      const decision = await policy.authorize(
        {
          operation,
          operationKey,
          scope,
          route,
          target,
          intentDigest,
          context: facts,
          parameters: facts,
        },
        {
          recoverApproval: { approvalId, revalidate: true },
          onApproved: () => {
            reviewed = true;
          },
        },
      );
      if (revision && action === "save" && (!reviewed || !decision))
        throw new SentinelPolicyError(
          "policy_denied",
          "Supervised revisions require approval of the exact change.",
        );
      return decision;
    } catch (error) {
      if (
        error instanceof SentinelPolicyError &&
        error.code === "policy_approval_required" &&
        error.decision?.approval_id
      )
        journal.rememberControlApproval(
          record,
          intentDigest,
          error.decision.approval_id,
        );
      if (
        approvalId &&
        error instanceof SentinelPolicyError &&
        error.code === "policy_denied" &&
        (error.decision?.reason === "approval_expired" ||
          error.decision?.reason === "approval_policy_changed")
      )
        journal.forgetControlApproval(record, intentDigest, approvalId);
      throw error;
    }
  }
  const read = (
    workflowId: string,
    revision: number | undefined,
    reference: Pick<SavedWorkflowReference, "revision" | "digest"> | undefined,
  ) =>
    authorize("read", workflowId, {
      workflow_id: workflowId,
      requested_revision: revision ?? null,
      revision: reference?.revision ?? null,
      definition_digest: reference?.digest ?? null,
      legacy,
    });
  function list(
    workflowId: string | undefined,
    before: number | undefined,
    limit: number,
  ) {
    return authorize("list", workflowId ?? scope, {
      workflow_id: workflowId ?? null,
      before: before ?? null,
      limit,
      legacy,
    });
  }

  let store: ReturnType<typeof openSuiteWorkflowLibrary> | undefined;
  try {
    if (command.name === "legacy-workflows") {
      await list(command.workflowId, command.before, command.limit);
      return { authorized: true };
    }
    if (command.name === "legacy-workflow-get") {
      const { workflowId, revision, retainedRevision, digest } = command;
      await read(
        workflowId,
        revision,
        retainedRevision && digest
          ? { revision: retainedRevision, digest }
          : undefined,
      );
      return { authorized: true };
    }
    store = openSuiteWorkflowLibrary();
    switch (command.name) {
      case "workflows": {
        const { name: _, ...query } = command;
        await list(query.workflowId, query.before, query.limit);
        return store.library.list(query);
      }
      case "workflow-get": {
        const { name: _, ...target } = command;
        const reference = store.library.findReference(target);
        await read(target.workflowId, target.revision, reference);
        if (!reference)
          throw new WorkflowDefinitionError(
            "definition_not_found",
            "Saved workflow was not found.",
          );
        return store.library.resolve(reference);
      }
      case "workflow-grant": {
        const {
          reference,
          runnerRoute,
          projectId,
          monitorKey,
          mandateDigest,
          supervisorConversationId,
          parentMonitorId,
        } = command;
        store.library.assertActive(reference);
        await authorize("grant", reference.workflowId, {
          saved_workflow_reference: reference,
          workflow_id: reference.workflowId,
          revision: reference.revision,
          definition_digest: reference.digest,
          runner_route: runnerRoute,
          project_id: projectId,
          monitor_key: monitorKey,
          mandate_digest: mandateDigest,
          supervisor_conversation_id: supervisorConversationId,
          parent_monitor_id: parentMonitorId,
          ...(command.allowRevision && { allow_revision: true }),
        });
        store.library.assertActive(reference);
        return { authorized: true };
      }
      case "workflow-retire": {
        const { name: _, ...request } = command;
        const retained = store.library.retainedRetirement(request);
        if (retained) {
          await read(request.workflowId, request.revision, retained.reference);
          return retained;
        }
        const decision = await authorize(
          "retire",
          request.workflowId,
          {
            workflow_id: request.workflowId,
            revision: request.revision,
            definition_digest: request.digest,
            reason: request.reason,
          },
          request,
        );
        const socket = process.env.CONDUCTOR_SUITE_RUNNER_SOCKET;
        if (!socket || !isAbsolute(socket))
          throw new WorkflowDefinitionError(
            "definition_unavailable",
            "Configure the Suite Runner route before retiring a saved workflow.",
          );
        requireSavedWorkflowAdmission(
          store.library.registry,
          await localRunnerTransport(socket)({ op: "health" }),
        );
        return store.library.retire(request, decision);
      }
      case "workflow-save": {
        const { name: _, ...request } = structuredClone(command);
        const library = store.library;
        if (
          request.key.startsWith("supervised-revision:") !== Boolean(revision)
        )
          throw new WorkflowDefinitionError(
            "definition_invalid",
            "Use the supervision owner for revision keys.",
          );
        const retained = library.retainedSave(request);
        if (revision) {
          if (!policy?.enforcementIdentity)
            throw new SentinelPolicyError(
              "policy_unavailable",
              "Configure Sentinel enforcement for supervised revisions.",
            );
          if (retained) return library.resolve(retained);
          if (!revision.commit) return null;
          const current = library.findReference({
            workflowId: request.workflowId ?? "",
          });
          if (
            !current ||
            canonicalDigest(current) !== canonicalDigest(revision.base) ||
            request.expectedRevision !== revision.base.revision
          )
            throw new WorkflowDefinitionError(
              "definition_conflict",
              "The granted workflow is no longer the current revision.",
            );
          library.assertActive(revision.base);
          const project =
            request.workflow.format === "aixand.chat-workflow"
              ? request.workflow.project_id
              : z
                  .object({ projectId: z.uuid() })
                  .safeParse(request.workflow.context).data?.projectId;
          const alternate =
            request.workflow.format === "aixand.chat-workflow"
              ? z
                  .object({ projectId: z.unknown() })
                  .safeParse(request.workflow.context).data?.projectId
              : request.workflow.project_id;
          if (
            project !== revision.projectId ||
            (alternate !== undefined && alternate !== revision.projectId)
          )
            throw new WorkflowDefinitionError(
              "definition_invalid",
              "Bind the revised workflow to the grant's project.",
            );
        }
        if (retained) {
          await read(retained.workflowId, retained.revision, retained);
          return store.library.resolve(retained);
        }
        const decision = await authorize(
          "save",
          request.workflowId ?? scope,
          {
            ...submissionFacts(request),
            ...(revision && { supervisor_revision: revision.facts }),
            ...(policy && {
              publication_effects: publicationEffects(
                request.workflow,
                "template",
              ),
            }),
          },
          request,
        );
        if (revision?.commit)
          return await revision.commit(() =>
            library.withActiveReferences([revision.base], () =>
              library.save(request, decision),
            ),
          );
        return library.save(request, decision);
      }
    }
  } finally {
    journal?.close();
    store?.close();
  }
}
