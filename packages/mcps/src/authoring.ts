import { canonicalDigest, operationScope } from "@conductor/operations";
import {
  type OperationPolicy,
  SentinelPolicyError,
} from "@conductor/operations/sentinel";
import type { WorkflowAuthoring } from "@conductor/workflow-authoring";
import {
  definitionReferenceSchema,
  listDefinitionsSchema,
  publishDefinitionSchema,
  retireDefinitionSchema,
  type WorkflowDefinitions,
} from "@conductor/workflow-definitions";
import { z } from "zod";
import type { ToolServer } from "./tool-server.js";
import { emptyInput, tool, type WithService } from "./tools.js";

const source = z.string().min(1).max(1_048_576);

export function registerAuthoring(
  server: ToolServer,
  authoring: WorkflowAuthoring,
  definitions?: {
    use: WithService<
      WorkflowDefinitions & Required<Pick<WorkflowDefinitions, "retire">>
    >;
    publish: boolean;
    retire: boolean;
  },
  draftPolicy?: { policy: OperationPolicy; scope?: string; route: string },
) {
  async function authorizeDraft(
    language: "json" | "python",
    text: string,
    filename?: string,
  ) {
    if (!draftPolicy) return;
    const { policy, route } = draftPolicy;
    const scope = operationScope.safeParse(draftPolicy.scope);
    if (!scope.success)
      throw new SentinelPolicyError(
        "policy_unavailable",
        "Configure the workflow scope for draft authorization.",
      );
    const operation = "workflow.draft.prepare";
    const target = language === "json" ? "validate" : "compile";
    const context = {
      workflow_draft: {
        schema_version: 1,
        language,
        source_bytes: Buffer.byteLength(text),
        digest: canonicalDigest([text, filename ?? null]),
      },
    };
    const intentDigest = canonicalDigest([
      operation,
      scope.data,
      route,
      target,
      context,
    ]);
    await policy.authorize({
      operation,
      operationKey: `draft:${intentDigest}`,
      scope: scope.data,
      route,
      target,
      intentDigest,
      context,
    });
  }
  tool(
    server,
    "list_workflow_catalogs",
    "Discover operation contracts from the configured Workflow IR catalogs.",
    emptyInput,
    () => authoring.catalogs(),
  );
  tool(
    server,
    "validate_workflow_draft",
    "Validate exact Workflow IR JSON and return canonical diagnostics.",
    z.strictObject({ source }),
    async ({ source }) => {
      await authorizeDraft("json", source);
      return authoring.validate(source);
    },
  );
  tool(
    server,
    "compile_workflow_draft",
    "Compile the restricted workflow Python DSL to canonical IR and a source map.",
    z.strictObject({ source, filename: z.string().min(1).max(256).optional() }),
    async ({ source, filename }) => {
      await authorizeDraft("python", source, filename);
      return authoring.compilePython(source, filename);
    },
  );
  tool(
    server,
    "get_workflow_example",
    "Read a canonical Workflow IR example.",
    z.strictObject({
      variant: z.enum(["hand", "python", "branch", "branch-python"]),
    }),
    ({ variant }) => authoring.example(variant),
  );

  if (!definitions) return;
  tool(
    server,
    "list_workflow_definitions",
    "Page through published revisions in the configured definition scope.",
    listDefinitionsSchema,
    (args) => definitions.use((store) => store.list(args)),
  );
  tool(
    server,
    "resolve_workflow_definition",
    "Read one exact published definition revision in the configured scope.",
    z.strictObject({ reference: definitionReferenceSchema }),
    ({ reference }) => definitions.use((store) => store.resolve(reference)),
  );
  if (definitions.publish)
    tool(
      server,
      "publish_workflow_definition",
      "Validate and publish a content-addressed definition revision.",
      publishDefinitionSchema.extend({ source }),
      (args) => definitions.use((store) => store.publish(args)),
    );
  if (definitions.retire)
    tool(
      server,
      "retire_workflow_definition",
      "Retire one exact published revision from new execution.",
      retireDefinitionSchema,
      (args) => definitions.use((store) => store.retire(args)),
    );
}
