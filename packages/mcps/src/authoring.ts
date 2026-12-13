import type { WorkflowAuthoring } from "@conductor/workflow-authoring";
import {
  definitionReferenceSchema,
  listDefinitionsSchema,
  publishDefinitionSchema,
  type WorkflowDefinitions,
} from "@conductor/workflow-definitions";
import type { McpServer } from "@modelcontextprotocol/server";
import { z } from "zod";
import { emptyInput, tool, type WithService } from "./tools.js";

const source = z.string().min(1).max(1_048_576);

export function registerAuthoring(
  server: McpServer,
  authoring: WorkflowAuthoring,
  definitions?: { use: WithService<WorkflowDefinitions>; publish: boolean },
) {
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
    (args) => authoring.validate(args.source),
  );
  tool(
    server,
    "compile_workflow_draft",
    "Compile the restricted workflow Python DSL to canonical IR and a source map.",
    z.strictObject({ source, filename: z.string().min(1).max(256).optional() }),
    (args) => authoring.compilePython(args.source, args.filename),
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
}
