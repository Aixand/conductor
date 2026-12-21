import type { Diagnostic, IrType } from "@conductor/workflow-authoring";
import { definitionReferenceSchema } from "@conductor/workflow-definitions";
import { z } from "zod";

// Runner's eight-definition limit includes the root.
export const MAX_SUBWORKFLOW_DEPTH = 7;
export const MAX_ITERATION_ITEMS = 100;
export const MAX_ITERATION_PARALLELISM = 8;
const name = z.string().regex(/^[A-Za-z_][A-Za-z0-9_-]*$/u);
const path = z.array(z.union([z.string(), z.int().nonnegative()])).optional();
// Rust checks the complete type descriptor in the mapping validation pass.
const type = z.custom<IrType>(
  (value) =>
    typeof value === "object" && value !== null && !Array.isArray(value),
);

const source = [
  z.strictObject({ source: z.literal("literal"), value: z.json() }),
  z.strictObject({
    source: z.literal(["parent_input", "parent_output"]),
    name,
    path,
  }),
  z.strictObject({ source: z.literal("call_result"), call: name, name, path }),
] as const;
const collection = z.discriminatedUnion("source", source);
const argument = z.discriminatedUnion("source", [
  ...source,
  z.strictObject({ source: z.literal("iteration_item"), path }),
  z.strictObject({ source: z.literal("iteration_index") }),
]);

const call = z.strictObject({
  id: name,
  child: definitionReferenceSchema,
  arguments: z.array(z.strictObject({ input: name, value: argument })),
  results: z.array(z.strictObject({ output: name, as: name, type })),
  forEach: z
    .strictObject({
      collection,
      itemType: type,
      maxItems: z.int().min(1).max(MAX_ITERATION_ITEMS),
      parallelism: z.int().min(1).max(MAX_ITERATION_PARALLELISM),
    })
    .optional(),
  humanWait: z
    .strictObject({
      prompt: z.string().min(1).max(2_000),
      responder: z.string().min(1).max(128),
      timeoutMs: z
        .int()
        .min(1)
        .max(7 * 24 * 60 * 60 * 1_000),
    })
    .optional(),
});

export const workflowCompositionSchema = z.strictObject({
  schema: z.literal([
    "aixand.workflow-composition/v1",
    "aixand.workflow-composition/v2",
    "aixand.workflow-composition/v3",
  ]),
  root: definitionReferenceSchema,
  definitions: z.array(
    z.strictObject({
      reference: definitionReferenceSchema,
      calls: z.array(call),
    }),
  ),
});

export const preparedCompositionSchema = workflowCompositionSchema.extend({
  schema: z.literal([
    "aixand.workflow-composition-prepared/v1",
    "aixand.workflow-composition-prepared/v2",
    "aixand.workflow-composition-prepared/v3",
  ]),
  definitions: z.array(
    workflowCompositionSchema.shape.definitions.element.extend({
      canonical: z.string(),
    }),
  ),
  diagnostics: z.array(z.object({ severity: z.string() })),
});

export type WorkflowComposition = z.infer<typeof workflowCompositionSchema>;
export type SubworkflowCall = z.infer<typeof call>;
export type SubworkflowArgument = z.infer<typeof argument>;
export type CompositionDefinition = WorkflowComposition["definitions"][number];

/** Exact portable definitions and call mappings for durable Runner admission. */
export type PreparedWorkflowComposition = {
  schema:
    | "aixand.workflow-composition-prepared/v1"
    | "aixand.workflow-composition-prepared/v2"
    | "aixand.workflow-composition-prepared/v3";
  root: WorkflowComposition["root"];
  definitions: Array<CompositionDefinition & { canonical: string }>;
  diagnostics: Diagnostic[];
};
