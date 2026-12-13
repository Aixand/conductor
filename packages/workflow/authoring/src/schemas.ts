import { z } from "zod";
import type {
  Expression,
  IrType,
  Reference,
  Sequence,
  Workflow,
} from "./ir.js";

// These schemas check response shapes. The IR service owns document validity,
// catalog semantics and type compatibility.
const text = z.string();
const nullable = z.boolean().optional();
const description = text.optional();
const irVersion = z.enum(["0.1", "0.2"]);
const json = z.json();
const record = <T extends z.ZodType>(value: T) => z.record(text, value);
const identity = z.object({ id: text, version: text });

const irType: z.ZodType<IrType> = z.lazy(() =>
  z.discriminatedUnion("kind", [
    z.object({ kind: z.literal(["null", "json"]) }),
    z.object({
      kind: z.literal(["boolean", "integer", "number", "string"]),
      nullable,
    }),
    z.object({ kind: z.literal("array"), items: irType, nullable }),
    z.object({
      kind: z.literal("object"),
      properties: record(irType),
      required: z.array(text),
      additional: z.union([z.literal(false), irType]).optional(),
      nullable,
    }),
    z.object({ kind: z.literal("opaque"), id: text, version: text, nullable }),
  ]),
);

const referenceFields = {
  kind: z.literal("ref"),
  path: z.array(z.union([text, z.int().nonnegative()])).optional(),
};
const reference: z.ZodType<Reference> = z.discriminatedUnion("source", [
  z.object({ ...referenceFields, source: z.literal("input"), name: text }),
  z.object({
    ...referenceFields,
    source: z.literal("step"),
    step: text,
    output: text,
  }),
]);

const expression: z.ZodType<Expression> = z.lazy(() =>
  z.union([
    reference,
    z.discriminatedUnion("kind", [
      z.object({ kind: z.literal("literal"), value: json }),
      z.object({ kind: z.literal("array"), items: z.array(expression) }),
      z.object({ kind: z.literal("object"), fields: record(expression) }),
      z.object({
        kind: z.literal("compare"),
        operator: z.enum(["eq", "ne", "lt", "le", "gt", "ge"]),
        left: expression,
        right: expression,
      }),
      z.object({
        kind: z.literal(["and", "or"]),
        operands: z.array(expression),
      }),
      z.object({ kind: z.literal("not"), operand: expression }),
    ]),
  ]),
);

const input = z.object({ type: irType, default: json.optional(), description });
const output = z.object({ type: irType, description });
const sequence: z.ZodType<Sequence> = z.lazy(() =>
  z.object({
    kind: z.literal("sequence"),
    steps: z.array(
      z.discriminatedUnion("kind", [
        z.object({
          kind: z.literal("operation"),
          id: text,
          operation: identity,
          inputs: record(expression),
        }),
        z.object({
          kind: z.literal("branch"),
          id: text,
          condition: expression,
          // biome-ignore lint/suspicious/noThenProperty: IR specifies a sequence value in this field.
          then: sequence,
          else: sequence.optional(),
        }),
      ]),
    ),
  }),
);
const workflow: z.ZodType<Workflow> = z.object({
  ir_version: irVersion,
  name: text.optional(),
  description,
  inputs: record(input),
  body: sequence,
  outputs: record(output.extend({ value: expression })),
});

const catalog = z.object({
  contract_version: z.literal("0.1"),
  package: identity.extend({ title: text.optional(), description }),
  operations: z.array(
    identity.extend({
      title: text.optional(),
      description,
      inputs: record(input.extend({ required: z.boolean() })),
      outputs: record(output),
    }),
  ),
});

const diagnostic = z.object({
  code: text,
  message: text,
  location: text,
  severity: z.enum(["error", "warning"]),
  operation: identity.optional(),
  invocation_id: text.optional(),
});
const diagnostics = z.array(diagnostic);
const validation = z.union([
  z.object({
    valid: z.literal(true),
    document: workflow,
    diagnostics,
    canonical: text,
  }),
  z.object({
    valid: z.literal(false),
    phase: z.literal("structural"),
    diagnostics,
  }),
  z.object({
    valid: z.literal(false),
    phase: z.literal("semantic"),
    document: workflow,
    diagnostics,
  }),
]);

const point = z.int().positive();
const span = z.object({
  file: text,
  line: point,
  column: point,
  end_line: point,
  end_column: point,
});

export const results = {
  catalogs: z.object({ catalogs: z.array(catalog) }),
  validate: validation,
  references: z.array(
    z.object({ label: text, value: reference, type: irType }),
  ),
  example: z.object({ document: workflow }),
  compile: z.object({
    language: z.literal("python"),
    ir_version: irVersion,
    document: workflow,
    canonical: text,
    source_map: record(span),
  }),
};

export const errorPayload = z.object({
  code: text,
  message: text,
  details: json.optional(),
});
export const authoringSchema = "aixand.workflow-authoring/v1";
export const response = z.discriminatedUnion("status", [
  z.strictObject({
    schema: z.literal(authoringSchema),
    status: z.literal("ok"),
    result: z.unknown(),
  }),
  z.strictObject({
    schema: z.literal(authoringSchema),
    status: z.literal("error"),
    error: errorPayload,
  }),
]);
