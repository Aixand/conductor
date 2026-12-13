import type {
  Branch,
  Catalog,
  Comparison,
  Expression,
  Json,
  OperationDefinition,
  OperationIdentity,
  OperationInput,
  OperationStep,
  PathSegment,
  Reference,
  Sequence,
  Step,
  WorkflowInput,
} from "./ir.js";

/** Construct portable expression records. Rust checks their types and scope. */
export const expression = {
  literal: (value: Json): Expression => ({ kind: "literal", value }),
  array: (...items: Expression[]): Expression => ({ kind: "array", items }),
  object: (fields: Record<string, Expression>): Expression => ({
    kind: "object",
    fields,
  }),
  compare: (
    operator: Comparison,
    left: Expression,
    right: Expression,
  ): Expression => ({ kind: "compare", operator, left, right }),
  and: (...operands: Expression[]): Expression => ({ kind: "and", operands }),
  or: (...operands: Expression[]): Expression => ({ kind: "or", operands }),
  not: (operand: Expression): Expression => ({ kind: "not", operand }),
};

/** Keep a reference tied to a named workflow input and an optional property or array path. */
export function inputReference(
  name: string,
  ...path: PathSegment[]
): Reference {
  return { kind: "ref", source: "input", name, ...(path.length && { path }) };
}

/** Create input references with names restricted to the supplied input declarations. */
export function inputReferences<
  const Inputs extends Record<string, WorkflowInput>,
>(_inputs: Inputs) {
  return (name: keyof Inputs & string, ...path: PathSegment[]): Reference =>
    inputReference(name, ...path);
}

/** Find an exact catalog contract, including its typed ports. */
export function findOperation(
  catalogs: readonly Catalog[],
  identity: OperationIdentity,
): OperationDefinition | undefined {
  for (const { operations } of catalogs) {
    const operation = operations.find(
      ({ id, version }) => id === identity.id && version === identity.version,
    );
    if (operation) return operation;
  }
  return undefined;
}

/** Port names and required mappings are checked statically when the contract is known at build time. */
export type OperationArguments<Ports extends Record<string, OperationInput>> = {
  [Name in keyof Ports as Ports[Name]["required"] extends true
    ? Name
    : never]: Expression;
} & {
  [Name in keyof Ports as Ports[Name]["required"] extends true
    ? never
    : Name]?: Expression;
};

/** Construct an invocation with a caller-selected stable ID and references to its outputs. */
export function invoke<const Definition extends OperationDefinition>(
  id: string,
  operation: Definition,
  inputs: NoInfer<OperationArguments<Definition["inputs"]>>,
) {
  const step: OperationStep = {
    kind: "operation",
    id,
    operation: { id: operation.id, version: operation.version },
    inputs,
  };
  return {
    step,
    output(
      port: keyof Definition["outputs"] & string,
      ...path: PathSegment[]
    ): Reference {
      return {
        kind: "ref",
        source: "step",
        step: id,
        output: port,
        ...(path.length && { path }),
      };
    },
  };
}

export function sequence(...steps: Step[]): Sequence {
  return { kind: "sequence", steps };
}

/** Construct an IR 0.2 branch. Arm-local references use the same visibility rules as the editor. */
export function branch(
  id: string,
  condition: Expression,
  consequent: Sequence,
  alternate?: Sequence,
): Branch {
  return {
    kind: "branch",
    id,
    condition,
    // biome-ignore lint/suspicious/noThenProperty: IR specifies a sequence value in this field.
    then: consequent,
    ...(alternate && { else: alternate }),
  };
}
