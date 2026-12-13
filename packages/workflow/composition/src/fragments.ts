import type {
  Expression,
  PathSegment,
  Sequence,
  Workflow,
} from "@conductor/workflow-authoring";
import {
  type CompositionAuthoring,
  pointer,
  type ValidatedWorkflow,
  validatedWorkflow,
  WorkflowCompositionError,
} from "./checks.js";

export type FragmentPlacement = {
  namespace: string;
  inputs?: Record<string, Expression>;
  /** Map fragment output names to exported names on the parent workflow. */
  outputs?: Record<string, string>;
};

export { WorkflowCompositionError } from "./checks.js";

/** Append an isolated fragment and validate the resulting ordinary 0.1 or 0.2 IR. */
export async function appendFragment(
  authoring: CompositionAuthoring,
  parentDraft: Workflow,
  fragment: Workflow,
  placement: FragmentPlacement,
): Promise<ValidatedWorkflow> {
  const parent = structuredClone(parentDraft);
  const { namespace, inputs = {}, outputs = {} } = structuredClone(placement);
  if (!/^[A-Za-z_][A-Za-z0-9_-]*$/u.test(namespace)) {
    throw new WorkflowCompositionError(
      "fragment_namespace",
      "/namespace",
      "Use a portable identifier for the fragment namespace.",
    );
  }
  const { document: fragmentDocument } = await validatedWorkflow(
    authoring,
    fragment,
    "/fragment",
  );
  for (const name of Object.keys(inputs)) {
    if (!Object.hasOwn(fragmentDocument.inputs, name)) {
      throw new WorkflowCompositionError(
        "fragment_input",
        pointer("/inputs", name),
        "The fragment does not declare this input.",
      );
    }
  }
  const version =
    parent.ir_version === "0.2" || fragmentDocument.ir_version === "0.2"
      ? "0.2"
      : "0.1";
  const argumentsByName = new Map<string, Expression>();
  const checks = { ...parent.outputs };
  const locations = new Map<string, string>();
  let checkIndex = 0;
  for (const [name, input] of Object.entries(fragmentDocument.inputs)) {
    const supplied = Object.hasOwn(inputs, name) ? inputs[name] : undefined;
    const expression =
      supplied ??
      (input.default === undefined
        ? undefined
        : { kind: "literal", value: input.default });
    if (expression === undefined) {
      throw new WorkflowCompositionError(
        "fragment_input",
        pointer("/inputs", name),
        "Supply this required fragment input.",
      );
    }
    argumentsByName.set(name, expression);
    // Check all mappings at the insertion point, including inputs the fragment never reads.
    let key = `fragment_input_${checkIndex++}`;
    while (Object.hasOwn(checks, key)) key = `fragment_input_${checkIndex++}`;
    checks[key] = { type: input.type, value: expression };
    locations.set(key, pointer("/inputs", name));
  }
  await validatedWorkflow(
    authoring,
    { ...parent, outputs: checks },
    "/parent",
    locations,
  );

  const expandedId = (id: string) => `${namespace}__${id}`;
  const rewrite = (value: Expression): Expression => {
    switch (value.kind) {
      case "ref": {
        if (value.source === "step")
          return { ...value, step: expandedId(value.step) };
        const input = argumentsByName.get(value.name);
        if (!input)
          throw new WorkflowCompositionError(
            "fragment_input",
            pointer("/inputs", value.name),
            "Unknown fragment input.",
          );
        return project(input, value.path ?? [], pointer("/inputs", value.name));
      }
      case "array":
        return { ...value, items: value.items.map(rewrite) };
      case "object":
        return { ...value, fields: mapExpressions(value.fields, rewrite) };
      case "compare":
        return {
          ...value,
          left: rewrite(value.left),
          right: rewrite(value.right),
        };
      case "and":
      case "or":
        return { ...value, operands: value.operands.map(rewrite) };
      case "not":
        return { ...value, operand: rewrite(value.operand) };
      case "literal":
        return value;
    }
  };
  const expandSequence = (sequence: Sequence): Sequence => ({
    ...sequence,
    steps: sequence.steps.map((step) =>
      step.kind === "operation"
        ? {
            ...step,
            id: expandedId(step.id),
            inputs: mapExpressions(step.inputs, rewrite),
          }
        : {
            ...step,
            id: expandedId(step.id),
            condition: rewrite(step.condition),
            // biome-ignore lint/suspicious/noThenProperty: IR uses a sequence in this field.
            then: expandSequence(step.then),
            ...(step.else && { else: expandSequence(step.else) }),
          },
    ),
  });
  const exported = new Map(Object.entries(parent.outputs));
  for (const [name, alias] of Object.entries(outputs)) {
    const location = pointer("/outputs", name);
    const output = Object.hasOwn(fragmentDocument.outputs, name)
      ? fragmentDocument.outputs[name]
      : undefined;
    if (!output || exported.has(alias)) {
      throw new WorkflowCompositionError(
        "fragment_output",
        location,
        "Use a declared fragment output and a unique parent output name.",
      );
    }
    exported.set(alias, { ...output, value: rewrite(output.value) });
  }
  return validatedWorkflow(
    authoring,
    {
      ...parent,
      ir_version: version,
      body: {
        kind: "sequence",
        steps: [
          ...parent.body.steps,
          ...expandSequence(fragmentDocument.body).steps,
        ],
      },
      outputs: Object.fromEntries(exported),
    },
    "/expanded",
  );
}

function mapExpressions(
  values: Record<string, Expression>,
  map: (value: Expression) => Expression,
) {
  return Object.fromEntries(
    Object.entries(values).map(([name, value]) => [name, map(value)]),
  );
}

function project(
  value: Expression,
  path: PathSegment[],
  location: string,
): Expression {
  let selected = value;
  for (const [index, segment] of path.entries()) {
    if (selected.kind === "ref") {
      return {
        ...selected,
        path: [...(selected.path ?? []), ...path.slice(index)],
      };
    }
    const member = selectMember(selected, segment);
    if (member === undefined) {
      throw new WorkflowCompositionError(
        "fragment_path",
        location,
        "The fragment input path cannot be expanded.",
      );
    }
    selected = member;
  }
  return selected;
}

function selectMember(
  value: Expression,
  segment: PathSegment,
): Expression | undefined {
  if (value.kind === "array" && typeof segment === "number")
    return value.items[segment];
  if (
    value.kind === "object" &&
    typeof segment === "string" &&
    Object.hasOwn(value.fields, segment)
  )
    return value.fields[segment];
  if (value.kind !== "literal") return undefined;
  const item = value.value;
  if (
    Array.isArray(item) &&
    typeof segment === "number" &&
    Object.hasOwn(item, segment)
  ) {
    const member = item[segment];
    if (member !== undefined) return { kind: "literal", value: member };
  }
  if (
    item !== null &&
    typeof item === "object" &&
    !Array.isArray(item) &&
    typeof segment === "string" &&
    Object.hasOwn(item, segment)
  ) {
    const member = item[segment];
    if (member !== undefined) return { kind: "literal", value: member };
  }
}
