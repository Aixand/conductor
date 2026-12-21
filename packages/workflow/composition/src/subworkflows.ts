import { createHash } from "node:crypto";
import type {
  Expression,
  IrType,
  PathSegment,
  Workflow,
} from "@conductor/workflow-authoring";
import {
  type DefinitionReference,
  WorkflowDefinitionError,
  type WorkflowDefinitions,
} from "@conductor/workflow-definitions";
import {
  type CompositionAuthoring,
  pointer,
  remapOutputDiagnostics,
  validatedWorkflow,
  WorkflowCompositionError,
} from "./checks.js";
import {
  type CompositionDefinition,
  MAX_SUBWORKFLOW_DEPTH,
  type PreparedWorkflowComposition,
  preparedCompositionSchema,
  type SubworkflowArgument,
  type WorkflowComposition,
  workflowCompositionSchema,
} from "./contract.js";

type LocatedDefinition = {
  definition: CompositionDefinition;
  location: string;
};

function key(reference: DefinitionReference): string {
  return `${reference.scope}\0${reference.definitionId}\0${reference.digest}`;
}

function fail(code: string, location: string, message: string): never {
  throw new WorkflowCompositionError(code, location, message);
}

/** Pin the reachable definitions and validate every JSON mapping before runtime admission. */
export async function prepareSubworkflows(
  input: WorkflowComposition,
  resolver: Pick<WorkflowDefinitions, "resolve">,
  authoring: CompositionAuthoring,
): Promise<PreparedWorkflowComposition> {
  const checked = workflowCompositionSchema.safeParse(input);
  if (!checked.success) {
    const issue = checked.error.issues[0];
    const location =
      issue?.path.reduce<string>(
        (path, part) => pointer(path, String(part)),
        "",
      ) ?? "";
    fail(
      "composition_request",
      location,
      issue?.message ?? "Invalid workflow composition.",
    );
  }
  // Zod checks shape. Preserve the original JSON literal keys while taking a snapshot.
  const plan = structuredClone(input);
  const ordered = reachableDefinitions(plan);
  const workflows = new Map<string, Workflow>();
  const prepared: PreparedWorkflowComposition = {
    schema: (
      {
        "aixand.workflow-composition/v1":
          "aixand.workflow-composition-prepared/v1",
        "aixand.workflow-composition/v2":
          "aixand.workflow-composition-prepared/v2",
        "aixand.workflow-composition/v3":
          "aixand.workflow-composition-prepared/v3",
      } as const
    )[plan.schema],
    root: plan.root,
    definitions: [],
    diagnostics: [],
  };
  const checks = new MappingChecks();
  for (const { definition, location } of ordered) {
    const canonical = await resolveCanonical(
      resolver,
      definition.reference,
      pointer(location, "reference"),
    );
    const validated = await validatedWorkflow(
      authoring,
      canonical,
      pointer(location, "workflow"),
    );
    if (validated.canonical !== canonical) {
      fail(
        "definition_digest_mismatch",
        location,
        "The pinned bytes are not canonical portable IR.",
      );
    }
    const workflow = validated.document;
    workflows.set(key(definition.reference), workflow);
    checkMappings(
      definition,
      location,
      workflow,
      workflows,
      checks,
      plan.schema,
    );
    prepared.definitions.push({ ...definition, canonical });
  }
  prepared.diagnostics = await checks.validate(authoring);
  return prepared;
}

/** Upper bounds for the resolved plan. A mapped call can instantiate its entire subtree per item. */
export function compositionBounds(workflow: Record<string, unknown>) {
  const empty = {
    schema_version: 1,
    depth: 0,
    max_items: 0,
    max_parallelism: 0,
    iterations: 0,
    child_runs: 0,
  };
  if (
    !preparedCompositionSchema.shape.schema.safeParse(workflow.schema).success
  )
    return empty;
  const result = preparedCompositionSchema.safeParse(workflow);
  if (
    !result.success ||
    result.data.diagnostics.some((d) => d.severity === "error")
  )
    fail("composition_request", "", "Use a validated prepared composition.");
  const plan = result.data;
  const nodes = new Map<string, typeof empty>();
  for (const [index, definition] of plan.definitions.entries()) {
    if (
      createHash("sha256").update(definition.canonical).digest("hex") !==
      definition.reference.digest
    )
      fail(
        "definition_digest_mismatch",
        `/definitions/${index}/canonical`,
        "The definition differs from its pinned digest.",
      );
  }
  for (const { definition, location } of reachableDefinitions(plan)) {
    const summary = { ...empty, depth: 1 };
    for (const [index, call] of definition.calls.entries()) {
      const child = nodes.get(key(call.child));
      if (!child)
        fail(
          "composition_missing_definition",
          location,
          "Missing resolved composition child.",
        );
      const items = call.forEach?.maxItems ?? 0;
      const parallelism = call.forEach?.parallelism ?? 0;
      if (
        parallelism > items ||
        (call.forEach && plan.schema.endsWith("/v1")) ||
        (call.humanWait && !plan.schema.endsWith("/v3"))
      )
        fail(
          "composition_request",
          `${location}/calls/${index}`,
          "Invalid iteration or human wait for the composition version.",
        );
      summary.depth = Math.max(summary.depth, 1 + child.depth);
      summary.max_items = Math.max(summary.max_items, items, child.max_items);
      summary.max_parallelism = Math.max(
        summary.max_parallelism,
        parallelism,
        child.max_parallelism,
      );
      const copies = Math.max(1, items);
      summary.iterations += items + copies * child.iterations;
      summary.child_runs += copies * (1 + child.child_runs);
      if (!Number.isSafeInteger(summary.child_runs))
        fail(
          "composition_size",
          location,
          "Composition child count exceeds the exact JSON integer range.",
        );
    }
    nodes.set(key(definition.reference), summary);
  }
  const bounds = nodes.get(key(plan.root));
  if (!bounds)
    fail(
      "composition_missing_definition",
      "/root",
      "Missing composition root.",
    );
  return bounds;
}

function reachableDefinitions(
  plan: Pick<WorkflowComposition, "root" | "definitions">,
): LocatedDefinition[] {
  const byReference = new Map<string, LocatedDefinition>();
  for (const [index, definition] of plan.definitions.entries()) {
    const location = pointer("/definitions", index);
    const identity = key(definition.reference);
    if (definition.reference.scope !== plan.root.scope) {
      fail(
        "definition_scope",
        pointer(location, "reference"),
        "A composition uses one trusted workspace scope.",
      );
    }
    if (byReference.has(identity))
      fail(
        "duplicate_definition",
        location,
        "Declare each exact revision once.",
      );
    byReference.set(identity, { definition, location });
  }

  const active = new Set<string>();
  const heights = new Map<string, number>();
  const ordered: LocatedDefinition[] = [];
  const visit = (
    reference: DefinitionReference,
    location: string,
    depth: number,
  ): number => {
    if (reference.scope !== plan.root.scope)
      fail(
        "definition_scope",
        location,
        "The child is outside the composition scope.",
      );
    const identity = key(reference);
    if (active.has(identity))
      fail(
        "composition_cycle",
        location,
        "A call repeats an ancestor revision.",
      );
    const prior = heights.get(identity);
    if (depth + (prior ?? 0) > MAX_SUBWORKFLOW_DEPTH) {
      fail(
        "composition_depth",
        location,
        `A call path may contain at most ${MAX_SUBWORKFLOW_DEPTH} child levels.`,
      );
    }
    if (prior !== undefined) return prior;
    const node = byReference.get(identity);
    if (!node)
      fail(
        "composition_missing_definition",
        location,
        "Declare the exact revision in this composition.",
      );
    active.add(identity);
    const callIds = new Set<string>();
    let height = 0;
    for (const [index, call] of node.definition.calls.entries()) {
      const callLocation = `${node.location}/calls/${index}`;
      if (callIds.has(call.id))
        fail(
          "duplicate_call",
          `${callLocation}/id`,
          "Call IDs must be unique in their owning definition.",
        );
      callIds.add(call.id);
      height = Math.max(
        height,
        1 + visit(call.child, `${callLocation}/child`, depth + 1),
      );
    }
    active.delete(identity);
    heights.set(identity, height);
    ordered.push(node);
    return height;
  };
  visit(plan.root, "/root", 0);
  for (const [identity, node] of byReference) {
    if (!heights.has(identity))
      fail(
        "composition_unreachable",
        node.location,
        "Every declared revision must be reachable from the root.",
      );
  }
  return ordered;
}

async function resolveCanonical(
  resolver: Pick<WorkflowDefinitions, "resolve">,
  reference: DefinitionReference,
  location: string,
): Promise<string> {
  try {
    const resolved = await resolver.resolve(reference);
    const actual = createHash("sha256")
      .update(resolved.canonical, "utf8")
      .digest("hex");
    if (
      resolved.reference.schema !== reference.schema ||
      key(resolved.reference) !== key(reference) ||
      actual !== reference.digest
    ) {
      fail(
        "definition_digest_mismatch",
        location,
        "The resolver did not return the exact pinned artifact.",
      );
    }
    return resolved.canonical;
  } catch (error) {
    if (error instanceof WorkflowDefinitionError)
      fail(error.code, location, error.message);
    throw error;
  }
}

function checkMappings(
  definition: CompositionDefinition,
  location: string,
  workflow: Workflow,
  workflows: ReadonlyMap<string, Workflow>,
  checks: MappingChecks,
  schema: WorkflowComposition["schema"],
) {
  for (const field of ["inputs", "outputs"] as const) {
    for (const [name, { type }] of Object.entries(workflow[field])) {
      checks.assignment(
        pointer(`${location}/workflow/${field}`, name),
        { kind: "json" },
        checks.reference(type),
      );
    }
  }

  const previous = new Map<string, Map<string, IrType>>();
  for (const [index, call] of definition.calls.entries()) {
    const base = `${location}/calls/${index}`;
    const child = workflows.get(key(call.child));
    if (!child)
      fail(
        "composition_missing_definition",
        `${base}/child`,
        "The child revision was not resolved.",
      );
    const iteration = call.forEach;
    if (call.humanWait) {
      const { prompt, responder } = call.humanWait;
      if (
        schema !== "aixand.workflow-composition/v3" ||
        !prompt.trim() ||
        Buffer.byteLength(prompt) > 2_000 ||
        responder !== responder.trim() ||
        /\p{Cc}/u.test(responder) ||
        Buffer.byteLength(responder) > 128
      ) {
        fail(
          "human_wait",
          `${base}/humanWait`,
          "A valid approval request requires composition v3.",
        );
      }
    }
    if (iteration) {
      if (
        schema === "aixand.workflow-composition/v1" ||
        iteration.parallelism > iteration.maxItems
      ) {
        fail(
          "composition_iteration",
          `${base}/forEach`,
          "Iteration requires v2 or later and parallelism no greater than maxItems.",
        );
      }
      checks.assignment(
        `${base}/forEach/collection`,
        { kind: "array", items: iteration.itemType },
        mappedValue(
          iteration.collection,
          workflow,
          previous,
          checks,
          `${base}/forEach/collection`,
        ),
      );
    }
    const bound = new Set<string>();
    for (const [argIndex, argument] of call.arguments.entries()) {
      const argLocation = `${base}/arguments/${argIndex}`;
      const input = own(child.inputs, argument.input);
      if (!input)
        fail(
          "unknown_child_input",
          `${argLocation}/input`,
          "The child has no input with this name.",
        );
      if (bound.has(argument.input))
        fail(
          "duplicate_child_input",
          `${argLocation}/input`,
          "Map each child input at most once.",
        );
      bound.add(argument.input);
      checks.assignment(
        `${argLocation}/value`,
        input.type,
        mappedValue(
          argument.value,
          workflow,
          previous,
          checks,
          `${argLocation}/value`,
          iteration?.itemType,
        ),
      );
    }
    for (const [name, input] of Object.entries(child.inputs)) {
      if (input.default === undefined && !bound.has(name)) {
        fail(
          "missing_child_input",
          pointer(`${base}/arguments`, name),
          "Supply this required child input.",
        );
      }
    }
    const exported = new Map<string, IrType>();
    for (const [resultIndex, result] of call.results.entries()) {
      const resultLocation = `${base}/results/${resultIndex}`;
      const output = own(child.outputs, result.output);
      if (!output)
        fail(
          "unknown_child_output",
          `${resultLocation}/output`,
          "The child has no output with this name.",
        );
      if (exported.has(result.as))
        fail(
          "duplicate_call_result",
          `${resultLocation}/as`,
          "Call result aliases must be unique.",
        );
      checks.assignment(
        resultLocation,
        result.type,
        checks.reference(output.type),
      );
      exported.set(
        result.as,
        iteration ? { kind: "array", items: result.type } : result.type,
      );
    }
    previous.set(call.id, exported);
  }
}

function own<Value>(
  record: Record<string, Value>,
  name: string,
): Value | undefined {
  return Object.hasOwn(record, name) ? record[name] : undefined;
}

function mappedValue(
  value: SubworkflowArgument,
  workflow: Workflow,
  previous: ReadonlyMap<string, Map<string, IrType>>,
  checks: MappingChecks,
  location: string,
  itemType?: IrType,
): Expression {
  if (value.source === "literal")
    return { kind: "literal", value: value.value };
  if (value.source === "iteration_item" || value.source === "iteration_index") {
    if (!itemType) {
      fail(
        "composition_iteration",
        location,
        "Item and index mappings require an iterated call.",
      );
    }
    return value.source === "iteration_item"
      ? checks.reference(itemType, value.path)
      : checks.reference({ kind: "integer" });
  }
  const type =
    value.source === "call_result"
      ? previous.get(value.call)?.get(value.name)
      : own(
          value.source === "parent_input" ? workflow.inputs : workflow.outputs,
          value.name,
        )?.type;
  if (!type)
    fail(
      "unknown_mapping_source",
      location,
      "Use a declared parent port or a result of an earlier call.",
    );
  return checks.reference(type, value.path);
}

/** Reduce mapping assertions to typed assignments in ordinary IR. */
class MappingChecks {
  private readonly workflow: Workflow = {
    ir_version: "0.1",
    inputs: {},
    outputs: {},
    body: { kind: "sequence", steps: [] },
  };
  private readonly locations = new Map<string, string>();
  private inputs = 0;

  reference(type: IrType, path?: PathSegment[]): Expression {
    const name = `source_${this.inputs++}`;
    this.workflow.inputs[name] = { type };
    return {
      kind: "ref",
      source: "input",
      name,
      ...(path?.length && { path }),
    };
  }

  assignment(location: string, type: IrType, value: Expression) {
    const name = `mapping_${this.locations.size}`;
    this.locations.set(name, location);
    this.workflow.outputs[name] = { type, value };
  }

  async validate(authoring: CompositionAuthoring) {
    if (!this.locations.size) return [];
    const result = await authoring.exportWorkflow(this.workflow);
    const diagnostics = remapOutputDiagnostics(
      result.diagnostics,
      this.locations,
    );
    if (result.valid) return diagnostics;
    throw new WorkflowCompositionError(
      "composition_mapping",
      diagnostics[0]?.location ?? "/definitions",
      "A call mapping failed portable IR validation.",
      diagnostics,
    );
  }
}
