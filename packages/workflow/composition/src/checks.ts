import type {
  Diagnostic,
  Validation,
  Workflow,
  WorkflowAuthoring,
} from "@conductor/workflow-authoring";

export type CompositionAuthoring = Pick<WorkflowAuthoring, "exportWorkflow">;
export type ValidatedWorkflow = Extract<Validation, { valid: true }>;

export class WorkflowCompositionError extends Error {
  constructor(
    readonly code: string,
    readonly location: string,
    message: string,
    readonly diagnostics?: Diagnostic[],
  ) {
    super(message);
    this.name = "WorkflowCompositionError";
  }
}

export function pointer(base: string, key: string | number): string {
  return `${base}/${String(key).replaceAll("~", "~0").replaceAll("/", "~1")}`;
}

export async function validatedWorkflow(
  authoring: CompositionAuthoring,
  workflow: Workflow | string,
  location: string,
  outputLocations?: ReadonlyMap<string, string>,
): Promise<ValidatedWorkflow> {
  const result = await authoring.exportWorkflow(workflow);
  if (!result.valid) {
    const diagnostics = outputLocations
      ? remapOutputDiagnostics(result.diagnostics, outputLocations)
      : result.diagnostics;
    throw new WorkflowCompositionError(
      "composition_validation",
      location,
      "The workflow failed portable IR validation.",
      diagnostics,
    );
  }
  return result;
}

export function remapOutputDiagnostics(
  diagnostics: Diagnostic[],
  locations: ReadonlyMap<string, string>,
): Diagnostic[] {
  return diagnostics.map((diagnostic) => {
    const [, section, name, field] = diagnostic.location.split("/");
    const location =
      section === "outputs" && name ? locations.get(name) : undefined;
    if (!location) return diagnostic;
    const prefix = `/outputs/${name}`;
    const suffix = diagnostic.location.slice(
      prefix.length +
        (field === "value" || field === "type" ? field.length + 1 : 0),
    );
    return { ...diagnostic, location: `${location}${suffix}` };
  });
}
