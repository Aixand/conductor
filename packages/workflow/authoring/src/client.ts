import type { z } from "zod";
import type {
  Catalog,
  IrType,
  IrVersion,
  Json,
  OperationIdentity,
  Reference,
  Workflow,
} from "./ir.js";
import { authoringSchema, response, results } from "./schemas.js";

export type Diagnostic = {
  code: string;
  message: string;
  location: string;
  severity: "error" | "warning";
  invocation_id?: string;
  operation?: OperationIdentity;
};

/** Structurally valid drafts keep their parsed document even when semantic checks fail. */
export type Validation = { diagnostics: Diagnostic[] } & (
  | { valid: true; document: Workflow; canonical: string }
  | { valid: false; phase: "structural" }
  | { valid: false; phase: "semantic"; document: Workflow }
);

export type ImportedWorkflow = { source: string; validation: Validation };
export type ReferenceOption = { label: string; value: Reference; type: IrType };
export type ExampleVariant = "hand" | "python" | "branch" | "branch-python";
export type SequencePosition = { before: number; sequence?: string };

/** A one-based Unicode span from the restricted Python compiler. End positions are exclusive. */
export type SourceSpan = {
  file: string;
  line: number;
  column: number;
  end_line: number;
  end_column: number;
};
export type Compilation = {
  language: "python";
  ir_version: IrVersion;
  document: Workflow;
  canonical: string;
  source_map: Record<string, SourceSpan>;
};

export type AuthoringOperation =
  | { op: "catalogs" }
  | { op: "validate"; source: string }
  | ({ op: "references"; source: string; expected: IrType } & SequencePosition)
  | { op: "example"; variant: ExampleVariant }
  | { op: "compile"; language: "python"; source: string; filename?: string };

export type AuthoringRequest = {
  schema: typeof authoringSchema;
  operation: AuthoringOperation;
};

/** Exchange one v1 request and return the service response before SDK decoding. */
export type AuthoringTransport = (
  request: AuthoringRequest,
) => Promise<unknown>;

/** A structured failure returned by the authoring service. */
export class AuthoringError extends Error {
  constructor(
    readonly code: string,
    message: string,
    readonly details?: Json,
  ) {
    super(message);
    this.name = "AuthoringError";
  }
}

/** The transport returned an incompatible or malformed response. */
export class AuthoringProtocolError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "AuthoringProtocolError";
  }
}

/** Portable workflow authoring through the same Rust service used by Suite. */
export class WorkflowAuthoring {
  constructor(private readonly exchange: AuthoringTransport) {}

  async catalogs(): Promise<Catalog[]> {
    const result = await this.request({ op: "catalogs" }, results.catalogs);
    return result.catalogs;
  }

  /** Send exact JSON text so Rust sees duplicate keys and original number lexemes. */
  validate(source: string): Promise<Validation> {
    return this.request({ op: "validate", source }, results.validate);
  }

  /** Retain the source text and validation outcome for valid or invalid drafts. */
  async importWorkflow(source: string): Promise<ImportedWorkflow> {
    return { source, validation: await this.validate(source) };
  }

  /** A valid result contains the exact canonical JSON to export or hand to a runner. */
  async exportWorkflow(source: Workflow | string): Promise<Validation> {
    return this.validate(
      typeof source === "string"
        ? source
        : JSON.stringify(source, (_key, value: unknown) => {
            if (typeof value === "number" && !Number.isFinite(value)) {
              throw new TypeError("Workflow JSON requires finite numbers");
            }
            return value;
          }),
    );
  }

  /** Query the references visible at one sequence insertion position. */
  references(
    source: string,
    expected: IrType,
    position: SequencePosition,
  ): Promise<ReferenceOption[]> {
    return this.request(
      { ...position, op: "references", source, expected },
      results.references,
    );
  }

  async example(variant: ExampleVariant): Promise<Workflow> {
    const result = await this.request(
      { op: "example", variant },
      results.example,
    );
    return result.document;
  }

  compilePython(source: string, filename?: string): Promise<Compilation> {
    return this.request(
      { op: "compile", language: "python", source, filename },
      results.compile,
    );
  }

  private async request<Result>(
    operation: AuthoringOperation,
    result: z.ZodType<Result>,
  ): Promise<Result> {
    const value = await this.exchange({ schema: authoringSchema, operation });
    const decoded = response.safeParse(value);
    if (!decoded.success)
      throw new AuthoringProtocolError(
        "Invalid workflow authoring v1 response",
      );
    if (decoded.data.status === "error") {
      const { code, message, details } = decoded.data.error;
      throw new AuthoringError(code, message, details);
    }
    const payload = decoded.data.result;
    if (!result.safeParse(payload).success) {
      throw new AuthoringProtocolError(
        `Invalid workflow authoring result for ${operation.op}`,
      );
    }
    // Return the host's payload after checking its shape so no document keys are transformed.
    return payload as Result;
  }
}
