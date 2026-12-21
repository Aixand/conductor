import type {
  Diagnostic,
  IrVersion,
  Workflow,
} from "@conductor/workflow-authoring";
import { z } from "zod";

export const definitionReferenceSchema = z.strictObject({
  schema: z.literal("aixand.workflow-definition-ref/v1"),
  scope: z.string().regex(/^[a-zA-Z0-9][a-zA-Z0-9._:-]{0,127}$/),
  definitionId: z.string().regex(/^[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$/),
  digest: z.string().regex(/^[a-f0-9]{64}$/),
});

export const publishDefinitionSchema = z.strictObject({
  definitionId: definitionReferenceSchema.shape.definitionId,
  source: z.string().min(1),
  key: z.string().min(1).max(256).optional(),
});

export const retireDefinitionSchema = z.strictObject({
  reference: definitionReferenceSchema,
  reason: z.string().trim().min(1).max(512),
  key: publishDefinitionSchema.shape.key,
});

export const listDefinitionsSchema = z.strictObject({
  definitionId: definitionReferenceSchema.shape.definitionId.optional(),
  after: z.int().nonnegative().default(0),
  limit: z.int().min(1).max(100).default(50),
});

export type DefinitionReference = z.infer<typeof definitionReferenceSchema>;
export type PublishDefinition = z.input<typeof publishDefinitionSchema>;
export type RetireDefinition = z.input<typeof retireDefinitionSchema>;
export type ListDefinitions = z.input<typeof listDefinitionsSchema>;

export type PublishedDefinition = {
  reference: DefinitionReference;
  irVersion: IrVersion;
  publishedAt: number;
  sequence: number;
  policyDecisionId?: string;
  retirement?: { retiredAt: number; reason: string; policyDecisionId?: string };
};

/** The canonical bytes are the portable artifact. `workflow` is its parsed admission input. */
export type ResolvedDefinition = PublishedDefinition & {
  canonical: string;
  workflow: Workflow;
};

export type DefinitionPage = {
  revisions: PublishedDefinition[];
  nextAfter?: number;
};

/** A trusted host binds an implementation to the caller's authorized scope before calling it. */
export interface WorkflowDefinitions {
  publish(request: PublishDefinition): Promise<PublishedDefinition>;
  resolve(reference: DefinitionReference): Promise<ResolvedDefinition>;
  list(query?: ListDefinitions): Promise<DefinitionPage>;
  retire?(request: RetireDefinition): Promise<PublishedDefinition>;
  /** Verify that every exact reference is published and active in this registry. */
  assertActive?(
    references: readonly DefinitionReference[],
  ): void | Promise<void>;
}

export class WorkflowDefinitionError extends Error {
  constructor(
    readonly code:
      | "definition_scope"
      | "definition_not_found"
      | "definition_digest_mismatch"
      | "definition_invalid"
      | "definition_conflict"
      | "definition_retired"
      | "definition_unavailable"
      | "definition_request",
    message: string,
    readonly details?: { diagnostics: Diagnostic[] },
  ) {
    super(message);
    this.name = "WorkflowDefinitionError";
  }
}
