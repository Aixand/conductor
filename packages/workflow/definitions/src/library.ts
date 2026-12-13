import { createHash, randomUUID } from "node:crypto";
import type Database from "better-sqlite3";
import { z } from "zod";
import { WorkflowDefinitionError } from "./contracts.js";

const object = z.record(z.string(), z.json());
const stepId = z.string().regex(/^[A-Za-z0-9_-]{1,64}$/);
const revision = z.int().positive();
const nativeStep = z.looseObject({
  id: stepId,
  title: z.string().trim().min(1).max(120),
  instruction: z.string().trim().min(1).max(24_000),
  depends_on: z.array(stepId).max(15).optional(),
  input_names: z.array(z.never()).optional(),
});
const nativeTemplate = z.looseObject({
  format: z.literal("aixand.chat-workflow"),
  version: z.literal(2),
  steps: z.array(nativeStep).min(1).max(16),
  delivery_step: stepId,
  require_explicit_access: z.boolean().optional(),
  inputs: z.record(z.string(), z.never()).optional(),
});
const graphTemplate = z.looseObject({
  format: z.literal("aixand.workflow-graph"),
  version: z.literal(2),
  workflow: z.looseObject({
    ir_version: z.enum(["0.1", "0.2"]),
    body: object,
  }),
  context: object.optional(),
  dependencies: z.record(z.string(), z.array(z.string())),
  groups: z.record(z.string(), z.array(z.string())),
});
const template = z.discriminatedUnion("format", [
  nativeTemplate,
  graphTemplate,
]);

export const saveWorkflowTemplate = z.strictObject({
  key: z.string().min(1).max(256),
  workflowId: z.uuid().optional(),
  expectedRevision: revision.optional(),
  title: z.string().trim().min(1).max(120),
  workflow: object,
});
export const workflowTemplateTarget = z.strictObject({
  workflowId: z.uuid(),
  revision: revision.optional(),
});
export const listWorkflowTemplates = z.strictObject({
  workflowId: z.uuid().optional(),
  before: revision.optional(),
  limit: z.int().min(1).max(100).default(100),
});
export const savedWorkflowReference = z.strictObject({
  schema: z.literal("aixand.saved-workflow-ref/v1"),
  scope: z.string().min(1).max(128),
  workflowId: z.uuid(),
  revision,
  digest: z.string().regex(/^[a-f0-9]{64}$/),
});
export type SavedWorkflowReference = z.infer<typeof savedWorkflowReference>;

type SavedRow = {
  sequence: number;
  id: string;
  revision: number;
  title: string;
  content: string;
  digest: string;
  updatedAt: number;
  intent: string;
};

function encode(value: unknown): string {
  return JSON.stringify(value, (_key, item) =>
    item !== null && typeof item === "object" && !Array.isArray(item)
      ? Object.fromEntries(
          Object.keys(item)
            .sort()
            .map((key) => [key, item[key]]),
        )
      : item,
  );
}

function digest(value: string): string {
  return createHash("sha256").update(value, "utf8").digest("hex");
}

function parse<Value>(schema: z.ZodType<Value>, value: unknown): Value {
  const parsed = schema.safeParse(value);
  if (!parsed.success) {
    throw new WorkflowDefinitionError(
      "definition_request",
      "Invalid saved workflow request.",
    );
  }
  return parsed.data;
}

function validateTemplate(workflow: unknown) {
  const parsed = template.safeParse(workflow);
  const invalid = (message: string) =>
    new WorkflowDefinitionError("definition_invalid", message);
  if (!parsed.success) {
    throw invalid(
      "Save a version 2 native chat template without named inputs or a compiled executable graph.",
    );
  }
  const saved = parsed.data;
  if (saved.format !== "aixand.chat-workflow") return;
  const ids = new Set(saved.steps.map((step) => step.id));
  if (ids.size !== saved.steps.length || !ids.has(saved.delivery_step))
    throw invalid(
      "Use unique stage identities and select an existing delivery stage.",
    );
  for (const step of saved.steps) {
    const dependencies = step.depends_on ?? [];
    if (
      new Set(dependencies).size !== dependencies.length ||
      dependencies.some((id) => !ids.has(id) || id === step.id)
    )
      throw invalid(
        "Workflow dependencies must reference distinct other stages.",
      );
    if (saved.require_explicit_access && !step.permission_mode)
      throw invalid("This workflow requires explicit access for every stage.");
  }
  const seen = new Set<string>();
  for (let i = 0; i < saved.steps.length; i++) {
    for (const step of saved.steps) {
      const dependencies = step.depends_on ?? [];
      if (dependencies.every((id) => seen.has(id))) seen.add(step.id);
    }
    if (seen.size === ids.size) return;
  }
  throw invalid("Workflow dependencies contain a cycle.");
}

/** Immutable Runner templates recorded alongside portable IR in the definition registry. */
export class LocalWorkflowLibrary {
  constructor(
    private readonly sqlite: Database.Database,
    private readonly scope: string,
  ) {}

  save(input: z.input<typeof saveWorkflowTemplate>) {
    const request = parse(saveWorkflowTemplate, input);
    const { key, title, workflow, workflowId, expectedRevision } = request;
    const content = encode(workflow);
    if (Buffer.byteLength(content, "utf8") > 512_000)
      throw new WorkflowDefinitionError(
        "definition_invalid",
        "Workflow definition exceeds 512 KB.",
      );
    const intent = digest(encode(request));
    return this.sqlite
      .transaction(() => {
        const prior = this.sqlite
          .prepare<[string, string], SavedRow>(
            "SELECT * FROM saved_workflow_revisions WHERE scope = ? AND request_key = ?",
          )
          .get(this.scope, key);
        if (prior) {
          if (prior.intent !== intent)
            throw new WorkflowDefinitionError(
              "definition_conflict",
              "This key already identifies a different workflow save.",
            );
          return this.artifact(prior);
        }
        const id = workflowId ?? randomUUID();
        const current = this.find(id);
        if (current?.revision !== expectedRevision)
          throw new WorkflowDefinitionError(
            "definition_conflict",
            "Read the current workflow revision before saving.",
          );
        validateTemplate(workflow);
        const next = (current?.revision ?? 0) + 1;
        const fingerprint = digest(encode([title, workflow]));
        this.sqlite
          .prepare(
            "INSERT INTO saved_workflow_revisions (scope, id, revision, title, content, digest, updatedAt, request_key, intent) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
          )
          .run(
            this.scope,
            id,
            next,
            title,
            content,
            fingerprint,
            Date.now(),
            key,
            intent,
          );
        return this.get({ workflowId: id, revision: next });
      })
      .immediate();
  }

  get(input: z.input<typeof workflowTemplateTarget>) {
    const { workflowId, revision } = parse(workflowTemplateTarget, input);
    const row = this.find(workflowId, revision);
    if (!row)
      throw new WorkflowDefinitionError(
        "definition_not_found",
        "Saved workflow was not found.",
      );
    return this.artifact(row);
  }

  resolve(input: SavedWorkflowReference) {
    const reference = parse(savedWorkflowReference, input);
    if (reference.scope !== this.scope)
      throw new WorkflowDefinitionError(
        "definition_scope",
        "The saved workflow belongs to a different scope.",
      );
    const saved = this.get({
      workflowId: reference.workflowId,
      revision: reference.revision,
    });
    if (saved.reference.digest !== reference.digest)
      throw new WorkflowDefinitionError(
        "definition_digest_mismatch",
        "The saved revision does not match the supplied digest.",
      );
    return saved;
  }

  list(input: z.input<typeof listWorkflowTemplates> = {}) {
    const { workflowId, before, limit } = parse(listWorkflowTemplates, input);
    const rows = this.sqlite
      .prepare<
        [string, string | null, string | null, number, number],
        Pick<SavedRow, "sequence" | "id" | "title" | "revision" | "updatedAt">
      >(
        `SELECT w.sequence, w.id, w.title, w.revision, w.updatedAt
         FROM saved_workflow_revisions AS w
         WHERE w.scope = ? AND (? IS NULL OR w.id = ?) AND w.sequence < ?
           AND NOT EXISTS (
             SELECT 1 FROM saved_workflow_revisions AS newer
             WHERE newer.scope = w.scope AND newer.id = w.id AND newer.revision > w.revision
           )
         ORDER BY w.sequence DESC LIMIT ?`,
      )
      .all(
        this.scope,
        workflowId ?? null,
        workflowId ?? null,
        before ?? Number.MAX_SAFE_INTEGER,
        limit + 1,
      );
    return {
      workflows: rows.slice(0, limit).map(({ sequence: _, ...row }) => row),
      nextBefore: rows.length > limit ? rows[limit - 1]?.sequence : null,
    };
  }

  private find(id: string, revision?: number) {
    return this.sqlite
      .prepare<[string, string, number | null, number | null], SavedRow>(
        `SELECT * FROM saved_workflow_revisions
         WHERE scope = ? AND id = ? AND (? IS NULL OR revision = ?) ORDER BY revision DESC LIMIT 1`,
      )
      .get(this.scope, id, revision ?? null, revision ?? null);
  }

  private artifact(row: SavedRow) {
    const workflow = parse(object, JSON.parse(row.content));
    if (digest(encode([row.title, workflow])) !== row.digest)
      throw new WorkflowDefinitionError(
        "definition_digest_mismatch",
        "The stored workflow template does not match its revision digest.",
      );
    return {
      id: row.id,
      revision: row.revision,
      title: row.title,
      updatedAt: row.updatedAt,
      workflow,
      reference: savedWorkflowReference.parse({
        schema: "aixand.saved-workflow-ref/v1",
        scope: this.scope,
        workflowId: row.id,
        revision: row.revision,
        digest: row.digest,
      }),
    };
  }
}
