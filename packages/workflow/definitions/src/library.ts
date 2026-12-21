import { createHash, randomUUID } from "node:crypto";
import { operationKey, operationScope } from "@conductor/operations";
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

export const workflowSubmissionFingerprint = z.strictObject({
  home: operationScope,
  submission_digest: z.string().regex(/^sha256:[a-f0-9]{64}$/),
  submission_key: operationKey,
});
export type WorkflowSubmissionFingerprint = z.infer<
  typeof workflowSubmissionFingerprint
>;

export const retireWorkflowTemplate = z.strictObject({
  workflowId: z.uuid(),
  revision,
  digest: savedWorkflowReference.shape.digest,
  reason: z.string().trim().min(1).max(512),
  key: saveWorkflowTemplate.shape.key,
});

type Retirement = z.output<typeof retireWorkflowTemplate>;
type RetirementRow = {
  retired_at: number | null;
  retirement_reason: string | null;
  retirement_decision_id: string | null;
};

type SavedRow = {
  sequence: number;
  id: string;
  revision: number;
  title: string;
  content: string;
  digest: string;
  updatedAt: number;
  intent: string;
  policy_decision_id: string | null;
} & RetirementRow;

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

  get registry() {
    const row = this.sqlite
      .prepare<[], { identity: string }>(
        "SELECT identity FROM saved_workflow_registry WHERE singleton = 1",
      )
      .get();
    if (!row)
      throw new WorkflowDefinitionError(
        "definition_unavailable",
        "The saved workflow registry identity is unavailable.",
      );
    return { identity: row.identity, scope: this.scope };
  }

  withActiveReferences<T>(
    references: readonly SavedWorkflowReference[],
    commit: () => T,
  ) {
    return this.sqlite
      .transaction(() => {
        for (const reference of references) this.assertActive(reference);
        return commit();
      })
      .immediate();
  }

  assertActive(reference: SavedWorkflowReference) {
    const row = this.lifecycle(reference);
    if (row.retired_at !== null)
      throw new WorkflowDefinitionError(
        "definition_retired",
        "This saved workflow revision has been retired.",
      );
  }

  recordExecutable(
    input: SavedWorkflowReference,
    fingerprint: WorkflowSubmissionFingerprint,
  ) {
    const reference = parse(savedWorkflowReference, input);
    const binding = parse(workflowSubmissionFingerprint, fingerprint);
    this.withActiveReferences([reference], () => {
      const retained = this.sqlite
        .prepare<
          [string, string],
          {
            scope: string;
            workflow_id: string;
            revision: number;
            revision_digest: string;
            submission_digest: string;
          }
        >(
          `SELECT scope, workflow_id, revision, revision_digest, submission_digest
           FROM saved_workflow_executables WHERE runner_home = ? AND submission_key = ?`,
        )
        .get(binding.home, binding.submission_key);
      if (retained) {
        if (
          retained.scope !== reference.scope ||
          retained.workflow_id !== reference.workflowId ||
          retained.revision !== reference.revision ||
          retained.revision_digest !== reference.digest ||
          retained.submission_digest !== binding.submission_digest
        )
          throw new WorkflowDefinitionError(
            "definition_conflict",
            "The Runner submission key already identifies a different saved executable.",
          );
        return;
      }
      this.sqlite
        .prepare(
          `INSERT INTO saved_workflow_executables
           (runner_home, submission_key, scope, workflow_id, revision, revision_digest, submission_digest)
           VALUES (?, ?, ?, ?, ?, ?, ?)`,
        )
        .run(
          binding.home,
          binding.submission_key,
          reference.scope,
          reference.workflowId,
          reference.revision,
          reference.digest,
          binding.submission_digest,
        );
    });
  }

  retainedRetirement(request: Retirement) {
    const reference = this.retirementReference(request);
    const row = this.lifecycle(reference);
    if (row.retired_at === null) return undefined;
    if (row.retirement_reason !== request.reason)
      throw new WorkflowDefinitionError(
        "definition_conflict",
        "This saved revision was already retired with a different reason.",
      );
    return { reference, ...this.retirement(row) };
  }

  retire(request: Retirement, decisionId?: string) {
    return this.sqlite
      .transaction(() => {
        const retained = this.retainedRetirement(request);
        if (retained) return retained;
        const reference = this.retirementReference(request);
        const retiredAt = Date.now();
        this.sqlite
          .prepare(
            `UPDATE saved_workflow_revisions
         SET retired_at = ?, retirement_reason = ?, retirement_decision_id = ?, retirement_key = ?
         WHERE scope = ? AND id = ? AND revision = ? AND digest = ?`,
          )
          .run(
            retiredAt,
            request.reason,
            decisionId ?? null,
            request.key,
            reference.scope,
            reference.workflowId,
            reference.revision,
            reference.digest,
          );
        return {
          reference,
          retiredAt,
          retirementReason: request.reason,
          ...(decisionId ? { retirementDecisionId: decisionId } : {}),
        };
      })
      .immediate();
  }

  private retirementReference(request: Retirement) {
    const prior = this.sqlite
      .prepare<[string, string], Pick<SavedRow, "id" | "revision" | "digest">>(
        "SELECT id, revision, digest FROM saved_workflow_revisions WHERE scope = ? AND retirement_key = ?",
      )
      .get(this.scope, request.key);
    if (
      prior &&
      (prior.id !== request.workflowId ||
        prior.revision !== request.revision ||
        prior.digest !== request.digest)
    )
      throw new WorkflowDefinitionError(
        "definition_conflict",
        "This key already identifies a different saved revision retirement.",
      );
    return savedWorkflowReference.parse({
      schema: "aixand.saved-workflow-ref/v1",
      scope: this.scope,
      workflowId: request.workflowId,
      revision: request.revision,
      digest: request.digest,
    });
  }

  private lifecycle(reference: SavedWorkflowReference) {
    if (reference.scope !== this.scope)
      throw new WorkflowDefinitionError(
        "definition_scope",
        "The saved workflow belongs to a different scope.",
      );
    const row = this.sqlite
      .prepare<[string, string, number, string], RetirementRow>(
        `SELECT retired_at, retirement_reason, retirement_decision_id
         FROM saved_workflow_revisions WHERE scope = ? AND id = ? AND revision = ? AND digest = ?`,
      )
      .get(
        reference.scope,
        reference.workflowId,
        reference.revision,
        reference.digest,
      );
    if (!row)
      throw new WorkflowDefinitionError(
        "definition_not_found",
        "The exact saved workflow revision was not found.",
      );
    return row;
  }

  private retirement(row: RetirementRow) {
    return row.retired_at === null
      ? {}
      : {
          retiredAt: row.retired_at,
          retirementReason: row.retirement_reason,
          ...(row.retirement_decision_id
            ? { retirementDecisionId: row.retirement_decision_id }
            : {}),
        };
  }

  save(input: z.input<typeof saveWorkflowTemplate>, policyDecisionId?: string) {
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
        const prior = this.savedRequest(key, intent);
        if (prior) return this.resolve(this.reference(prior));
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
            "INSERT INTO saved_workflow_revisions (scope, id, revision, title, content, digest, updatedAt, request_key, intent, policy_decision_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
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
            policyDecisionId ?? null,
          );
        return this.get({ workflowId: id, revision: next });
      })
      .immediate();
  }

  retainedSave(input: z.input<typeof saveWorkflowTemplate>) {
    const request = parse(saveWorkflowTemplate, input);
    const row = this.savedRequest(request.key, digest(encode(request)));
    return row && this.reference(row);
  }

  findReference(input: z.input<typeof workflowTemplateTarget>) {
    const { workflowId, revision } = parse(workflowTemplateTarget, input);
    const row = this.sqlite
      .prepare<
        [string, string, number | null, number | null],
        Pick<SavedRow, "id" | "revision" | "digest">
      >(
        "SELECT id, revision, digest FROM saved_workflow_revisions WHERE scope = ? AND id = ? AND (? IS NULL OR revision = ?) ORDER BY revision DESC LIMIT 1",
      )
      .get(this.scope, workflowId, revision ?? null, revision ?? null);
    return row && this.reference(row);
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
        Pick<
          SavedRow,
          "sequence" | "id" | "title" | "revision" | "updatedAt" | "retired_at"
        >
      >(
        `SELECT w.sequence, w.id, w.title, w.revision, w.updatedAt, w.retired_at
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
      workflows: rows.slice(0, limit).map((row) => ({
        id: row.id,
        title: row.title,
        revision: row.revision,
        updatedAt: row.updatedAt,
        ...(row.retired_at === null ? {} : { retiredAt: row.retired_at }),
      })),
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

  private savedRequest(key: string, intent: string) {
    const prior = this.sqlite
      .prepare<
        [string, string],
        Pick<SavedRow, "id" | "revision" | "digest" | "intent">
      >(
        "SELECT id, revision, digest, intent FROM saved_workflow_revisions WHERE scope = ? AND request_key = ?",
      )
      .get(this.scope, key);
    if (prior && prior.intent !== intent)
      throw new WorkflowDefinitionError(
        "definition_conflict",
        "This key already identifies a different workflow save.",
      );
    return prior;
  }

  private reference(row: Pick<SavedRow, "id" | "revision" | "digest">) {
    return savedWorkflowReference.parse({
      schema: "aixand.saved-workflow-ref/v1",
      scope: this.scope,
      workflowId: row.id,
      revision: row.revision,
      digest: row.digest,
    });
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
      reference: this.reference(row),
      ...this.retirement(row),
      ...(row.policy_decision_id
        ? { policyDecisionId: row.policy_decision_id }
        : {}),
    };
  }
}
