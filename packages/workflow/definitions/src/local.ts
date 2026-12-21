import { createHash, randomUUID } from "node:crypto";
import {
  closeSync,
  constants,
  fstatSync,
  lstatSync,
  mkdirSync,
  openSync,
  realpathSync,
  statSync,
} from "node:fs";
import { isAbsolute, join } from "node:path";
import { canonicalDigest } from "@conductor/operations";
import type {
  GovernedOperation,
  OperationPolicy,
} from "@conductor/operations/sentinel";
import type {
  Workflow,
  WorkflowAuthoring,
} from "@conductor/workflow-authoring";
import { localAuthoring } from "@conductor/workflow-authoring/local";
import Database from "better-sqlite3";
import { and, asc, eq, gt, isNull } from "drizzle-orm";
import { drizzle } from "drizzle-orm/better-sqlite3";
import { integer, sqliteTable, text } from "drizzle-orm/sqlite-core";
import type { z } from "zod";
import {
  type DefinitionPage,
  type DefinitionReference,
  definitionReferenceSchema,
  type ListDefinitions,
  listDefinitionsSchema,
  type PublishDefinition,
  type PublishedDefinition,
  publishDefinitionSchema,
  type ResolvedDefinition,
  type RetireDefinition,
  retireDefinitionSchema,
  WorkflowDefinitionError,
  type WorkflowDefinitions,
} from "./contracts.js";
import { LocalWorkflowLibrary } from "./library.js";
import { publicationEffects } from "./publication.js";

const definitions = sqliteTable("workflow_definitions", {
  sequence: integer().primaryKey({ autoIncrement: true }),
  scope: text().notNull(),
  definitionId: text("definition_id").notNull(),
  digest: text().notNull(),
  irVersion: text("ir_version", { enum: ["0.1", "0.2"] }).notNull(),
  canonical: text().notNull(),
  publishedAt: integer("published_at").notNull(),
  policyDecisionId: text("policy_decision_id"),
  retiredAt: integer("retired_at"),
  retirementReason: text("retirement_reason"),
  retirementDecisionId: text("retirement_decision_id"),
});
type DefinitionRow = typeof definitions.$inferSelect;

function parse<Value>(schema: z.ZodType<Value>, value: unknown): Value {
  const result = schema.safeParse(value);
  if (!result.success) {
    throw new WorkflowDefinitionError(
      "definition_request",
      "Invalid workflow definition request.",
    );
  }
  return result.data;
}

function digest(canonical: string): string {
  return createHash("sha256").update(canonical, "utf8").digest("hex");
}

function summary(row: Omit<DefinitionRow, "canonical">): PublishedDefinition {
  return {
    reference: {
      schema: "aixand.workflow-definition-ref/v1",
      scope: row.scope,
      definitionId: row.definitionId,
      digest: row.digest,
    },
    irVersion: row.irVersion,
    sequence: row.sequence,
    publishedAt: row.publishedAt,
    ...(row.policyDecisionId && { policyDecisionId: row.policyDecisionId }),
    ...(row.retiredAt !== null &&
      row.retirementReason !== null && {
        retirement: {
          retiredAt: row.retiredAt,
          reason: row.retirementReason,
          ...(row.retirementDecisionId && {
            policyDecisionId: row.retirementDecisionId,
          }),
        },
      }),
  };
}

function openDatabase(directory: string) {
  if (!isAbsolute(directory))
    throw new Error("Use an absolute workflow definition directory.");
  mkdirSync(directory, { recursive: true, mode: 0o700 });
  const home = realpathSync(directory);
  const owner = process.getuid?.();
  const info = statSync(home);
  if (
    !info.isDirectory() ||
    (owner !== undefined && (info.uid !== owner || (info.mode & 0o077) !== 0))
  ) {
    throw new Error(
      "Use a private workflow definition directory owned by the local user.",
    );
  }
  const path = join(home, "definitions.sqlite3");
  const existing = lstatSync(path, { throwIfNoEntry: false });
  if (existing && !existing.isFile())
    throw new Error("Use a regular workflow definition database file.");
  const file = openSync(
    path,
    constants.O_CREAT | constants.O_RDWR | (constants.O_NOFOLLOW ?? 0),
    0o600,
  );
  try {
    const stat = fstatSync(file);
    if (
      !stat.isFile() ||
      (owner !== undefined && (stat.uid !== owner || (stat.mode & 0o077) !== 0))
    ) {
      throw new Error("Use a private workflow definition database file.");
    }
  } finally {
    closeSync(file);
  }
  return new Database(path);
}

/** A local registry of immutable revisions in one trusted scope. */
export class LocalWorkflowDefinitions implements WorkflowDefinitions {
  readonly library: LocalWorkflowLibrary;
  private readonly sqlite: Database.Database;
  private readonly db;
  private readonly scope: string;

  constructor(
    directory: string,
    scope: string,
    private readonly authoring: Pick<WorkflowAuthoring, "validate">,
    private readonly policy?: OperationPolicy,
    private readonly bundledCatalog = false,
  ) {
    this.scope = parse(definitionReferenceSchema.shape.scope, scope);
    this.sqlite = openDatabase(directory);
    try {
      this.sqlite.pragma("busy_timeout = 5000");
      this.sqlite.pragma("journal_mode = WAL");
      this.sqlite.pragma("synchronous = FULL");
      this.sqlite
        .transaction(() => {
          const version = this.sqlite.pragma("user_version", { simple: true });
          if (version === 7) return;
          if (typeof version !== "number" || version < 0 || version > 6)
            throw new Error(
              "Unsupported workflow definition database version.",
            );
          if (version === 0)
            this.sqlite.exec(`
          CREATE TABLE workflow_definitions (
            sequence INTEGER PRIMARY KEY AUTOINCREMENT,
            scope TEXT NOT NULL,
            definition_id TEXT NOT NULL,
            digest TEXT NOT NULL,
            ir_version TEXT NOT NULL CHECK (ir_version IN ('0.1', '0.2')),
            canonical TEXT NOT NULL,
            published_at INTEGER NOT NULL,
            UNIQUE (scope, definition_id, digest)
          );
          CREATE INDEX workflow_definitions_scope ON workflow_definitions (scope, sequence);
          CREATE INDEX workflow_definitions_revisions ON workflow_definitions (scope, definition_id, sequence);
        `);
          if (version < 2)
            this.sqlite.exec(`
          CREATE TABLE saved_workflow_revisions (
            sequence INTEGER PRIMARY KEY AUTOINCREMENT,
            scope TEXT NOT NULL,
            id TEXT NOT NULL,
            revision INTEGER NOT NULL,
            title TEXT NOT NULL,
            content TEXT NOT NULL,
            digest TEXT NOT NULL,
            updatedAt INTEGER NOT NULL,
            request_key TEXT NOT NULL,
            intent TEXT NOT NULL,
            UNIQUE (scope, id, revision),
            UNIQUE (scope, request_key)
          );
          CREATE INDEX saved_workflows_scope ON saved_workflow_revisions (scope, sequence);
        `);
          if (version < 3)
            this.sqlite.exec(
              "ALTER TABLE workflow_definitions ADD COLUMN policy_decision_id TEXT",
            );
          if (version < 4)
            this.sqlite.exec(`
          ALTER TABLE workflow_definitions ADD COLUMN retired_at INTEGER;
          ALTER TABLE workflow_definitions ADD COLUMN retirement_reason TEXT;
          ALTER TABLE workflow_definitions ADD COLUMN retirement_decision_id TEXT;
        `);
          if (version < 5)
            this.sqlite.exec(
              "ALTER TABLE saved_workflow_revisions ADD COLUMN policy_decision_id TEXT",
            );
          if (version < 6) {
            this.sqlite.exec(`
          ALTER TABLE saved_workflow_revisions ADD COLUMN retired_at INTEGER;
          ALTER TABLE saved_workflow_revisions ADD COLUMN retirement_reason TEXT;
          ALTER TABLE saved_workflow_revisions ADD COLUMN retirement_decision_id TEXT;
          ALTER TABLE saved_workflow_revisions ADD COLUMN retirement_key TEXT;
          CREATE UNIQUE INDEX saved_workflow_retirement_keys
            ON saved_workflow_revisions(scope, retirement_key)
            WHERE retirement_key IS NOT NULL;
          CREATE TABLE saved_workflow_registry (
            singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
            identity TEXT NOT NULL
          );
        `);
            this.sqlite
              .prepare("INSERT INTO saved_workflow_registry VALUES (1, ?)")
              .run(randomUUID());
          }
          this.sqlite.exec(`
            CREATE TABLE saved_workflow_executables (
              runner_home TEXT NOT NULL,
              submission_key TEXT NOT NULL,
              scope TEXT NOT NULL,
              workflow_id TEXT NOT NULL,
              revision INTEGER NOT NULL,
              revision_digest TEXT NOT NULL,
              submission_digest TEXT NOT NULL,
              PRIMARY KEY (runner_home, submission_key)
            );
            PRAGMA user_version = 7;
          `);
        })
        .immediate();
      this.db = drizzle(this.sqlite);
      this.library = new LocalWorkflowLibrary(this.sqlite, this.scope);
    } catch (error) {
      this.sqlite.close();
      throw error;
    }
  }

  async publish(request: PublishDefinition): Promise<PublishedDefinition> {
    const { definitionId, source, key } = parse(
      publishDefinitionSchema,
      request,
    );
    const validated = await this.authoring.validate(source);
    if (!validated.valid) {
      throw new WorkflowDefinitionError(
        "definition_invalid",
        "Only valid workflow definitions can be published.",
        {
          diagnostics: validated.diagnostics,
        },
      );
    }
    const reference: DefinitionReference = {
      schema: "aixand.workflow-definition-ref/v1",
      scope: this.scope,
      definitionId,
      digest: digest(validated.canonical),
    };
    if (this.policy && this.find(reference)) {
      await this.authorizeRead(reference);
    } else {
      const decision = await this.authorize(
        "workflow.definition.publish",
        definitionId,
        {
          definition_digest: reference.digest,
          ir_version: validated.document.ir_version,
          ...(this.policy && {
            publication_effects: publicationEffects(
              JSON.parse(validated.canonical),
              this.bundledCatalog ? "bundled" : "custom",
            ),
          }),
        },
        key,
      );
      this.db
        .insert(definitions)
        .values({
          scope: reference.scope,
          definitionId,
          digest: reference.digest,
          irVersion: validated.document.ir_version,
          canonical: validated.canonical,
          publishedAt: Date.now(),
          policyDecisionId: decision,
        })
        .onConflictDoNothing({
          target: [
            definitions.scope,
            definitions.definitionId,
            definitions.digest,
          ],
        })
        .run();
    }
    const row = this.load(reference);
    if (row.irVersion !== validated.document.ir_version)
      throw versionMismatch();
    return summary(row);
  }

  async resolve(input: DefinitionReference): Promise<ResolvedDefinition> {
    const reference = parse(definitionReferenceSchema, input);
    this.requireScope(reference);
    await this.authorizeRead(reference);
    const row = this.load(reference);
    const workflow = JSON.parse(row.canonical) as Workflow;
    if (workflow.ir_version !== row.irVersion) throw versionMismatch();
    return { ...summary(row), canonical: row.canonical, workflow };
  }

  async retire(input: RetireDefinition): Promise<PublishedDefinition> {
    const { reference, reason, key } = parse(retireDefinitionSchema, input);
    this.requireScope(reference);
    const current = this.find(reference);
    if (current?.retiredAt != null) {
      await this.authorizeRead(reference);
      return this.retirementReceipt(this.load(reference), reason);
    }
    const decision = await this.authorize(
      "workflow.definition.retire",
      reference.definitionId,
      { definition_digest: reference.digest },
      key,
      { definition_digest: reference.digest, reason },
    );
    return this.sqlite
      .transaction(() => {
        const row = this.load(reference);
        if (row.retiredAt !== null) return this.retirementReceipt(row, reason);
        this.db
          .update(definitions)
          .set({
            retiredAt: Date.now(),
            retirementReason: reason,
            retirementDecisionId: decision,
          })
          .where(
            and(
              eq(definitions.sequence, row.sequence),
              isNull(definitions.retiredAt),
            ),
          )
          .run();
        return this.retirementReceipt(this.load(reference), reason);
      })
      .immediate();
  }

  assertActive(references: readonly DefinitionReference[]): void {
    this.sqlite.transaction(() => {
      const revision = this.sqlite.prepare<
        [string, string, string],
        { retired_at: number | null }
      >(
        `SELECT retired_at FROM workflow_definitions
         WHERE scope = ? AND definition_id = ? AND digest = ?`,
      );
      for (const reference of references) {
        this.requireScope(reference);
        const row = revision.get(
          reference.scope,
          reference.definitionId,
          reference.digest,
        );
        if (!row) {
          throw new WorkflowDefinitionError(
            "definition_not_found",
            "The exact workflow definition revision is unavailable in the registry.",
          );
        }
        if (row.retired_at !== null) {
          throw new WorkflowDefinitionError(
            "definition_retired",
            "This workflow definition revision has been retired.",
          );
        }
      }
    })();
  }

  private retirementReceipt(row: DefinitionRow, reason: string) {
    if (row.retirementReason !== reason)
      throw new WorkflowDefinitionError(
        "definition_conflict",
        "The workflow definition was already retired with a different reason.",
      );
    return summary(row);
  }

  private requireScope(reference: DefinitionReference) {
    if (reference.scope !== this.scope)
      throw new WorkflowDefinitionError(
        "definition_scope",
        "The definition belongs to a different scope.",
      );
  }

  private find(reference: DefinitionReference): DefinitionRow | undefined {
    return this.db
      .select()
      .from(definitions)
      .where(
        and(
          eq(definitions.scope, this.scope),
          eq(definitions.definitionId, reference.definitionId),
          eq(definitions.digest, reference.digest),
        ),
      )
      .get();
  }

  private load(reference: DefinitionReference): DefinitionRow {
    const row = this.find(reference);
    if (!row)
      throw new WorkflowDefinitionError(
        "definition_not_found",
        "The exact workflow revision was not found.",
      );
    if (digest(row.canonical) !== reference.digest) {
      throw new WorkflowDefinitionError(
        "definition_digest_mismatch",
        "The stored workflow bytes do not match the revision digest.",
      );
    }
    return row;
  }

  async list(input: ListDefinitions = {}): Promise<DefinitionPage> {
    const { definitionId, after, limit } = parse(listDefinitionsSchema, input);
    await this.authorize(
      "workflow.definition.list",
      definitionId ?? this.scope,
      {
        definition_id: definitionId ?? null,
        after,
        limit,
      },
    );
    const rows = this.db
      .select({
        scope: definitions.scope,
        definitionId: definitions.definitionId,
        digest: definitions.digest,
        irVersion: definitions.irVersion,
        sequence: definitions.sequence,
        publishedAt: definitions.publishedAt,
        policyDecisionId: definitions.policyDecisionId,
        retiredAt: definitions.retiredAt,
        retirementReason: definitions.retirementReason,
        retirementDecisionId: definitions.retirementDecisionId,
      })
      .from(definitions)
      .where(
        and(
          eq(definitions.scope, this.scope),
          gt(definitions.sequence, after),
          definitionId === undefined
            ? undefined
            : eq(definitions.definitionId, definitionId),
        ),
      )
      .orderBy(asc(definitions.sequence))
      .limit(limit + 1)
      .all();
    const revisions = rows.slice(0, limit).map(summary);
    return {
      revisions,
      ...(rows.length > limit && { nextAfter: revisions.at(-1)?.sequence }),
    };
  }

  private authorizeRead(reference: DefinitionReference) {
    return this.authorize("workflow.definition.read", reference.definitionId, {
      definition_digest: reference.digest,
    });
  }

  private authorize(
    operation: string,
    target: string,
    context: NonNullable<GovernedOperation["context"]>,
    key?: string,
    parameters?: GovernedOperation["parameters"],
  ) {
    if (!this.policy) return undefined;
    const route = `definitions:${digest(this.sqlite.name)}`;
    const intentDigest = canonicalDigest([
      operation,
      this.scope,
      route,
      target,
      context,
      ...(parameters === undefined ? [] : [parameters]),
    ]);
    return this.policy.authorize({
      operation,
      operationKey: key ?? `definition:${intentDigest}`,
      scope: this.scope,
      route,
      target,
      intentDigest,
      context,
      parameters,
    });
  }

  close(): void {
    this.sqlite.close();
  }
}

function versionMismatch(): WorkflowDefinitionError {
  return new WorkflowDefinitionError(
    "definition_digest_mismatch",
    "The stored IR version does not match the published artifact.",
  );
}

/** Use a trusted, frontend-enabled Conductor IR CLI for publication validation. */
export function openLocalWorkflowDefinitions(options: {
  directory: string;
  scope: string;
  irCliPath: string;
  catalogPaths?: readonly string[];
  policy?: OperationPolicy;
}): LocalWorkflowDefinitions {
  if (!isAbsolute(options.irCliPath))
    throw new Error("Use an absolute Workflow IR CLI path.");
  return new LocalWorkflowDefinitions(
    options.directory,
    options.scope,
    localAuthoring(options.irCliPath, options.catalogPaths),
    options.policy,
    !options.catalogPaths?.length,
  );
}
