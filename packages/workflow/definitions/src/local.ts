import { createHash } from "node:crypto";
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
import type {
  Workflow,
  WorkflowAuthoring,
} from "@conductor/workflow-authoring";
import { localAuthoring } from "@conductor/workflow-authoring/local";
import Database from "better-sqlite3";
import { and, asc, eq, gt } from "drizzle-orm";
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
  WorkflowDefinitionError,
  type WorkflowDefinitions,
} from "./contracts.js";
import { LocalWorkflowLibrary } from "./library.js";

const definitions = sqliteTable("workflow_definitions", {
  sequence: integer().primaryKey({ autoIncrement: true }),
  scope: text().notNull(),
  definitionId: text("definition_id").notNull(),
  digest: text().notNull(),
  irVersion: text("ir_version", { enum: ["0.1", "0.2"] }).notNull(),
  canonical: text().notNull(),
  publishedAt: integer("published_at").notNull(),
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
          if (version === 2) return;
          if (version !== 0 && version !== 1)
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
          PRAGMA user_version = 2;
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
    const { definitionId, source } = parse(publishDefinitionSchema, request);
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
    this.db
      .insert(definitions)
      .values({
        scope: reference.scope,
        definitionId,
        digest: reference.digest,
        irVersion: validated.document.ir_version,
        canonical: validated.canonical,
        publishedAt: Date.now(),
      })
      .onConflictDoNothing({
        target: [
          definitions.scope,
          definitions.definitionId,
          definitions.digest,
        ],
      })
      .run();
    const row = this.load(reference);
    if (row.irVersion !== validated.document.ir_version)
      throw versionMismatch();
    return summary(row);
  }

  async resolve(input: DefinitionReference): Promise<ResolvedDefinition> {
    const reference = parse(definitionReferenceSchema, input);
    if (reference.scope !== this.scope) {
      throw new WorkflowDefinitionError(
        "definition_scope",
        "The definition belongs to a different scope.",
      );
    }
    const row = this.load(reference);
    const workflow = JSON.parse(row.canonical) as Workflow;
    if (workflow.ir_version !== row.irVersion) throw versionMismatch();
    return { ...summary(row), canonical: row.canonical, workflow };
  }

  private load(reference: DefinitionReference): DefinitionRow {
    const row = this.db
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
    const rows = this.db
      .select({
        scope: definitions.scope,
        definitionId: definitions.definitionId,
        digest: definitions.digest,
        irVersion: definitions.irVersion,
        sequence: definitions.sequence,
        publishedAt: definitions.publishedAt,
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
}): LocalWorkflowDefinitions {
  if (!isAbsolute(options.irCliPath))
    throw new Error("Use an absolute Workflow IR CLI path.");
  return new LocalWorkflowDefinitions(
    options.directory,
    options.scope,
    localAuthoring(options.irCliPath, options.catalogPaths),
  );
}
