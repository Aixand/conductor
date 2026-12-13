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
import Database from "better-sqlite3";
import { and, asc, eq, gt, sql } from "drizzle-orm";
import { drizzle } from "drizzle-orm/better-sqlite3";
import { integer, sqliteTable, text, unique } from "drizzle-orm/sqlite-core";
import { z } from "zod";
import { installOperationFeed, readOperationFeed } from "./feed.js";
import { operationPageSchema } from "./observation.js";

export const operationScope = z
  .string()
  .regex(/^[a-zA-Z0-9][a-zA-Z0-9._:-]{0,127}$/);
export const operationKey = z
  .string()
  .refine(
    (key) => key.trim().length > 0 && Buffer.byteLength(key) <= 256,
    "An operation key must contain 1–256 bytes of nonempty text.",
  );
export type OperationIdentity = { scope: string; kind: string; key: string };
export type OwnerRoute = { owner: string; route: string };
type OwnerReservation = OwnerRoute & { ownerKey?: string };
export type Admission = {
  digest: string;
  parentOperationId?: string;
};

const operations = sqliteTable(
  "operations",
  {
    id: text().primaryKey(),
    scope: text().notNull(),
    kind: text().notNull(),
    key: text("operation_key").notNull(),
    digest: text(),
    owner: text().notNull(),
    route: text().notNull(),
    ownerKey: text("owner_key").notNull(),
    externalId: text("external_id"),
    parentOperationId: text("parent_operation_id"),
    cancellationRequested: integer("cancellation_requested", {
      mode: "boolean",
    })
      .notNull()
      .default(false),
    revision: integer().notNull().default(1),
  },
  (row) => [
    unique().on(row.scope, row.kind, row.key),
    unique().on(row.owner, row.route, row.ownerKey),
    unique().on(row.owner, row.route, row.externalId),
  ],
);

export type OperationRecord = typeof operations.$inferSelect;

export function openPrivateDatabase(
  directory: string,
  filename: string,
): Database.Database {
  if (!isAbsolute(directory))
    throw new Error("Use an absolute operation directory.");
  if (!/^[a-z0-9-]+\.sqlite3$/u.test(filename))
    throw new Error("Use a local SQLite file name.");
  mkdirSync(directory, { recursive: true, mode: 0o700 });
  const home = realpathSync(directory);
  const owner = process.getuid?.();
  const info = statSync(home);
  if (
    !info.isDirectory() ||
    (owner !== undefined && (info.uid !== owner || (info.mode & 0o077) !== 0))
  ) {
    throw new Error(
      "Use a private operation directory owned by the local user.",
    );
  }
  const path = join(home, filename);
  const existing = lstatSync(path, { throwIfNoEntry: false });
  if (existing && !existing.isFile())
    throw new Error("Use a regular operation database file.");
  const file = openSync(
    path,
    constants.O_CREAT |
      constants.O_RDWR |
      (constants.O_NOFOLLOW ?? 0) |
      (constants.O_NONBLOCK ?? 0),
    0o600,
  );
  try {
    const stat = fstatSync(file);
    if (
      !stat.isFile() ||
      (owner !== undefined && (stat.uid !== owner || (stat.mode & 0o077) !== 0))
    ) {
      throw new Error("Use a private operation database file.");
    }
  } finally {
    closeSync(file);
  }
  return new Database(path);
}

export class OperationJournal {
  private readonly sqlite: Database.Database;
  private readonly db;

  constructor(directory: string) {
    this.sqlite = openPrivateDatabase(directory, "operations.sqlite3");
    try {
      this.sqlite.pragma("busy_timeout = 5000");
      this.sqlite.pragma("journal_mode = WAL");
      this.sqlite.pragma("synchronous = FULL");
      this.sqlite.pragma("foreign_keys = ON");
      this.sqlite
        .transaction(() => {
          const version = this.sqlite.pragma("user_version", { simple: true });
          if (version === 1) return;
          if (version !== 0)
            throw new Error("Unsupported operation database version.");
          this.sqlite.exec(`
          CREATE TABLE operations (
            id TEXT PRIMARY KEY NOT NULL,
            scope TEXT NOT NULL,
            kind TEXT NOT NULL,
            operation_key TEXT NOT NULL,
            digest TEXT,
            owner TEXT NOT NULL,
            route TEXT NOT NULL,
            owner_key TEXT NOT NULL,
            external_id TEXT,
            parent_operation_id TEXT REFERENCES operations(id),
            cancellation_requested INTEGER NOT NULL DEFAULT 0,
            revision INTEGER NOT NULL DEFAULT 1,
            UNIQUE (scope, kind, operation_key),
            UNIQUE (owner, route, owner_key),
            UNIQUE (owner, route, external_id)
          );
          PRAGMA user_version = 1;
        `);
        })
        .immediate();
      this.sqlite
        .transaction(() =>
          installOperationFeed(this.sqlite, "operations", {
            scope: "NEW.scope",
            route: "NEW.route",
            kind: "NEW.kind",
            key: "NEW.operation_key",
            evidence: `json_object('key', NEW.operation_key, 'operationId', NEW.id,
          'ownerKey', NEW.owner_key, 'jobId', NEW.external_id, 'parentOperationId', NEW.parent_operation_id,
          'cancellationRequested', NEW.cancellation_requested)`,
          }),
        )
        .immediate();
      this.db = drizzle(this.sqlite);
    } catch (error) {
      this.sqlite.close();
      throw error;
    }
  }

  close() {
    this.sqlite.close();
  }

  changes(
    scope: string,
    kind: string,
    owner: OwnerRoute,
    after: number,
    limit: number,
    relatedKindPrefix?: string,
  ) {
    return readOperationFeed(
      this.sqlite,
      { scope, id: owner.route, kinds: [kind], kindPrefix: relatedKindPrefix },
      after,
      limit,
    );
  }

  lookup(identity: OperationIdentity): OperationRecord | undefined {
    return this.db
      .select()
      .from(operations)
      .where(
        and(
          eq(operations.scope, identity.scope),
          eq(operations.kind, identity.kind),
          eq(operations.key, identity.key),
        ),
      )
      .get();
  }

  lookupId(id: string, scope: string, owner: OwnerRoute) {
    return this.db
      .select()
      .from(operations)
      .where(
        and(
          eq(operations.id, id),
          eq(operations.scope, scope),
          eq(operations.owner, owner.owner),
          eq(operations.route, owner.route),
        ),
      )
      .get();
  }

  list(
    scope: string,
    kind: string,
    owner: OwnerRoute,
    input: z.input<typeof operationPageSchema>,
  ) {
    const { after, limit } = operationPageSchema.parse(input);
    const cursor = sql<number>`rowid`;
    const records = this.db
      .select({ cursor, operation: operations })
      .from(operations)
      .where(
        and(
          eq(operations.scope, operationScope.parse(scope)),
          eq(operations.kind, kind),
          eq(operations.owner, owner.owner),
          eq(operations.route, owner.route),
          gt(cursor, after),
        ),
      )
      .orderBy(asc(cursor))
      .limit(limit + 1)
      .all();
    const page = records.slice(0, limit);
    return {
      records: page,
      nextAfter: records.length > limit ? (page.at(-1)?.cursor ?? null) : null,
    };
  }

  lookupExternal(scope: string, kind: string, owner: OwnerRoute, id: string) {
    return this.db
      .select()
      .from(operations)
      .where(
        and(
          eq(operations.scope, scope),
          eq(operations.kind, kind),
          eq(operations.owner, owner.owner),
          eq(operations.route, owner.route),
          eq(operations.externalId, id),
        ),
      )
      .get();
  }

  lookupOwnerKey(scope: string, kind: string, owner: OwnerRoute, key: string) {
    return this.db
      .select()
      .from(operations)
      .where(
        and(
          eq(operations.scope, scope),
          eq(operations.kind, kind),
          eq(operations.owner, owner.owner),
          eq(operations.route, owner.route),
          eq(operations.ownerKey, key),
        ),
      )
      .get();
  }

  admit(
    identity: OperationIdentity,
    owner: OwnerReservation,
    intent: Admission,
  ) {
    return this.reserve(identity, owner, (record) => {
      if (record.digest !== null) {
        if (
          record.digest !== intent.digest ||
          record.parentOperationId !== (intent.parentOperationId ?? null)
        ) {
          throw Object.assign(
            new Error("The operation key already identifies different intent."),
            { code: "conflict" },
          );
        }
        return record;
      }
      if (intent.parentOperationId) {
        const parent = this.db
          .select({ scope: operations.scope })
          .from(operations)
          .where(eq(operations.id, intent.parentOperationId))
          .get();
        if (parent?.scope !== identity.scope)
          throw new Error("The parent operation is outside this scope.");
      }
      return this.update(record, {
        digest: intent.digest,
        parentOperationId: intent.parentOperationId ?? null,
      });
    });
  }

  requestCancellation(identity: OperationIdentity, owner: OwnerReservation) {
    return this.reserve(identity, owner, (record) => {
      if (record.owner !== owner.owner || record.route !== owner.route)
        throw Object.assign(
          new Error("The operation belongs to another owner route."),
          { code: "owner_conflict" },
        );
      return record.cancellationRequested
        ? record
        : this.update(record, { cancellationRequested: true });
    });
  }

  bind(
    identity: OperationIdentity,
    owner: OwnerRoute,
    ownerKey: string,
    externalId: string,
  ) {
    return this.sqlite
      .transaction(() => {
        const record = this.lookup(identity);
        if (
          !record ||
          record.owner !== owner.owner ||
          record.route !== owner.route ||
          record.ownerKey !== ownerKey ||
          (record.externalId !== null && record.externalId !== externalId)
        ) {
          throw Object.assign(
            new Error("Conflicting operation owner evidence."),
            { code: "owner_conflict" },
          );
        }
        return record.externalId === externalId
          ? record
          : this.update(record, { externalId });
      })
      .immediate();
  }

  private reserve(
    identity: OperationIdentity,
    owner: OwnerReservation,
    action: (record: OperationRecord) => OperationRecord,
  ) {
    return this.sqlite
      .transaction(() => {
        const existing = this.lookup(identity);
        if (existing) return action(existing);
        const id = randomUUID();
        const digest = createHash("sha256")
          .update(JSON.stringify([identity.scope, identity.kind, identity.key]))
          .digest("hex");
        const created = this.db
          .insert(operations)
          .values({
            ...identity,
            ...owner,
            id,
            ownerKey: owner.ownerKey ?? `conductor:${digest}`,
          })
          .returning()
          .get();
        return action(created);
      })
      .immediate();
  }

  private update(
    record: OperationRecord,
    changes: Partial<
      Pick<
        OperationRecord,
        "digest" | "parentOperationId" | "externalId" | "cancellationRequested"
      >
    >,
  ) {
    return this.db
      .update(operations)
      .set({ ...changes, revision: record.revision + 1 })
      .where(
        and(
          eq(operations.id, record.id),
          eq(operations.revision, record.revision),
        ),
      )
      .returning()
      .get();
  }
}
