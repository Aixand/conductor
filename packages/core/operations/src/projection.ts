import { and, asc, desc, eq, gt, lte, sql } from "drizzle-orm";
import { drizzle } from "drizzle-orm/better-sqlite3";
import {
  integer,
  primaryKey,
  sqliteTable,
  text,
} from "drizzle-orm/sqlite-core";
import { openPrivateDatabase } from "./journal.js";
import {
  canonicalDigest,
  type OperationAvailability,
  type OperationKind,
  type OperationSnapshot,
  type OperationView,
  OperationViewError,
  operationViewIdentity,
  operationViewSchema,
} from "./views.js";

const views = sqliteTable("operation_views", {
  sequence: integer().primaryKey({ autoIncrement: true }),
  scope: text().notNull(),
  id: text().notNull(),
  binding: text().notNull(),
  kind: text().$type<OperationKind>().notNull(),
  body: text({ mode: "json" }).$type<OperationView>().notNull(),
  removedThrough: integer("removed_through").notNull().default(0),
});
const events = sqliteTable("operation_view_events", {
  sequence: integer().primaryKey({ autoIncrement: true }),
  scope: text().notNull(),
  id: text("operation_id").notNull(),
  type: text().$type<"recorded" | "observed" | "cancellation">().notNull(),
  body: text({ mode: "json" }).$type<OperationView>().notNull(),
});
const positions = sqliteTable(
  "operation_view_positions",
  {
    scope: text().notNull(),
    binding: text().notNull(),
    cursor: integer().notNull(),
  },
  (table) => [primaryKey({ columns: [table.scope, table.binding] })],
);
const controls = sqliteTable(
  "operation_view_controls",
  {
    scope: text().notNull(),
    key: text().notNull(),
    id: text("operation_id").notNull(),
    revision: integer().notNull(),
    intent: text({ mode: "json" }).$type<OperationView>(),
    receipt: text({ mode: "json" }).$type<OperationView["cancellation"]>(),
  },
  (table) => [primaryKey({ columns: [table.scope, table.key] })],
);
const retentionKey = "__retention";
const results = sqliteTable(
  "operation_view_results",
  {
    scope: text().notNull(),
    id: text("operation_id").notNull(),
    body: text().notNull(),
    definitive: integer({ mode: "boolean" }).notNull().default(true),
  },
  (table) => [primaryKey({ columns: [table.scope, table.id] })],
);

export type OperationEventPage = ReturnType<OperationProjection["events"]>;
type Filters = {
  after: number;
  limit: number;
  kind?: OperationKind;
  phase?: string;
  related?: { kind: string; route: string; id: string };
  relation?: string;
};
type Change = { cursor: number; snapshot: OperationSnapshot };

function sourceFilter(kinds?: Record<string, OperationKind | undefined>) {
  if (!kinds) return undefined;
  return sql`json_extract(${views.body}, '$.owner.route')=${views.binding}
    AND EXISTS (SELECT 1 FROM json_each(${JSON.stringify(kinds)}) s
      WHERE s.key=${views.binding} AND s.value=${views.kind})`;
}

export class OperationProjection {
  private readonly sqlite;
  private readonly db;

  constructor(
    directory: string,
    private readonly scope: string,
    private readonly retention: number,
    private readonly now: () => number = Date.now,
  ) {
    this.sqlite = openPrivateDatabase(directory, "operation-views.sqlite3");
    try {
      this.sqlite.pragma("busy_timeout = 5000");
      this.sqlite.pragma("journal_mode = WAL");
      this.sqlite.pragma("synchronous = FULL");
      this.sqlite.exec(`
        CREATE TABLE IF NOT EXISTS operation_views (
          sequence INTEGER PRIMARY KEY AUTOINCREMENT, scope TEXT NOT NULL, id TEXT NOT NULL,
          binding TEXT NOT NULL, kind TEXT NOT NULL, body TEXT NOT NULL, UNIQUE(scope,id)
        );
        CREATE INDEX IF NOT EXISTS operation_views_scope ON operation_views(scope,sequence);
        CREATE TABLE IF NOT EXISTS operation_view_events (
          sequence INTEGER PRIMARY KEY AUTOINCREMENT, scope TEXT NOT NULL, operation_id TEXT NOT NULL,
          type TEXT NOT NULL, body TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS operation_view_events_scope ON operation_view_events(scope,sequence);
        CREATE TABLE IF NOT EXISTS operation_view_positions (
          scope TEXT NOT NULL, binding TEXT NOT NULL, cursor INTEGER NOT NULL, PRIMARY KEY(scope,binding)
        );
        CREATE TABLE IF NOT EXISTS operation_view_controls (
          scope TEXT NOT NULL, key TEXT NOT NULL, operation_id TEXT NOT NULL, revision INTEGER NOT NULL,
          intent TEXT, receipt TEXT, PRIMARY KEY(scope,key)
        );
        CREATE INDEX IF NOT EXISTS operation_view_controls_history ON operation_view_controls(scope,operation_id,revision);
        CREATE TABLE IF NOT EXISTS operation_view_results (
          scope TEXT NOT NULL, operation_id TEXT NOT NULL, body TEXT NOT NULL, definitive INTEGER NOT NULL DEFAULT 1,
          PRIMARY KEY(scope,operation_id)
        );
      `);
      this.sqlite
        .transaction(() => {
          const viewColumns = this.sqlite.pragma(
            "table_info('operation_views')",
          ) as { name: string }[];
          if (!viewColumns.some(({ name }) => name === "removed_through")) {
            // Old projections retained only the global floor. Apply it to
            // operations with missing revisions during this one-time upgrade.
            this.sqlite.exec(`
              ALTER TABLE operation_views ADD COLUMN removed_through INTEGER NOT NULL DEFAULT 0;
              CREATE INDEX IF NOT EXISTS operation_events_by_id ON operation_view_events(scope,operation_id,sequence);
              UPDATE operation_views AS v SET removed_through=coalesce((
                SELECT cursor FROM operation_view_positions p WHERE p.scope=v.scope AND p.binding='__retention'
              ),0) WHERE json_extract(v.body,'$.revision') > (
                SELECT count(*) FROM operation_view_events e WHERE e.scope=v.scope AND e.operation_id=v.id
              );
            `);
          }
          const columns = this.sqlite.pragma(
            "table_info('operation_view_controls')",
          ) as { name: string }[];
          if (!columns.some(({ name }) => name === "intent"))
            this.sqlite.exec(
              "ALTER TABLE operation_view_controls ADD COLUMN intent TEXT",
            );
          const resultColumns = this.sqlite.pragma(
            "table_info('operation_view_results')",
          ) as { name: string }[];
          if (!resultColumns.some(({ name }) => name === "definitive"))
            this.sqlite.exec(
              "ALTER TABLE operation_view_results ADD COLUMN definitive INTEGER NOT NULL DEFAULT 1",
            );
        })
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

  position(binding: string) {
    return (
      this.db
        .select({ cursor: positions.cursor })
        .from(positions)
        .where(
          and(eq(positions.scope, this.scope), eq(positions.binding, binding)),
        )
        .get()?.cursor ?? 0
    );
  }

  private setPosition(binding: string, cursor: number) {
    this.db
      .insert(positions)
      .values({ scope: this.scope, binding, cursor })
      .onConflictDoUpdate({
        target: [positions.scope, positions.binding],
        set: { cursor },
      })
      .run();
  }

  read(id: string) {
    return this.db
      .select()
      .from(views)
      .where(and(eq(views.scope, this.scope), eq(views.id, id)))
      .get();
  }

  retainResult(id: string, body: string, definitive: boolean) {
    if (Buffer.byteLength(body) <= 64 * 1024)
      this.db
        .insert(results)
        .values({ scope: this.scope, id, body, definitive })
        .onConflictDoUpdate({
          target: [results.scope, results.id],
          set: { body, definitive },
          setWhere: eq(results.definitive, false),
        })
        .run();
  }

  forgetResult(id: string) {
    this.db
      .delete(results)
      .where(and(eq(results.scope, this.scope), eq(results.id, id)))
      .run();
  }

  retainedResult(id: string) {
    return this.db
      .select({ body: results.body })
      .from(results)
      .where(and(eq(results.scope, this.scope), eq(results.id, id)))
      .get()?.body;
  }

  list(
    { after, limit, kind, phase, related, relation }: Filters,
    bindings: readonly string[],
    sourceKinds?: Record<string, OperationKind | undefined>,
  ) {
    const rows = this.db
      .select({ cursor: views.sequence, body: views.body })
      .from(views)
      .where(
        and(
          eq(views.scope, this.scope),
          gt(views.sequence, after),
          sourceFilter(sourceKinds),
          sql`${views.binding} in (select value from json_each(${JSON.stringify(bindings)}))`,
          kind && eq(views.kind, kind),
          phase
            ? sql`json_extract(${views.body}, '$.phase') = ${phase}`
            : undefined,
          related || relation
            ? sql`EXISTS (SELECT 1 FROM json_each(${views.body}, '$.links') l
          WHERE (${Number(Boolean(sourceKinds))} = 0 OR json_extract(l.value, '$.target.route') = json_extract(${views.body}, '$.owner.route'))
            AND (${relation ?? null} IS NULL OR json_extract(l.value, '$.relation') = ${relation ?? null})
            AND (${related?.id ?? null} IS NULL OR (
              json_extract(l.value, '$.target.id') = ${related?.id ?? null} AND
              json_extract(l.value, '$.target.kind') = ${related?.kind ?? null} AND
              json_extract(l.value, '$.target.route') = ${related?.route ?? null}
            )))`
            : undefined,
        ),
      )
      .orderBy(asc(views.sequence))
      .limit(limit + 1)
      .all();
    const page = rows.slice(0, limit);
    return {
      operations: page.map(({ body }) => body),
      nextAfter: rows.length > limit ? (page.at(-1)?.cursor ?? null) : null,
    };
  }

  events(
    after: number,
    limit: number,
    bindings: readonly string[],
    id?: string,
    sourceKinds?: Record<string, OperationKind | undefined>,
  ) {
    const floor = sourceKinds
      ? (this.db
          .select({
            floor: sql<number>`coalesce(max(${views.removedThrough}),0)`,
          })
          .from(views)
          .where(
            and(
              eq(views.scope, this.scope),
              sourceFilter(sourceKinds),
              id ? eq(views.id, id) : undefined,
              sql`${views.binding} in (select value from json_each(${JSON.stringify(bindings)}))`,
            ),
          )
          .get()?.floor ?? 0)
      : this.position(retentionKey);
    const rows = this.db
      .select({
        sequence: events.sequence,
        type: events.type,
        operation: events.body,
      })
      .from(events)
      .innerJoin(
        views,
        and(eq(views.scope, events.scope), eq(views.id, events.id)),
      )
      .where(
        and(
          eq(events.scope, this.scope),
          gt(events.sequence, Math.max(after, floor)),
          sourceFilter(sourceKinds),
          id ? eq(events.id, id) : undefined,
          sql`${views.binding} in (select value from json_each(${JSON.stringify(bindings)}))`,
        ),
      )
      .orderBy(asc(events.sequence))
      .limit(limit + 1)
      .all();
    const page = rows.slice(0, limit);
    return {
      events: page,
      nextAfter: page.at(-1)?.sequence ?? Math.max(after, floor),
      hasMore: rows.length > limit,
      gap:
        after < floor
          ? { reason: "retention" as const, resumeAfter: floor }
          : null,
    };
  }

  latest(id: string) {
    return (
      this.db
        .select({ sequence: events.sequence })
        .from(events)
        .where(and(eq(events.scope, this.scope), eq(events.id, id)))
        .orderBy(desc(events.sequence))
        .limit(1)
        .get()?.sequence ??
      this.read(id)?.removedThrough ??
      0
    );
  }

  cancellationHistory(id: string, after: number, limit: number) {
    const records = this.db
      .select({
        key: controls.key,
        revision: controls.revision,
        receipt: controls.receipt,
      })
      .from(controls)
      .where(
        and(
          eq(controls.scope, this.scope),
          eq(controls.id, id),
          gt(controls.revision, after),
        ),
      )
      .orderBy(asc(controls.revision))
      .limit(limit + 1)
      .all();
    const page = records.slice(0, limit);
    return {
      controls: page,
      nextAfter:
        records.length > limit ? (page.at(-1)?.revision ?? null) : null,
    };
  }

  import(
    binding: string,
    kind: OperationKind,
    after: number,
    changes: Change[],
    canCancel: boolean,
    eligible?: (snapshot: OperationSnapshot) => boolean,
  ) {
    return this.sqlite
      .transaction(() => {
        if (this.position(binding) !== after) return;
        let cursor = after;
        for (const change of changes) {
          if (!Number.isSafeInteger(change.cursor) || change.cursor <= cursor)
            throw new OperationViewError(
              "source_cursor",
              "The owner supplied an unordered operation feed.",
            );
          cursor = change.cursor;
          this.save(
            binding,
            kind,
            change.snapshot,
            { state: "recorded" },
            canCancel && (eligible?.(change.snapshot) ?? true),
          );
        }
        if (cursor !== after) this.setPosition(binding, cursor);
      })
      .immediate();
  }

  observe(
    binding: string,
    kind: OperationKind,
    snapshot: OperationSnapshot,
    availability: OperationAvailability,
    canCancel: boolean,
    expected?: number,
  ) {
    return this.sqlite
      .transaction(() =>
        this.save(binding, kind, snapshot, availability, canCancel, expected),
      )
      .immediate();
  }

  private save(
    binding: string,
    kind: OperationKind,
    snapshot: OperationSnapshot,
    availability: OperationAvailability,
    canCancel: boolean,
    expected?: number,
  ) {
    const id = operationViewIdentity(this.scope, kind, binding, snapshot.key);
    const current = this.read(id)?.body;
    if (current && expected !== undefined && current.revision !== expected)
      return current;
    if (
      current &&
      (canonicalDigest(current.owner) !== canonicalDigest(snapshot.owner) ||
        (current.externalId &&
          snapshot.externalId &&
          current.externalId !== snapshot.externalId) ||
        (current.automationOrigin &&
          snapshot.automationOrigin &&
          canonicalDigest(current.automationOrigin) !==
            canonicalDigest(snapshot.automationOrigin)))
    )
      throw new OperationViewError(
        "owner_conflict",
        "The observation conflicts with the recorded owner binding.",
      );
    const origin = current?.automationOrigin ?? snapshot.automationOrigin;
    const newerSequence =
      snapshot.ownerSequence !== undefined &&
      snapshot.ownerSequence > (current?.ownerSequence ?? 0);
    if (
      current?.ownerSequence !== undefined &&
      snapshot.ownerSequence !== undefined &&
      snapshot.ownerSequence < current.ownerSequence
    )
      return current;
    if (
      current &&
      availability.state === "recorded" &&
      current.availability.state !== "recorded"
    ) {
      // A queued receipt can predate the live observation.
      const newer =
        snapshot.ownerRevision !== undefined &&
        snapshot.ownerRevision > (current.ownerRevision ?? -1);
      const settled = !current.settled && snapshot.settled;
      const bound = !current.externalId && Boolean(snapshot.externalId);
      if (!newer && !settled && !bound && !newerSequence) {
        const nextLinks = [...current.links];
        for (const link of snapshot.links) {
          if (nextLinks.length === 128) break;
          const identity = canonicalDigest(link);
          if (
            !nextLinks.some(
              (previous) => canonicalDigest(previous) === identity,
            )
          )
            nextLinks.push(link);
        }
        if (
          nextLinks.length === current.links.length &&
          origin === current.automationOrigin
        )
          return current;
        const updated = {
          ...current,
          links: nextLinks,
          ...(origin && { automationOrigin: origin }),
          revision: current.revision + 1,
          observedAt: this.now(),
        };
        this.write(binding, updated, "recorded");
        return updated;
      }
    }
    if (
      current?.settled &&
      ((!snapshot.settled &&
        !(
          current.reconcilable &&
          snapshot.ownerRevision !== undefined &&
          snapshot.ownerRevision > (current.ownerRevision ?? -1)
        )) ||
        (current.phase !== snapshot.phase && !current.reconcilable))
    ) {
      const {
        schema: _,
        id: _id,
        kind: _kind,
        revision: _revision,
        observedAt: _time,
        availability: _availability,
        canCancel: _canCancel,
        cancellation: _control,
        ...settled
      } = current;
      snapshot = settled;
    }
    if (current?.admitted && !snapshot.admitted)
      snapshot = { ...snapshot, admitted: true };
    if (
      current?.settled &&
      !current.reconcilable &&
      current.result === "available" &&
      snapshot.result !== "available"
    )
      snapshot = { ...snapshot, result: "available" };
    const view: OperationView = {
      ...snapshot,
      ...(origin && { automationOrigin: origin }),
      ...(current?.externalId && { externalId: current.externalId }),
      schema: operationViewSchema,
      id,
      kind,
      revision: (current?.revision ?? 0) + 1,
      observedAt: this.now(),
      availability,
      canCancel: canCancel && !snapshot.settled,
      cancellation: current?.cancellation ?? null,
    };
    if (
      current &&
      canonicalDigest({ ...current, revision: 0, observedAt: 0 }) ===
        canonicalDigest({ ...view, revision: 0, observedAt: 0 })
    ) {
      if (availability.state === "available")
        this.db
          .update(views)
          .set({ body: { ...current, observedAt: view.observedAt } })
          .where(and(eq(views.scope, this.scope), eq(views.id, id)))
          .run();
      return availability.state === "available"
        ? { ...current, observedAt: view.observedAt }
        : current;
    }
    this.write(
      binding,
      view,
      availability.state === "recorded" ? "recorded" : "observed",
    );
    return view;
  }

  requestCancellation(id: string, key: string, revision: number) {
    return this.sqlite
      .transaction(() => {
        const row = this.read(id);
        if (!row)
          throw new OperationViewError(
            "not_found",
            "No operation has that identity.",
          );
        const when = and(eq(controls.scope, this.scope), eq(controls.key, key));
        const existing = this.db.select().from(controls).where(when).get();
        if (existing) {
          if (existing.id !== id || existing.revision !== revision)
            throw new OperationViewError(
              "conflict",
              "The control key already identifies another request.",
            );
          return {
            view: existing.intent ?? row.body,
            receipt: existing.receipt,
          };
        }
        if (!row.body.canCancel)
          throw new OperationViewError(
            "unsupported",
            "Cancellation is unavailable for this operation.",
          );
        if (row.body.revision !== revision)
          throw new OperationViewError(
            "revision_conflict",
            "The operation view revision has changed.",
          );
        if (
          row.body.cancellation?.state === "requested" ||
          row.body.cancellation?.state === "uncertain"
        )
          throw new OperationViewError(
            "control_pending",
            "Recover the original cancellation key.",
          );
        const receipt = {
          key,
          ownerKey: `control:${canonicalDigest([this.scope, id, key])}`,
          state: "requested" as const,
        };
        this.db
          .insert(controls)
          .values({
            scope: this.scope,
            key,
            id,
            revision,
            intent: row.body,
            receipt,
          })
          .run();
        const view: OperationView = {
          ...row.body,
          revision: revision + 1,
          cancellation: receipt,
        };
        this.write(row.binding, view, "cancellation");
        return { view, receipt };
      })
      .immediate();
  }

  finishCancellation(
    id: string,
    receipt: NonNullable<OperationView["cancellation"]>,
  ) {
    return this.sqlite
      .transaction(() => {
        const where = and(
          eq(controls.scope, this.scope),
          eq(controls.id, id),
          eq(controls.key, receipt.key),
        );
        const retained = this.db.select().from(controls).where(where).get();
        if (!retained)
          throw new OperationViewError(
            "not_found",
            "No cancellation intent has that key.",
          );
        if (
          retained.receipt?.state === "acknowledged" ||
          retained.receipt?.state === "rejected"
        )
          return retained.receipt;
        if (canonicalDigest(retained.receipt) === canonicalDigest(receipt))
          return receipt;
        this.db.update(controls).set({ receipt }).where(where).run();
        const row = this.read(id);
        if (row?.body.cancellation?.key === receipt.key)
          this.write(
            row.binding,
            {
              ...row.body,
              revision: row.body.revision + 1,
              cancellation: receipt,
            },
            "cancellation",
          );
        return receipt;
      })
      .immediate();
  }

  private write(
    binding: string,
    view: OperationView,
    type: typeof events.$inferInsert.type,
  ) {
    this.db
      .insert(views)
      .values({
        scope: this.scope,
        id: view.id,
        binding,
        kind: view.kind,
        body: view,
      })
      .onConflictDoUpdate({
        target: [views.scope, views.id],
        set: { body: view },
      })
      .run();
    this.db
      .insert(events)
      .values({ scope: this.scope, id: view.id, type, body: view })
      .run();
    const removed = this.sqlite
      .prepare<[string, number], { sequence: number }>(`
      SELECT sequence FROM operation_view_events WHERE scope = ? ORDER BY sequence DESC LIMIT 1 OFFSET ?
    `)
      .get(this.scope, this.retention);
    if (removed) {
      this.sqlite
        .prepare(`
        UPDATE operation_views AS v SET removed_through=r.last_sequence
        FROM (SELECT operation_id,max(sequence) AS last_sequence FROM operation_view_events
              WHERE scope=? AND sequence<=? GROUP BY operation_id) AS r
        WHERE v.scope=? AND v.id=r.operation_id
      `)
        .run(this.scope, removed.sequence, this.scope);
      this.db
        .delete(events)
        .where(
          and(
            eq(events.scope, this.scope),
            lte(events.sequence, removed.sequence),
          ),
        )
        .run();
      this.setPosition(retentionKey, removed.sequence);
    }
  }
}
