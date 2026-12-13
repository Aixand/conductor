import { createHash, randomUUID } from "node:crypto";
import { operationKey, operationScope } from "@conductor/operations";
import type Database from "better-sqlite3";
import {
  and,
  asc,
  eq,
  gt,
  inArray,
  isNotNull,
  isNull,
  lte,
  or,
  sql,
} from "drizzle-orm";
import { drizzle } from "drizzle-orm/better-sqlite3";
import { integer, sqliteTable, text } from "drizzle-orm/sqlite-core";
import { z } from "zod";

export const timerTiming = z
  .strictObject({
    at: z.int().nonnegative().max(8_640_000_000_000_000).optional(),
    intervalSeconds: z.int().min(30).max(31_536_000).optional(),
  })
  .refine(
    ({ at, intervalSeconds }) =>
      at !== undefined || intervalSeconds !== undefined,
    "Specify an absolute time or a recurring interval.",
  );
export const automationTargetSchema = z.strictObject({
  kind: z.string().min(1).max(64),
  reference: z.string().min(1).max(256),
  route: operationKey.optional(),
  input: z.json().optional(),
});
const json = z.json();
export type AutomationJson = z.infer<typeof json>;
type Json = AutomationJson;
type Admission = { state: "admitted" | "skipped"; receipt: Json };
export const scheduleConcurrency = z.int().min(1).max(16);
export const targetConcurrency = z.record(
  automationTargetSchema.shape.kind,
  z.int().min(1).max(100),
);

export class AutomationError extends Error {
  constructor(
    readonly code: string,
    message: string,
  ) {
    super(message);
    this.name = "AutomationError";
  }
}

const schedules = sqliteTable("automation_schedules", {
  id: text().primaryKey(),
  scope: text().notNull(),
  target: text({ mode: "json" })
    .$type<z.infer<typeof automationTargetSchema>>()
    .notNull(),
  revision: integer().notNull(),
  enabled: integer({ mode: "boolean" }).notNull(),
  cancelled: integer({ mode: "boolean" }).notNull().default(false),
  concurrency: integer().notNull().default(1),
  requestKey: text("request_key"),
  requestDigest: text("request_digest"),
  firstDue: integer("first_due").notNull(),
  intervalMs: integer("interval_ms"),
  nextDue: integer("next_due"),
});
const occurrences = sqliteTable("automation_occurrences", {
  sequence: integer().primaryKey({ autoIncrement: true }),
  id: text().notNull(),
  scope: text().notNull(),
  scheduleId: text("schedule_id").notNull(),
  revision: integer().notNull(),
  dueAt: integer("due_at").notNull(),
  observedAt: integer("observed_at").notNull(),
  eventKey: text("event_key"),
  target: text({ mode: "json" })
    .$type<z.infer<typeof automationTargetSchema>>()
    .notNull(),
  state: text()
    .$type<
      "pending" | "dispatching" | "uncertain" | "failed" | Admission["state"]
    >()
    .notNull(),
  ownerState: text("owner_state").$type<"active" | "settled">(),
  receipt: text({ mode: "json" }).$type<Json>(),
  detail: text(),
  lease: text(),
  leaseUntil: integer("lease_until"),
  retryAt: integer("retry_at").notNull().default(0),
  coalesced: integer().notNull().default(0),
});
export type AutomationSchedule = typeof schedules.$inferSelect;
export type AutomationOccurrence = typeof occurrences.$inferSelect;
export type TimerOccurrence = AutomationOccurrence;

const eventIdentity = z.string().min(1).max(256);
const occurrenceColumns = `
  sequence INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT NOT NULL UNIQUE, scope TEXT NOT NULL,
  schedule_id TEXT NOT NULL REFERENCES automation_schedules(id), revision INTEGER NOT NULL,
  due_at INTEGER NOT NULL, observed_at INTEGER NOT NULL, target TEXT NOT NULL,
  state TEXT NOT NULL, receipt TEXT, event_key TEXT
`;
const occurrenceIndexes = `
  CREATE INDEX IF NOT EXISTS automation_occurrences_by_state
    ON automation_occurrences(schedule_id, state, sequence);
  CREATE UNIQUE INDEX IF NOT EXISTS automation_occurrences_by_due
    ON automation_occurrences(schedule_id, due_at) WHERE event_key IS NULL;
  CREATE UNIQUE INDEX IF NOT EXISTS automation_occurrences_by_event
    ON automation_occurrences(schedule_id, event_key) WHERE event_key IS NOT NULL;
`;

function migrateDispatchState(sqlite: Database.Database) {
  sqlite
    .transaction(() => {
      const scheduleColumns = sqlite.pragma(
        "table_info('automation_schedules')",
      ) as { name: string }[];
      if (!scheduleColumns.some(({ name }) => name === "request_key"))
        sqlite.exec(`
      ALTER TABLE automation_schedules ADD COLUMN cancelled INTEGER NOT NULL DEFAULT 0;
      ALTER TABLE automation_schedules ADD COLUMN concurrency INTEGER NOT NULL DEFAULT 1;
      ALTER TABLE automation_schedules ADD COLUMN request_key TEXT;
      ALTER TABLE automation_schedules ADD COLUMN request_digest TEXT;
      CREATE UNIQUE INDEX automation_schedule_request ON automation_schedules(scope, request_key);
    `);
      const existing = sqlite.pragma(
        "table_info('automation_occurrences')",
      ) as { name: string }[];
      if (!existing.some(({ name }) => name === "lease_until"))
        sqlite.exec(`
      ALTER TABLE automation_occurrences ADD COLUMN owner_state TEXT;
      ALTER TABLE automation_occurrences ADD COLUMN detail TEXT;
      ALTER TABLE automation_occurrences ADD COLUMN lease TEXT;
      ALTER TABLE automation_occurrences ADD COLUMN lease_until INTEGER;
      ALTER TABLE automation_occurrences ADD COLUMN retry_at INTEGER NOT NULL DEFAULT 0;
      ALTER TABLE automation_occurrences ADD COLUMN coalesced INTEGER NOT NULL DEFAULT 0;
      CREATE INDEX automation_occurrence_claims ON automation_occurrences(scope, state, retry_at, sequence);
    `);
      sqlite.exec(`
        CREATE INDEX IF NOT EXISTS automation_occurrence_target
        ON automation_occurrences(
          scope, json_extract(target, '$.kind'), json_extract(target, '$.route'), state
        );
      `);
    })
    .immediate();
}

function scheduleTimes(
  timing: z.input<typeof timerTiming> | undefined,
  now: number,
) {
  if (!timing) return { firstDue: now, intervalMs: null, nextDue: null };
  const { at, intervalSeconds } = timerTiming.parse(timing);
  const intervalMs =
    intervalSeconds === undefined ? null : intervalSeconds * 1000;
  const firstDue = at ?? now + (intervalMs ?? 0);
  return { firstDue, intervalMs, nextDue: firstDue };
}

export function definitionDigest(value: unknown) {
  return createHash("sha256")
    .update(
      JSON.stringify(value, (_, at) =>
        at && typeof at === "object" && !Array.isArray(at)
          ? Object.fromEntries(
              Object.keys(at)
                .sort()
                .map((key) => [key, at[key]]),
            )
          : at,
      ),
    )
    .digest("hex");
}

function migrateOccurrences(sqlite: Database.Database) {
  const hasEvents = () =>
    (
      sqlite.pragma("table_info('automation_occurrences')") as {
        name: string;
      }[]
    ).some(({ name }) => name === "event_key");
  if (hasEvents()) return;
  const foreignKeys = sqlite.pragma("foreign_keys", { simple: true });
  // Keep the table name in the foreign keys held by existing work dispatch rows.
  sqlite.pragma("foreign_keys = OFF");
  try {
    sqlite
      .transaction(() => {
        const columns = sqlite.pragma(
          "table_info('automation_occurrences')",
        ) as { name: string }[];
        if (
          columns.length &&
          !columns.some(({ name }) => name === "event_key")
        ) {
          sqlite.exec(`
          CREATE TABLE automation_occurrences_v2 (${occurrenceColumns});
          INSERT INTO automation_occurrences_v2
            (sequence, id, scope, schedule_id, revision, due_at, observed_at, target, state, receipt)
          SELECT sequence, id, scope, schedule_id, revision, due_at, observed_at, target, state, receipt
            FROM automation_occurrences;
          DROP TABLE automation_occurrences;
          ALTER TABLE automation_occurrences_v2 RENAME TO automation_occurrences;
        `);
        } else if (!columns.length) {
          sqlite.exec(
            `CREATE TABLE automation_occurrences (${occurrenceColumns})`,
          );
        }
        sqlite.exec(occurrenceIndexes);
        if (
          foreignKeys === 1 &&
          (sqlite.pragma("foreign_key_check") as unknown[]).length
        )
          throw new Error(
            "The scheduler journal has inconsistent foreign keys.",
          );
      })
      .immediate();
  } finally {
    if (foreignKeys === 1) sqlite.pragma("foreign_keys = ON");
  }
}

/** The embedding host supplies its private database so local admission can commit with its receipt. */
export class AutomationScheduler {
  private readonly db;
  private readonly scope: string;
  private readonly targetLimits;

  constructor(
    private readonly sqlite: Database.Database,
    scope: string,
    private readonly now: () => number = Date.now,
    targetLimits?: Readonly<Record<string, number>>,
  ) {
    this.scope = operationScope.parse(scope);
    this.targetLimits =
      targetLimits && JSON.stringify(targetConcurrency.parse(targetLimits));
    this.sqlite
      .transaction(() => {
        this.sqlite.exec(`
        CREATE TABLE IF NOT EXISTS automation_schedules (
          id TEXT PRIMARY KEY NOT NULL, scope TEXT NOT NULL, target TEXT NOT NULL,
          revision INTEGER NOT NULL, enabled INTEGER NOT NULL, first_due INTEGER NOT NULL,
          interval_ms INTEGER, next_due INTEGER
        );
      `);
      })
      .immediate();
    migrateOccurrences(this.sqlite);
    migrateDispatchState(this.sqlite);
    this.db = drizzle(this.sqlite);
  }

  create(input: {
    timing?: z.input<typeof timerTiming>;
    target: z.input<typeof automationTargetSchema>;
    key?: string;
    concurrency?: number;
    requestContext?: AutomationJson;
  }) {
    const timing = input.timing && timerTiming.parse(input.timing);
    const target = automationTargetSchema.parse(input.target);
    const concurrency = scheduleConcurrency.parse(input.concurrency ?? 1);
    const requestKey =
      input.key === undefined ? null : operationKey.parse(input.key);
    const requestDigest =
      requestKey === null
        ? null
        : definitionDigest({
            timing,
            target,
            concurrency,
            requestContext: input.requestContext,
          });
    const schedule = {
      id: randomUUID(),
      scope: this.scope,
      target,
      revision: 1,
      enabled: true,
      cancelled: false,
      concurrency,
      requestKey,
      requestDigest,
      ...scheduleTimes(timing, this.now()),
    };
    return this.sqlite
      .transaction(() => {
        if (requestKey !== null) {
          const existing = this.db
            .select()
            .from(schedules)
            .where(
              and(
                eq(schedules.scope, this.scope),
                eq(schedules.requestKey, requestKey),
              ),
            )
            .get();
          if (existing) {
            if (existing.requestDigest !== requestDigest)
              throw new AutomationError(
                "conflict",
                "The schedule key already identifies a different definition.",
              );
            return existing;
          }
        }
        this.db.insert(schedules).values(schedule).run();
        return schedule;
      })
      .immediate();
  }

  inspect(scheduleId: string) {
    return (
      this.db
        .select()
        .from(schedules)
        .where(
          and(eq(schedules.scope, this.scope), eq(schedules.id, scheduleId)),
        )
        .get() ?? null
    );
  }

  history(scheduleId: string, after = 0, limit = 50) {
    return this.db
      .select()
      .from(occurrences)
      .where(
        and(
          eq(occurrences.scope, this.scope),
          eq(occurrences.scheduleId, scheduleId),
          gt(occurrences.sequence, z.int().nonnegative().parse(after)),
        ),
      )
      .orderBy(asc(occurrences.sequence))
      .limit(z.int().min(1).max(100).parse(limit))
      .all();
  }

  list(after?: string, limit = 50) {
    return this.db
      .select()
      .from(schedules)
      .where(
        and(
          eq(schedules.scope, this.scope),
          after === undefined
            ? undefined
            : gt(schedules.id, z.uuid().parse(after)),
        ),
      )
      .orderBy(asc(schedules.id))
      .limit(z.int().min(1).max(100).parse(limit))
      .all();
  }

  due(limit = 100) {
    return this.db
      .select({ id: schedules.id })
      .from(schedules)
      .where(
        and(
          eq(schedules.scope, this.scope),
          eq(schedules.enabled, true),
          lte(schedules.nextDue, this.now()),
        ),
      )
      .orderBy(asc(schedules.nextDue), asc(schedules.id))
      .limit(z.int().min(1).max(100).parse(limit))
      .all();
  }

  revise(
    scheduleId: string,
    expected: number,
    input: {
      timing?: z.input<typeof timerTiming> | null;
      target?: z.input<typeof automationTargetSchema>;
      concurrency?: number;
    },
  ) {
    const timing =
      input.timing === undefined
        ? undefined
        : scheduleTimes(input.timing ?? undefined, this.now());
    const target = input.target && automationTargetSchema.parse(input.target);
    const concurrency =
      input.concurrency === undefined
        ? undefined
        : scheduleConcurrency.parse(input.concurrency);
    return this.change(
      scheduleId,
      expected,
      (schedule) => ({
        ...schedule,
        ...timing,
        target: target ?? schedule.target,
        concurrency: concurrency ?? schedule.concurrency,
      }),
      "schedule_revised",
    );
  }

  setEnabled(scheduleId: string, expected: number, enabled: boolean) {
    return this.change(
      scheduleId,
      expected,
      (schedule) =>
        schedule.enabled === enabled ? schedule : { ...schedule, enabled },
      enabled ? "schedule_resumed" : "schedule_disabled",
    );
  }

  cancel(scheduleId: string, expected?: number) {
    return this.change(
      scheduleId,
      expected,
      (schedule) => ({
        ...schedule,
        enabled: false,
        cancelled: true,
        nextDue: null,
      }),
      "schedule_cancelled",
    );
  }

  private change(
    scheduleId: string,
    expected: number | undefined,
    update: (schedule: AutomationSchedule) => AutomationSchedule,
    reason: string,
  ) {
    if (expected !== undefined) z.int().positive().parse(expected);
    return this.sqlite
      .transaction(() => {
        const schedule = this.inspect(scheduleId);
        if (!schedule) {
          if (expected !== undefined)
            throw new AutomationError(
              "not_found",
              "No schedule in this scope has that ID.",
            );
          return null;
        }
        if (expected !== undefined && schedule.revision !== expected)
          throw new AutomationError(
            "revision_conflict",
            "The schedule revision has changed.",
          );
        if (schedule.cancelled) {
          if (reason === "schedule_cancelled") return schedule;
          throw new AutomationError(
            "cancelled",
            "This schedule has been cancelled.",
          );
        }
        const next = update(schedule);
        if (next === schedule) return schedule;
        const revision = schedule.revision + 1;
        const changed = this.db
          .update(schedules)
          .set({ ...next, revision })
          .where(
            and(eq(schedules.scope, this.scope), eq(schedules.id, scheduleId)),
          )
          .returning()
          .get();
        this.db
          .update(occurrences)
          .set({
            state: "skipped",
            receipt: { reason },
            lease: null,
            leaseUntil: null,
          })
          .where(
            and(
              eq(occurrences.scope, this.scope),
              eq(occurrences.scheduleId, scheduleId),
              eq(occurrences.state, "pending"),
            ),
          )
          .run();
        return changed;
      })
      .immediate();
  }

  /** Event keys belong to the authorized source and stay stable across replay. */
  event(scheduleId: string, sourceKey: string) {
    return (
      this.db
        .select()
        .from(occurrences)
        .where(
          and(
            eq(occurrences.scope, this.scope),
            eq(occurrences.scheduleId, scheduleId),
            eq(occurrences.eventKey, eventIdentity.parse(sourceKey)),
          ),
        )
        .get() ?? null
    );
  }

  enqueueEvent(scheduleId: string, sourceKey: string) {
    const eventKey = eventIdentity.parse(sourceKey);
    return this.sqlite
      .transaction(() => {
        const schedule = this.inspect(scheduleId);
        if (!schedule?.enabled) return null;
        const existing = this.event(schedule.id, eventKey);
        if (existing) return existing;
        const now = this.now();
        return this.db
          .insert(occurrences)
          .values({
            id: randomUUID(),
            scope: this.scope,
            scheduleId,
            revision: schedule.revision,
            dueAt: now,
            observedAt: now,
            target: schedule.target,
            state: "pending",
            eventKey,
          })
          .returning()
          .get();
      })
      .immediate();
  }

  pendingEvent(scheduleId: string) {
    return (
      this.db
        .select()
        .from(occurrences)
        .where(
          and(
            eq(occurrences.scope, this.scope),
            eq(occurrences.scheduleId, scheduleId),
            eq(occurrences.state, "pending"),
            isNotNull(occurrences.eventKey),
          ),
        )
        .orderBy(asc(occurrences.sequence))
        .get() ?? null
    );
  }

  /** Commit the occurrence and advance the schedule before admission. */
  take(scheduleId: string): TimerOccurrence | null {
    return this.sqlite
      .transaction(() => {
        const schedule = this.inspect(scheduleId);
        if (!schedule?.enabled) return null;
        const pending = this.db
          .select()
          .from(occurrences)
          .where(
            and(
              eq(occurrences.scheduleId, scheduleId),
              eq(occurrences.state, "pending"),
              isNull(occurrences.eventKey),
            ),
          )
          .get();
        const dueAt = schedule.nextDue;
        const observedAt = this.now();
        if (dueAt === null || dueAt > observedAt) return pending ?? null;
        let nextDue: number | null = null;
        let coalesced = 0;
        if (schedule.intervalMs !== null) {
          coalesced = Math.floor((observedAt - dueAt) / schedule.intervalMs);
          nextDue = dueAt + (coalesced + 1) * schedule.intervalMs;
        }
        const previous = this.db
          .select()
          .from(occurrences)
          .where(
            and(
              eq(occurrences.scheduleId, scheduleId),
              eq(occurrences.dueAt, dueAt),
              isNull(occurrences.eventKey),
            ),
          )
          .get();
        const occurrence =
          previous ??
          (pending
            ? this.db
                .update(occurrences)
                .set({ coalesced: pending.coalesced + coalesced + 1 })
                .where(eq(occurrences.id, pending.id))
                .returning()
                .get()
            : this.db
                .insert(occurrences)
                .values({
                  id: randomUUID(),
                  scope: this.scope,
                  scheduleId,
                  revision: schedule.revision,
                  dueAt,
                  observedAt,
                  target: schedule.target,
                  state: "pending",
                  coalesced,
                })
                .returning()
                .get());
        this.db
          .update(schedules)
          .set({
            nextDue:
              previous && schedule.intervalMs !== null
                ? dueAt + schedule.intervalMs
                : nextDue,
          })
          .where(eq(schedules.id, scheduleId))
          .run();
        return occurrence;
      })
      .immediate();
  }

  scopedOccurrence(id: string) {
    return this.db
      .select()
      .from(occurrences)
      .where(and(eq(occurrences.scope, this.scope), eq(occurrences.id, id)))
      .get();
  }

  claim(leaseMs: number) {
    const duration = z.int().positive().parse(leaseMs);
    return this.sqlite
      .transaction(() => {
        const now = this.now();
        const kind = sql`json_extract(${occurrences.target}, '$.kind')`;
        const route = sql`json_extract(${occurrences.target}, '$.route')`;
        const busy = sql`(busy.state IN ('dispatching', 'uncertain')
          OR (busy.state = 'admitted' AND busy.owner_state = 'active')
          OR (busy.state = 'pending' AND busy.lease_until > ${now}))`;
        const targetHasCapacity = this.targetLimits
          ? sql`NOT EXISTS (
              SELECT 1 FROM json_each(${this.targetLimits}) limits
              WHERE limits.key = ${kind} AND limits.value <= (
                SELECT COUNT(*) FROM automation_occurrences busy
                WHERE busy.scope = ${occurrences.scope}
                  AND json_extract(busy.target, '$.kind') = ${kind}
                  AND json_extract(busy.target, '$.route') = ${route}
                  AND ${busy}
              )
            )`
          : undefined;
        const row = this.db
          .select({ id: occurrences.id })
          .from(occurrences)
          .innerJoin(schedules, eq(schedules.id, occurrences.scheduleId))
          .where(
            and(
              eq(occurrences.scope, this.scope),
              lte(occurrences.retryAt, now),
              or(
                isNull(occurrences.leaseUntil),
                lte(occurrences.leaseUntil, now),
              ),
              or(
                inArray(occurrences.state, ["dispatching", "uncertain"]),
                and(
                  eq(occurrences.state, "admitted"),
                  eq(occurrences.ownerState, "active"),
                ),
                and(
                  eq(occurrences.state, "pending"),
                  eq(schedules.enabled, true),
                  eq(occurrences.revision, schedules.revision),
                  targetHasCapacity,
                  sql`(
                SELECT COUNT(*) FROM automation_occurrences busy
                WHERE busy.schedule_id = ${occurrences.scheduleId}
                  AND ${busy}
              ) < ${schedules.concurrency}`,
                ),
              ),
            ),
          )
          .orderBy(asc(occurrences.retryAt), asc(occurrences.sequence))
          .get();
        if (!row) return null;
        return (
          this.db
            .update(occurrences)
            .set({ lease: randomUUID(), leaseUntil: now + duration })
            .where(
              and(
                eq(occurrences.scope, this.scope),
                eq(occurrences.id, row.id),
              ),
            )
            .returning()
            .get() ?? null
        );
      })
      .immediate();
  }

  /** Revalidate configuration at the local boundary before allowing an owner write. */
  begin(id: string, lease: string, retryAt = this.now()) {
    return this.sqlite
      .transaction(() => {
        const row = this.scopedOccurrence(id);
        if (
          row?.lease !== lease ||
          row.leaseUntil === null ||
          row.leaseUntil <= this.now()
        )
          return false;
        if (
          row.state !== "pending" &&
          row.state !== "dispatching" &&
          row.state !== "uncertain"
        )
          return false;
        const schedule = this.inspect(row.scheduleId);
        if (!schedule?.enabled || schedule.revision !== row.revision) {
          this.finishClaim(
            id,
            lease,
            row.state === "pending"
              ? {
                  state: "skipped",
                  receipt: { reason: "schedule_changed_before_dispatch" },
                }
              : {
                  state: "uncertain",
                  detail: "schedule_changed_during_dispatch",
                  retryAt,
                },
          );
          return false;
        }
        this.db
          .update(occurrences)
          .set({ state: "dispatching" })
          .where(
            and(
              eq(occurrences.scope, this.scope),
              eq(occurrences.id, id),
              eq(occurrences.lease, lease),
            ),
          )
          .run();
        return true;
      })
      .immediate();
  }

  finishClaim(
    id: string,
    lease: string,
    observation: {
      state: "pending" | "uncertain" | "failed" | "admitted" | "skipped";
      receipt?: Json;
      detail?: string | null;
      ownerState?: "active" | "settled";
      retryAt?: number;
    },
  ) {
    return (
      this.db
        .update(occurrences)
        .set({
          ...observation,
          lease: null,
          leaseUntil: null,
        })
        .where(
          and(
            eq(occurrences.scope, this.scope),
            eq(occurrences.id, id),
            eq(occurrences.lease, lease),
          ),
        )
        .returning()
        .get() ?? null
    );
  }

  /** Admission writes share this transaction and must stay inside the supplied database. */
  deliver(
    occurrenceId: string,
    admit: (value: AutomationOccurrence) => Admission,
  ) {
    return this.sqlite
      .transaction(() => {
        const where = and(
          eq(occurrences.scope, this.scope),
          eq(occurrences.id, occurrenceId),
        );
        const occurrence = this.db
          .select()
          .from(occurrences)
          .where(where)
          .get();
        if (occurrence?.state !== "pending") return occurrence ?? null;
        const { state, receipt } = admit(occurrence);
        return this.db
          .update(occurrences)
          .set({ state, receipt: json.parse(receipt) })
          .where(where)
          .returning()
          .get();
      })
      .immediate();
  }
}
