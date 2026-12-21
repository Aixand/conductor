import { maxAutomationLineage } from "@conductor/operations";
import type Database from "better-sqlite3";
import { and, asc, eq, isNotNull, lte, sql } from "drizzle-orm";
import { drizzle } from "drizzle-orm/better-sqlite3";
import { integer, sqliteTable, text } from "drizzle-orm/sqlite-core";
import { z } from "zod";
import {
  type AutomationSchedule,
  type AutomationScheduler,
  automationTargetSchema,
  definitionDigest,
} from "./scheduler.js";

const path = z.array(z.string().min(1).max(128)).min(1).max(16);
export const automationEventRule = z.strictObject({
  source: automationTargetSchema,
  where: z
    .array(
      z.discriminatedUnion("op", [
        z.strictObject({ op: z.literal("equals"), path, value: z.json() }),
        z.strictObject({ op: z.literal("exists"), path }),
      ]),
    )
    .max(16)
    .default([]),
});
export const automationEvent = z.strictObject({
  id: z.string().min(1).max(200),
  data: z.json(),
  lineage: z.array(z.uuid()).max(maxAutomationLineage).default([]),
});
export const automationEventPage = z.strictObject({
  checkpoint: z.string().min(1).max(4096).nullable(),
  events: z.array(automationEvent).max(100),
  gap: z.string().min(1).max(128).optional(),
});

type EventRule = z.output<typeof automationEventRule>;
type EventDecision =
  | { state: "matched" }
  | { state: "skipped"; reason: "event_feedback_loop" }
  | {
      state: "skipped";
      reason: "condition_false";
      clause: number;
      path: string[];
    };
export type AutomationEvent = z.output<typeof automationEvent>;
export type AutomationEventPage = z.output<typeof automationEventPage>;
export type AutomationSource = {
  validate(source: EventRule["source"]): EventRule["source"];
  observe(
    source: EventRule["source"],
    checkpoint: string | null,
  ): Promise<AutomationEventPage>;
  authorizeDispatch?(
    source: EventRule["source"],
    eventId: string,
  ): Promise<boolean>;
  dispatchAllowed?(source: EventRule["source"], eventId: string): boolean;
};

const rules = sqliteTable("automation_event_rules", {
  scheduleId: text("schedule_id").primaryKey(),
  scope: text().notNull(),
  rule: text({ mode: "json" }).$type<EventRule>(),
  timed: integer({ mode: "boolean" }).notNull(),
  checkpoint: text(),
  pollAt: integer("poll_at").notNull().default(0),
  detail: text(),
});
const inputs = sqliteTable("automation_event_inputs", {
  occurrenceId: text("occurrence_id").primaryKey(),
  event: text({ mode: "json" }).$type<AutomationEvent>().notNull(),
  rule: text({ mode: "json" }).$type<EventRule>(),
  decision: text({ mode: "json" }).$type<EventDecision>(),
});
export type AutomationEventRuleState = typeof rules.$inferSelect;

function selectField(data: unknown, path: string[]) {
  let selected = data;
  for (const segment of path) {
    if (
      !selected ||
      typeof selected !== "object" ||
      !Object.hasOwn(selected, segment)
    )
      return undefined;
    selected = (selected as Record<string, unknown>)[segment];
  }
  return selected;
}

function conditionDecision(
  scheduleId: string,
  rule: EventRule,
  event: AutomationEvent,
): EventDecision {
  if (
    event.lineage.includes(scheduleId) ||
    event.lineage.length >= maxAutomationLineage
  )
    return { state: "skipped", reason: "event_feedback_loop" };
  const failed = rule.where.findIndex((test) => {
    const found = selectField(event.data, test.path);
    return (
      found === undefined ||
      (test.op === "equals" &&
        definitionDigest(found) !== definitionDigest(test.value))
    );
  });
  const clause = rule.where[failed];
  return clause
    ? {
        state: "skipped",
        reason: "condition_false",
        clause: failed,
        path: clause.path,
      }
    : { state: "matched" };
}

export class AutomationEvents {
  private readonly db;

  constructor(
    private readonly sqlite: Database.Database,
    private readonly scope: string,
    private readonly scheduler: AutomationScheduler,
  ) {
    this.sqlite
      .transaction(() => {
        this.sqlite.exec(`
      CREATE TABLE IF NOT EXISTS automation_event_rules (
        schedule_id TEXT PRIMARY KEY NOT NULL REFERENCES automation_schedules(id),
        scope TEXT NOT NULL, rule TEXT, timed INTEGER NOT NULL,
        checkpoint TEXT, poll_at INTEGER NOT NULL DEFAULT 0, detail TEXT
      );
      CREATE INDEX IF NOT EXISTS automation_event_rules_poll
        ON automation_event_rules(scope, poll_at);
      CREATE TABLE IF NOT EXISTS automation_event_inputs (
        occurrence_id TEXT PRIMARY KEY NOT NULL REFERENCES automation_occurrences(id),
        event TEXT NOT NULL, rule TEXT, decision TEXT
      );
      `);
        const columns = this.sqlite.pragma(
          "table_info('automation_event_inputs')",
        ) as { name: string }[];
        if (!columns.some(({ name }) => name === "decision"))
          this.sqlite.exec(`
          ALTER TABLE automation_event_inputs ADD COLUMN rule TEXT;
          ALTER TABLE automation_event_inputs ADD COLUMN decision TEXT;
        `);
      })
      .immediate();
    this.db = drizzle(sqlite);
  }

  initial(id: string, timed: boolean, rule: EventRule | null) {
    this.db
      .insert(rules)
      .values({ scheduleId: id, scope: this.scope, timed, rule })
      .onConflictDoNothing()
      .run();
  }

  configuration(id: string) {
    return this.db
      .select()
      .from(rules)
      .where(and(eq(rules.scope, this.scope), eq(rules.scheduleId, id)))
      .get();
  }

  revise(id: string, timed: boolean, rule: EventRule | null) {
    const previous = this.configuration(id);
    if (!previous) return this.initial(id, timed, rule);
    const reset =
      definitionDigest(previous.rule?.source ?? null) !==
      definitionDigest(rule?.source ?? null);
    this.db
      .update(rules)
      .set({
        timed,
        rule,
        ...(reset && { checkpoint: null, pollAt: 0, detail: null }),
      })
      .where(and(eq(rules.scope, this.scope), eq(rules.scheduleId, id)))
      .run();
  }

  due(now: number, limit: number) {
    return this.db
      .select()
      .from(rules)
      .where(
        and(
          eq(rules.scope, this.scope),
          isNotNull(rules.rule),
          lte(rules.pollAt, now),
          sql`EXISTS (SELECT 1 FROM automation_schedules s WHERE s.id = ${rules.scheduleId} AND s.enabled = 1)`,
        ),
      )
      .orderBy(asc(rules.pollAt), asc(rules.scheduleId))
      .limit(limit)
      .all();
  }

  snapshot(occurrenceId: string) {
    return this.db
      .select({
        event: inputs.event,
        eventRule: inputs.rule,
        eventDecision: inputs.decision,
      })
      .from(inputs)
      .where(eq(inputs.occurrenceId, occurrenceId))
      .get();
  }

  commit(
    schedule: AutomationSchedule,
    cursor: AutomationEventRuleState,
    pollAt: number,
    page?: AutomationEventPage,
    detail?: string,
  ) {
    this.sqlite
      .transaction(() => {
        const current = this.scheduler.inspect(schedule.id);
        const position = this.configuration(schedule.id);
        if (
          !position?.rule ||
          current?.revision !== schedule.revision ||
          current.enabled !== schedule.enabled ||
          position.checkpoint !== cursor.checkpoint ||
          position.pollAt !== cursor.pollAt
        )
          return;
        if (schedule.enabled && page) {
          const gapReason = page.gap;
          if (gapReason) {
            const gap = this.scheduler.enqueueEvent(
              schedule.id,
              `gap:${definitionDigest([cursor.checkpoint, page.checkpoint, page.gap])}`,
            );
            if (gap)
              this.scheduler.deliver(gap.id, () => ({
                state: "skipped",
                receipt: { reason: "event_gap", detail: gapReason },
              }));
          }
          for (const event of page.events) {
            const occurrence = this.scheduler.enqueueEvent(
              schedule.id,
              `owner:${definitionDigest([position.rule.source, event.id])}`,
            );
            if (!occurrence) continue;
            const decision = conditionDecision(
              schedule.id,
              position.rule,
              event,
            );
            const inserted = this.db
              .insert(inputs)
              .values({
                occurrenceId: occurrence.id,
                event,
                rule: position.rule,
                decision,
              })
              .onConflictDoNothing()
              .run();
            if (inserted.changes && decision.state === "skipped") {
              const { state, ...receipt } = decision;
              this.scheduler.deliver(occurrence.id, () => ({
                state,
                receipt,
              }));
            }
          }
        }
        this.db
          .update(rules)
          .set({
            pollAt,
            detail: detail ?? null,
            ...(page && { checkpoint: page.checkpoint }),
          })
          .where(
            and(eq(rules.scope, this.scope), eq(rules.scheduleId, schedule.id)),
          )
          .run();
      })
      .immediate();
  }
}
