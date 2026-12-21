import { createHash, randomUUID } from "node:crypto";
import { operationKey, operationScope } from "@conductor/operations";
import {
  type automationBudgetObservation,
  automationBudgetThreshold,
  type RunIncidentKind,
  runIncidentKind,
} from "@conductor/operations/sentinel";
import type Database from "better-sqlite3";
import {
  and,
  asc,
  count,
  eq,
  gt,
  gte,
  inArray,
  isNotNull,
  isNull,
  lte,
  ne,
  or,
  sql,
} from "drizzle-orm";
import { drizzle } from "drizzle-orm/better-sqlite3";
import { integer, sqliteTable, text } from "drizzle-orm/sqlite-core";
import { z } from "zod";

const missedOccurrences = z.discriminatedUnion("mode", [
  z.strictObject({ mode: z.literal("coalesce") }),
  z.strictObject({
    mode: z.literal("skip"),
    graceSeconds: z.int().min(0).max(86_400).default(30),
  }),
  z.strictObject({
    mode: z.literal("replay"),
    limit: z.int().min(1).max(32),
  }),
]);
type MissedOccurrences = z.output<typeof missedOccurrences>;

export const timerTiming = z
  .strictObject({
    at: z.int().nonnegative().max(8_640_000_000_000_000).optional(),
    intervalSeconds: z.int().min(30).max(31_536_000).optional(),
    missed: missedOccurrences.optional(),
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
export type AdmissionRetirementReason =
  | "event_source_revoked"
  | "automation_schedule_authority_inactive"
  | "automation_schedule_authority_invalid"
  | "schedule_window_closed";
export type AdmissionAttempt = {
  policyIdentity: string | null;
  retired: number;
  retirementReason: AdmissionRetirementReason | null;
};

export function isAdmissionRetirementReason(
  detail: string | null | undefined,
): detail is AdmissionRetirementReason {
  return (
    detail === "event_source_revoked" ||
    detail === "schedule_window_closed" ||
    detail === "automation_schedule_authority_inactive" ||
    detail === "automation_schedule_authority_invalid"
  );
}

export const scheduleConcurrency = z.int().min(1).max(16);
export const failureThreshold = z.int().positive();
export const admissionTimeoutSeconds = z.int().min(1).max(604_800);
const wallClockTime = z.string().regex(/^(?:[01]\d|2[0-3]):[0-5]\d$/u);
export const scheduleActiveWindow = z
  .strictObject({
    timeZone: z
      .string()
      .min(1)
      .max(128)
      .refine((timeZone) => {
        if (!/^[A-Za-z]/u.test(timeZone)) return false;
        try {
          new Intl.DateTimeFormat("en-GB", { timeZone });
          return true;
        } catch {
          return false;
        }
      }, "Use a named time zone."),
    start: wallClockTime,
    end: wallClockTime,
  })
  .refine(({ start, end }) => start !== end, "Use distinct window endpoints.");

export function inActiveWindow(
  { timeZone, start, end }: z.output<typeof scheduleActiveWindow>,
  instant: number,
) {
  const local = new Intl.DateTimeFormat("en-GB", {
    timeZone,
    hourCycle: "h23",
    hour: "2-digit",
    minute: "2-digit",
  }).format(instant);
  return start < end
    ? start <= local && local < end
    : start <= local || local < end;
}

type AutomationIncidentSuspension = {
  reason: "verified_run_incident";
  incidentId: string;
  incidentKind: RunIncidentKind;
  decisionId: string;
};
type AutomationSuspensionCause =
  | { reason: "consecutive_confirmed_failures"; consecutiveFailures: number }
  | AutomationIncidentSuspension
  | {
      reason: "project_budget_threshold";
      decisionId: string;
      budget: z.output<typeof automationBudgetObservation>;
    };
type AutomationSuspension = AutomationSuspensionCause & {
  occurrenceId: string;
  occurredAt: number;
  resumedAt: number | null;
};
type AutomationOwnerOutcome =
  | "succeeded"
  | "failed"
  | AutomationIncidentSuspension;
const retainedBudgetThreshold = z.strictObject({
  projectId: operationScope,
  authority: z.string().min(1),
  threshold: automationBudgetThreshold,
});
export type RetainedBudgetThreshold = z.output<typeof retainedBudgetThreshold>;
export const targetConcurrency = z.record(
  automationTargetSchema.shape.kind,
  z.int().min(1).max(100),
);
const pendingBudgetDetails = [
  "budget_queue_waiting",
  "budget_queue_review",
] as const;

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
  activeWindow: text("active_window", { mode: "json" }).$type<
    z.output<typeof scheduleActiveWindow>
  >(),
  admissionTimeoutSeconds: integer("admission_timeout_seconds"),
  requestKey: text("request_key"),
  requestDigest: text("request_digest"),
  failureThreshold: integer("failure_threshold"),
  suspendOnIncident: text("suspend_on_incident").$type<RunIncidentKind>(),
  suspendOnBudget: text("suspend_on_budget", {
    mode: "json",
  }).$type<RetainedBudgetThreshold>(),
  consecutiveFailures: integer("consecutive_failures").notNull().default(0),
  lastSuspension: text("last_suspension", {
    mode: "json",
  }).$type<AutomationSuspension>(),
  firstDue: integer("first_due").notNull(),
  intervalMs: integer("interval_ms"),
  missed: text("missed_occurrences", {
    mode: "json",
  }).$type<MissedOccurrences>(),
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
  admissionDeadline: integer("admission_deadline"),
  admissionExpiredAt: integer("admission_expired_at"),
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

type ScheduleCreation = {
  timing?: z.input<typeof timerTiming>;
  target: z.input<typeof automationTargetSchema>;
  key?: string;
  concurrency?: number;
  activeWindow?: z.input<typeof scheduleActiveWindow>;
  admissionTimeoutSeconds?: number;
  failureThreshold?: number;
  suspendOnIncident?: RunIncidentKind;
  suspendOnBudget?: RetainedBudgetThreshold;
  requestContext?: AutomationJson;
};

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
      if (!scheduleColumns.some(({ name }) => name === "failure_threshold"))
        sqlite.exec(`
      ALTER TABLE automation_schedules ADD COLUMN failure_threshold INTEGER;
      ALTER TABLE automation_schedules ADD COLUMN consecutive_failures INTEGER NOT NULL DEFAULT 0;
      ALTER TABLE automation_schedules ADD COLUMN last_suspension TEXT;
    `);
      if (!scheduleColumns.some(({ name }) => name === "suspend_on_incident"))
        sqlite.exec(
          "ALTER TABLE automation_schedules ADD COLUMN suspend_on_incident TEXT",
        );
      if (!scheduleColumns.some(({ name }) => name === "suspend_on_budget"))
        sqlite.exec(
          "ALTER TABLE automation_schedules ADD COLUMN suspend_on_budget TEXT",
        );
      if (!scheduleColumns.some(({ name }) => name === "active_window"))
        sqlite.exec(
          "ALTER TABLE automation_schedules ADD COLUMN active_window TEXT",
        );
      if (!scheduleColumns.some(({ name }) => name === "missed_occurrences"))
        sqlite.exec(
          "ALTER TABLE automation_schedules ADD COLUMN missed_occurrences TEXT",
        );
      if (
        !scheduleColumns.some(
          ({ name }) => name === "admission_timeout_seconds",
        )
      )
        sqlite.exec(
          "ALTER TABLE automation_schedules ADD COLUMN admission_timeout_seconds INTEGER",
        );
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
      if (!existing.some(({ name }) => name === "admission_deadline"))
        sqlite.exec(`
      ALTER TABLE automation_occurrences ADD COLUMN admission_deadline INTEGER;
      ALTER TABLE automation_occurrences ADD COLUMN admission_expired_at INTEGER;
    `);
      sqlite.exec(`
        CREATE INDEX IF NOT EXISTS automation_occurrence_target
        ON automation_occurrences(
          scope, json_extract(target, '$.kind'), json_extract(target, '$.route'), state
        );
        CREATE TABLE IF NOT EXISTS automation_admission_attempts (
          occurrence_id TEXT PRIMARY KEY REFERENCES automation_occurrences(id) ON DELETE CASCADE,
          policy_identity TEXT, retired INTEGER NOT NULL DEFAULT 0,
          retirement_reason TEXT, source_check_lease TEXT
        );
      `);
      const attempts = sqlite.pragma(
        "table_info('automation_admission_attempts')",
      ) as { name: string }[];
      if (!attempts.some(({ name }) => name === "retirement_reason"))
        sqlite.exec(
          "ALTER TABLE automation_admission_attempts ADD COLUMN retirement_reason TEXT",
        );
      if (!attempts.some(({ name }) => name === "source_check_lease"))
        sqlite.exec(
          "ALTER TABLE automation_admission_attempts ADD COLUMN source_check_lease TEXT",
        );
    })
    .immediate();
}

function scheduleTimes(
  timing: z.input<typeof timerTiming> | undefined,
  now: number,
) {
  if (!timing)
    return { firstDue: now, intervalMs: null, missed: null, nextDue: null };
  const { at, intervalSeconds, missed } = timerTiming.parse(timing);
  const intervalMs =
    intervalSeconds === undefined ? null : intervalSeconds * 1000;
  const firstDue = at ?? now + (intervalMs ?? 0);
  return { firstDue, intervalMs, missed: missed ?? null, nextDue: firstDue };
}

function deadline(schedule: AutomationSchedule, observedAt: number) {
  return schedule.admissionTimeoutSeconds === null
    ? null
    : observedAt + schedule.admissionTimeoutSeconds * 1000;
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
    this.sqlite.function(
      "automation_window_closed",
      { deterministic: true, directOnly: true },
      (window, instant) => {
        if (typeof window !== "string" || typeof instant !== "number") return 0;
        try {
          return Number(!inActiveWindow(JSON.parse(window), instant));
        } catch {
          return 0;
        }
      },
    );
    this.db = drizzle(this.sqlite);
  }

  private creation(input: ScheduleCreation) {
    const timing = input.timing && timerTiming.parse(input.timing);
    const target = automationTargetSchema.parse(input.target);
    const concurrency = scheduleConcurrency.parse(input.concurrency ?? 1);
    const activeWindow = scheduleActiveWindow
      .optional()
      .parse(input.activeWindow);
    const timeout = admissionTimeoutSeconds
      .optional()
      .parse(input.admissionTimeoutSeconds);
    const threshold =
      input.failureThreshold === undefined
        ? undefined
        : failureThreshold.parse(input.failureThreshold);
    const suspendOnIncident = runIncidentKind
      .optional()
      .parse(input.suspendOnIncident);
    const suspendOnBudget = retainedBudgetThreshold
      .optional()
      .parse(input.suspendOnBudget);
    const requestKey =
      input.key === undefined ? null : operationKey.parse(input.key);
    const requestDigest =
      requestKey === null
        ? null
        : definitionDigest({
            timing,
            target,
            concurrency,
            ...(activeWindow === undefined ? {} : { activeWindow }),
            ...(timeout === undefined
              ? {}
              : { admissionTimeoutSeconds: timeout }),
            ...(threshold === undefined ? {} : { failureThreshold: threshold }),
            ...(suspendOnIncident === undefined ? {} : { suspendOnIncident }),
            ...(suspendOnBudget === undefined ? {} : { suspendOnBudget }),
            requestContext: input.requestContext,
          });
    return {
      timing,
      target,
      concurrency,
      activeWindow,
      timeout,
      requestKey,
      requestDigest,
      threshold,
      suspendOnIncident,
      suspendOnBudget,
    };
  }

  private creationByKey(requestKey: string | null) {
    if (requestKey === null) return undefined;
    return this.db
      .select()
      .from(schedules)
      .where(
        and(
          eq(schedules.scope, this.scope),
          eq(schedules.requestKey, requestKey),
        ),
      )
      .get();
  }

  creationId(key: string) {
    return this.creationByKey(operationKey.parse(key))?.id;
  }

  private retainedCreation(
    requestKey: string | null,
    requestDigest: string | null,
  ) {
    const existing = this.creationByKey(requestKey);
    if (existing && existing.requestDigest !== requestDigest) {
      throw new AutomationError(
        "conflict",
        "The schedule key already identifies a different definition.",
      );
    }
    return existing;
  }

  replayCreation(input: ScheduleCreation) {
    const { requestKey, requestDigest } = this.creation(input);
    return this.retainedCreation(requestKey, requestDigest);
  }

  create(input: ScheduleCreation, scheduleId?: string) {
    const {
      timing,
      target,
      concurrency,
      activeWindow,
      timeout,
      requestKey,
      requestDigest,
      threshold,
      suspendOnIncident,
      suspendOnBudget,
    } = this.creation(input);
    const schedule = {
      id: scheduleId === undefined ? randomUUID() : z.uuid().parse(scheduleId),
      scope: this.scope,
      target,
      revision: 1,
      enabled: true,
      cancelled: false,
      concurrency,
      activeWindow: activeWindow ?? null,
      admissionTimeoutSeconds: timeout ?? null,
      requestKey,
      requestDigest,
      failureThreshold: threshold ?? null,
      suspendOnIncident: suspendOnIncident ?? null,
      suspendOnBudget: suspendOnBudget ?? null,
      consecutiveFailures: 0,
      lastSuspension: null,
      ...scheduleTimes(timing, this.now()),
    };
    return this.sqlite
      .transaction(() => {
        const existing = this.retainedCreation(requestKey, requestDigest);
        if (existing) return existing;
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
      activeWindow?: z.input<typeof scheduleActiveWindow> | null;
      admissionTimeoutSeconds?: number | null;
      failureThreshold?: number | null;
      suspendOnIncident?: RunIncidentKind | null;
      suspendOnBudget?: RetainedBudgetThreshold | null;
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
    const activeWindow = scheduleActiveWindow
      .nullish()
      .parse(input.activeWindow);
    return this.change(
      scheduleId,
      expected,
      (schedule) => ({
        ...schedule,
        ...timing,
        target: target ?? schedule.target,
        concurrency: concurrency ?? schedule.concurrency,
        activeWindow:
          activeWindow === undefined ? schedule.activeWindow : activeWindow,
        admissionTimeoutSeconds:
          input.admissionTimeoutSeconds === undefined
            ? schedule.admissionTimeoutSeconds
            : admissionTimeoutSeconds
                .nullable()
                .parse(input.admissionTimeoutSeconds),
        failureThreshold:
          input.failureThreshold == null
            ? input.failureThreshold === null
              ? null
              : schedule.failureThreshold
            : failureThreshold.parse(input.failureThreshold),
        suspendOnIncident:
          input.suspendOnIncident === undefined
            ? schedule.suspendOnIncident
            : runIncidentKind.nullable().parse(input.suspendOnIncident),
        suspendOnBudget:
          input.suspendOnBudget === undefined
            ? schedule.suspendOnBudget
            : retainedBudgetThreshold.nullable().parse(input.suspendOnBudget),
        consecutiveFailures: 0,
      }),
      "schedule_revised",
    );
  }

  setEnabled(scheduleId: string, expected: number, enabled: boolean) {
    return this.change(
      scheduleId,
      expected,
      (schedule) => {
        if (schedule.enabled === enabled) return schedule;
        const suspension = schedule.lastSuspension;
        return {
          ...schedule,
          enabled,
          consecutiveFailures: 0,
          lastSuspension:
            enabled && suspension?.resumedAt === null
              ? { ...suspension, resumedAt: this.now() }
              : suspension,
        };
      },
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
            retryAt: this.now(),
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

  retainEventAdmissionDeadline(id: string, admissionDeadline: number) {
    return (
      this.db
        .update(occurrences)
        .set({ admissionDeadline })
        .where(
          and(
            eq(occurrences.scope, this.scope),
            eq(occurrences.id, id),
            isNotNull(occurrences.eventKey),
            isNull(occurrences.admissionDeadline),
          ),
        )
        .returning()
        .get() ?? this.scopedOccurrence(id)
    );
  }

  enqueueEvent(
    scheduleId: string,
    sourceKey: string,
    upstreamDeadline?: number,
  ) {
    const eventKey = eventIdentity.parse(sourceKey);
    return this.sqlite
      .transaction(() => {
        const schedule = this.inspect(scheduleId);
        if (!schedule?.enabled) return null;
        const existing = this.event(schedule.id, eventKey);
        if (existing) return existing;
        const now = this.now();
        const localDeadline = deadline(schedule, now);
        return this.db
          .insert(occurrences)
          .values({
            id: randomUUID(),
            scope: this.scope,
            scheduleId,
            revision: schedule.revision,
            dueAt: now,
            observedAt: now,
            admissionDeadline:
              upstreamDeadline === undefined
                ? localDeadline
                : Math.min(localDeadline ?? upstreamDeadline, upstreamDeadline),
            target: schedule.target,
            state: "pending",
            eventKey,
          })
          .returning()
          .get();
      })
      .immediate();
  }

  pendingEvent(
    scheduleId: string,
    { excludePrefix }: { excludePrefix?: string } = {},
  ) {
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
            excludePrefix
              ? sql`substr(${occurrences.eventKey}, 1, ${excludePrefix.length}) <> ${excludePrefix}`
              : undefined,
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
          .orderBy(asc(occurrences.sequence))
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
        if (schedule.missed && schedule.missed.mode !== "coalesce") {
          const first = this.applyMissedPolicy(
            schedule,
            schedule.missed,
            dueAt,
            observedAt,
            coalesced,
          );
          this.db
            .update(schedules)
            .set({ nextDue })
            .where(eq(schedules.id, scheduleId))
            .run();
          return pending ?? first;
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
                  admissionDeadline: deadline(schedule, observedAt),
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

  private applyMissedPolicy(
    schedule: AutomationSchedule,
    policy: Exclude<MissedOccurrences, { mode: "coalesce" }>,
    dueAt: number,
    observedAt: number,
    elapsed: number,
  ) {
    const interval = schedule.intervalMs ?? 0;
    const latest = dueAt + elapsed * interval;
    const limit = policy.mode === "replay" ? policy.limit : 1;
    const timerRows = and(
      eq(occurrences.scheduleId, schedule.id),
      isNull(occurrences.eventKey),
    );
    const waiting =
      this.db
        .select({ count: count() })
        .from(occurrences)
        .where(
          and(
            timerRows,
            inArray(occurrences.state, ["pending", "dispatching", "uncertain"]),
          ),
        )
        .get()?.count ?? 0;
    const keep =
      policy.mode === "skip" && observedAt - latest > policy.graceSeconds * 1000
        ? 0
        : Math.min(elapsed + 1, Math.max(0, limit - waiting));
    const omitted = elapsed + 1 - keep;
    const identity = {
      scope: this.scope,
      scheduleId: schedule.id,
      revision: schedule.revision,
      observedAt,
      target: schedule.target,
    };
    if (omitted > 0) {
      const throughDueAt = dueAt + (omitted - 1) * interval;
      const existing =
        this.db
          .select({ count: count() })
          .from(occurrences)
          .where(
            and(
              timerRows,
              gte(occurrences.dueAt, dueAt),
              lte(occurrences.dueAt, throughDueAt),
              interval > 0
                ? sql`(${occurrences.dueAt} - ${dueAt}) % ${interval} = 0`
                : undefined,
            ),
          )
          .get()?.count ?? 0;
      if (omitted > existing)
        this.db
          .insert(occurrences)
          .values({
            ...identity,
            id: randomUUID(),
            dueAt,
            eventKey: `missed:${schedule.revision}:${dueAt}:${throughDueAt}`,
            state: "skipped",
            detail: "missed_occurrences",
            receipt: {
              reason: "missed_occurrences",
              count: omitted - existing,
              fromDueAt: dueAt,
              throughDueAt,
            },
          })
          .onConflictDoNothing()
          .run();
    }
    if (keep === 0) return null;
    const [first] = this.db
      .insert(occurrences)
      .values(
        Array.from({ length: keep }, (_, index) => ({
          ...identity,
          id: randomUUID(),
          dueAt: dueAt + (omitted + index) * interval,
          admissionDeadline: deadline(schedule, observedAt),
          state: "pending" as const,
        })),
      )
      .onConflictDoNothing()
      .returning()
      .all();
    return first ?? null;
  }

  scopedOccurrence(id: string) {
    return this.db
      .select()
      .from(occurrences)
      .where(and(eq(occurrences.scope, this.scope), eq(occurrences.id, id)))
      .get();
  }

  admissionAttempt(id: string) {
    return this.sqlite
      .prepare<[string], AdmissionAttempt>(`
        SELECT policy_identity AS policyIdentity, retired, retirement_reason AS retirementReason
        FROM automation_admission_attempts
        WHERE occurrence_id = ?
      `)
      .get(id);
  }

  retainAdmissionAttempt(id: string, lease: string, policyIdentity?: string) {
    return this.sqlite
      .prepare<
        [string | null, string, string, string, number],
        AdmissionAttempt
      >(
        `INSERT INTO automation_admission_attempts(occurrence_id, policy_identity)
        SELECT id, ? FROM automation_occurrences
        WHERE scope = ? AND id = ? AND lease = ? AND lease_until > ?
        ON CONFLICT(occurrence_id) DO UPDATE SET occurrence_id = excluded.occurrence_id
        RETURNING policy_identity AS policyIdentity, retired, retirement_reason AS retirementReason`,
      )
      .get(policyIdentity ?? null, this.scope, id, lease, this.now());
  }

  markAdmissionRetirement(
    id: string,
    lease: string,
    reason: AdmissionRetirementReason,
  ) {
    return this.sqlite
      .prepare<
        [AdmissionRetirementReason, string, string, string, number],
        AdmissionAttempt
      >(`
        UPDATE automation_admission_attempts
        SET retirement_reason = coalesce(retirement_reason, ?)
        WHERE occurrence_id = ? AND EXISTS (
          SELECT 1 FROM automation_occurrences
          WHERE id = occurrence_id AND scope = ? AND lease = ? AND lease_until > ?
        )
        RETURNING policy_identity AS policyIdentity, retired, retirement_reason AS retirementReason
      `)
      .get(reason, id, this.scope, lease, this.now());
  }

  claim(
    leaseMs: number,
    retiredSchedule?: string,
    sourceKinds: readonly string[] = [],
  ) {
    const duration = z.int().positive().parse(leaseMs);
    return this.sqlite
      .transaction(() => {
        const now = this.now();
        const kind = sql`json_extract(${occurrences.target}, '$.kind')`;
        const route = sql`json_extract(${occurrences.target}, '$.route')`;
        const busy = sql`(busy.state IN ('dispatching', 'uncertain')
          OR (busy.state = 'admitted' AND busy.owner_state = 'active')
          OR (busy.state = 'pending' AND busy.lease_until > ${now}
            AND NOT EXISTS (SELECT 1 FROM automation_admission_attempts cleanup
              WHERE cleanup.occurrence_id = busy.id
                AND (cleanup.retirement_reason IS NOT NULL OR cleanup.source_check_lease = busy.lease))))`;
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
        const dispatchCapacity = sql`(${targetHasCapacity ?? sql`1`} AND (
          SELECT COUNT(*) FROM automation_occurrences busy
          WHERE busy.schedule_id = ${occurrences.scheduleId} AND ${busy}
        ) < ${schedules.concurrency})`;
        const retirement = and(
          ne(occurrences.state, "admitted"),
          ne(occurrences.state, "failed"),
          sql`EXISTS (SELECT 1 FROM automation_admission_attempts attempt
            WHERE attempt.occurrence_id = ${occurrences.id} AND attempt.retired = 0
              AND (attempt.retirement_reason IS NOT NULL OR ${schedules.enabled} = 0
                OR ${occurrences.revision} <> ${schedules.revision}))`,
        );
        const pending = and(
          eq(occurrences.state, "pending"),
          eq(schedules.enabled, true),
          eq(occurrences.revision, schedules.revision),
        );
        const retainedAdmission = sql`(${pending}
          AND ${occurrences.admissionExpiredAt} IS NULL
          AND (${occurrences.admissionDeadline} IS NULL OR ${occurrences.admissionDeadline} > ${now})
          AND EXISTS (SELECT 1 FROM automation_admission_attempts attempt
            WHERE attempt.occurrence_id = ${occurrences.id} AND attempt.retired = 0
              AND attempt.retirement_reason IS NULL))`;
        const windowClosed = sql`automation_window_closed(${schedules.activeWindow}, ${now})`;
        const closedWindow = sql<number>`CASE WHEN ${retainedAdmission} AND ${windowClosed} = 1
          THEN 1 ELSE 0 END`;
        const sourceCheck = sourceKinds.length
          ? sql<number>`CASE WHEN ${occurrences.eventKey} IS NOT NULL
              AND ${retainedAdmission} AND ${windowClosed} = 0
              AND NOT ${dispatchCapacity}
              AND EXISTS (SELECT 1 FROM automation_event_inputs input
                WHERE input.occurrence_id = ${occurrences.id}
                  AND json_extract(coalesce(input.rule, (
                    SELECT rule FROM automation_event_rules WHERE schedule_id = ${schedules.id}
                  )), '$.source.kind') IN (SELECT value FROM json_each(${JSON.stringify(sourceKinds)})))
              THEN 1 ELSE 0 END`
          : sql<number>`0`;
        const row = this.db
          .select({ id: occurrences.id, closedWindow, sourceCheck })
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
              retiredSchedule
                ? and(eq(schedules.id, retiredSchedule), retirement)
                : or(
                    retirement,
                    eq(closedWindow, 1),
                    eq(sourceCheck, 1),
                    inArray(occurrences.state, ["dispatching", "uncertain"]),
                    and(
                      eq(occurrences.state, "skipped"),
                      inArray(occurrences.detail, [
                        ...pendingBudgetDetails,
                        "automation_budget_handoff_cleanup",
                      ]),
                    ),
                    and(
                      eq(occurrences.state, "admitted"),
                      eq(occurrences.ownerState, "active"),
                    ),
                    and(
                      pending,
                      or(
                        isNotNull(occurrences.admissionExpiredAt),
                        lte(occurrences.admissionDeadline, now),
                        dispatchCapacity,
                      ),
                    ),
                  ),
            ),
          )
          .orderBy(asc(occurrences.retryAt), asc(occurrences.sequence))
          .get();
        if (!row) return null;
        const lease = randomUUID();
        if (row.closedWindow)
          // Retain the denial before the lease is handed to the asynchronous owner check.
          this.sqlite
            .prepare(`UPDATE automation_admission_attempts SET retirement_reason = 'schedule_window_closed'
              WHERE occurrence_id = ?`)
            .run(row.id);
        if (row.sourceCheck)
          this.sqlite
            .prepare(`UPDATE automation_admission_attempts SET source_check_lease = ?
              WHERE occurrence_id = ?`)
            .run(lease, row.id);
        const claimed = this.db
          .update(occurrences)
          .set({ lease, leaseUntil: now + duration })
          .where(
            and(eq(occurrences.scope, this.scope), eq(occurrences.id, row.id)),
          )
          .returning()
          .get();
        if (!claimed) return null;
        return row.sourceCheck
          ? { ...claimed, sourceCheck: true as const }
          : claimed;
      })
      .immediate();
  }

  /** Revalidate configuration at the local boundary before allowing an owner write. */
  begin(
    id: string,
    lease: string,
    retryAt = this.now(),
    resumeWorkBudget = false,
  ) {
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
          this.sqlite
            .prepare(`SELECT 1 FROM automation_admission_attempts
            WHERE occurrence_id = ? AND source_check_lease = ?`)
            .get(id, lease)
        )
          return false;
        if (
          row.state !== "pending" &&
          row.state !== "dispatching" &&
          row.state !== "uncertain" &&
          !(
            resumeWorkBudget &&
            row.state === "admitted" &&
            row.target.kind === "work"
          )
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
    ownerOutcome?: AutomationOwnerOutcome,
  ) {
    if (!ownerOutcome) return this.saveOccurrence(id, lease, observation);
    return this.sqlite
      .transaction(() => {
        const row = this.saveOccurrence(id, lease, observation);
        if (row) this.recordOwnerOutcome(row, ownerOutcome);
        return row;
      })
      .immediate();
  }

  finishAdmissionRetirement(
    id: string,
    lease: string,
    observation: Parameters<AutomationScheduler["finishClaim"]>[2],
    ownerOutcome?: AutomationOwnerOutcome,
  ) {
    this.sqlite
      .transaction(() => {
        if (this.finishClaim(id, lease, observation, ownerOutcome))
          this.sqlite
            .prepare(
              "UPDATE automation_admission_attempts SET retired = 1 WHERE occurrence_id = ?",
            )
            .run(id);
      })
      .immediate();
  }

  markAdmissionExpired(id: string, lease: string) {
    return (
      this.db
        .update(occurrences)
        .set({
          admissionExpiredAt: sql`coalesce(${occurrences.admissionExpiredAt}, max(${occurrences.admissionDeadline}, ${this.now()}))`,
        })
        .where(
          and(
            eq(occurrences.scope, this.scope),
            eq(occurrences.id, id),
            eq(occurrences.lease, lease),
            isNotNull(occurrences.admissionDeadline),
          ),
        )
        .run().changes > 0
    );
  }

  private saveOccurrence(
    id: string,
    lease: string,
    observation: Partial<
      Pick<
        AutomationOccurrence,
        "state" | "receipt" | "detail" | "ownerState" | "retryAt"
      >
    >,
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

  private recordOwnerOutcome(
    occurrence: AutomationOccurrence,
    outcome: AutomationOwnerOutcome,
  ) {
    const schedule = this.inspect(occurrence.scheduleId);
    if (!schedule?.enabled || schedule.revision !== occurrence.revision) return;
    if (typeof outcome !== "string") {
      if (schedule.suspendOnIncident === outcome.incidentKind)
        this.suspend(schedule, occurrence.id, outcome);
      return;
    }
    if (schedule.failureThreshold === null) return;
    const failures =
      outcome === "failed" ? schedule.consecutiveFailures + 1 : 0;
    if (failures >= schedule.failureThreshold) {
      this.suspend(schedule, occurrence.id, {
        reason: "consecutive_confirmed_failures",
        consecutiveFailures: failures,
      });
    } else if (failures !== schedule.consecutiveFailures) {
      this.db
        .update(schedules)
        .set({ consecutiveFailures: failures })
        .where(
          and(eq(schedules.scope, this.scope), eq(schedules.id, schedule.id)),
        )
        .run();
    }
  }

  private suspend(
    schedule: AutomationSchedule,
    occurrenceId: string,
    cause: AutomationSuspensionCause,
  ) {
    this.change(
      schedule.id,
      schedule.revision,
      (current) => ({
        ...current,
        enabled: false,
        consecutiveFailures:
          cause.reason === "consecutive_confirmed_failures"
            ? cause.consecutiveFailures
            : current.consecutiveFailures,
        lastSuspension: {
          ...cause,
          occurrenceId,
          occurredAt: this.now(),
          resumedAt: null,
        },
      }),
      "schedule_suspended",
    );
  }

  suspendForProjectBudget(
    occurrenceId: string,
    lease: string,
    decisionId: string,
    budget: z.output<typeof automationBudgetObservation>,
    cleanupHandoff = false,
  ) {
    return this.sqlite
      .transaction(() => {
        const row = this.scopedOccurrence(occurrenceId);
        if (
          !row ||
          row.lease !== lease ||
          row.leaseUntil === null ||
          row.leaseUntil <= this.now()
        )
          return false;
        const schedule = this.inspect(row.scheduleId);
        const current =
          schedule?.enabled && schedule.revision === row.revision
            ? schedule
            : null;
        // A schedule change cannot close an already staged owner reservation.
        if (!current && !cleanupHandoff) return false;
        const binding = current?.suspendOnBudget;
        if (
          current &&
          (!binding ||
            binding.projectId !== budget.project_id ||
            binding.threshold.metric !== budget.metric ||
            binding.threshold.period !== budget.period ||
            binding.threshold.percent !== budget.percent ||
            (binding.threshold.period === "rolling" &&
              budget.period === "rolling" &&
              binding.threshold.window_seconds !== budget.window_seconds))
        )
          return false;
        if (budget.state !== "reached") return false;
        this.finishClaim(row.id, lease, {
          state: "skipped",
          receipt: { reason: "automation_project_budget_reached" },
          ...(cleanupHandoff && {
            detail: "automation_budget_handoff_cleanup",
          }),
          retryAt: this.now(),
        });
        if (current)
          this.suspend(current, row.id, {
            reason: "project_budget_threshold",
            decisionId,
            budget,
          });
        return true;
      })
      .immediate();
  }

  waitForBudget(
    row: AutomationOccurrence,
    lease: string,
    detail: (typeof pendingBudgetDetails)[number],
    retryAt: number,
  ) {
    return this.sqlite
      .transaction(() => {
        const current = this.inspect(row.scheduleId);
        const retained = current?.enabled && current.revision === row.revision;
        return this.finishClaim(
          row.id,
          lease,
          retained
            ? { state: "pending", detail, retryAt }
            : {
                state: "skipped",
                detail,
                retryAt: this.now(),
                receipt: { reason: "schedule_changed_before_budget_start" },
              },
        );
      })
      .immediate();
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
