import { createHash } from "node:crypto";
import {
  type AutomationOccurrence,
  AutomationScheduler,
  timerTiming,
} from "@conductor/automation";
import type { WorkManagerOwner } from "@conductor/manager-suite/work-manager";
import {
  canonicalDigest,
  installOperationFeed,
  openPrivateDatabase,
  operationKey,
  operationScope,
  readOperationFeed,
} from "@conductor/operations";
import { and, asc, eq, inArray } from "drizzle-orm";
import { drizzle } from "drizzle-orm/better-sqlite3";
import {
  integer,
  primaryKey,
  sqliteTable,
  text,
} from "drizzle-orm/sqlite-core";
import { z } from "zod";
import { type RunWork, runWorkSchema, WorkError } from "./contracts.js";
import type { WorkService } from "./index.js";

const dispatchRoute = runWorkSchema.pick({
  workItemId: true,
  target: true,
  assignment: true,
});
export const workDispatchSchema = z
  .strictObject({
    key: operationKey,
    timing: timerTiming.optional(),
    onWorkChange: z.boolean().optional(),
    onAutomation: z.boolean().optional(),
    concurrency: z.int().min(1).max(16),
    routes: z.array(dispatchRoute).min(1).max(100),
  })
  .refine(
    ({ timing, onWorkChange, onAutomation }) =>
      timing !== undefined || onWorkChange === true || onAutomation === true,
    "Configure a timer, Work Manager events, or an automation wake.",
  );
type Policy = z.output<typeof workDispatchSchema>;
const policies = sqliteTable(
  "work_dispatch_policies",
  {
    scope: text().notNull(),
    key: text("policy_key").notNull(),
    scheduleId: text("schedule_id").notNull(),
    route: text().notNull(),
    spec: text({ mode: "json" }).$type<Policy>().notNull(),
    executionRoutes: text("execution_routes", { mode: "json" })
      .$type<Record<string, string>>()
      .notNull(),
  },
  (table) => [primaryKey({ columns: [table.scope, table.key] })],
);
const runs = sqliteTable("work_dispatch_runs", {
  key: text("request_key").primaryKey(),
  scope: text().notNull(),
  policyKey: text("policy_key").notNull(),
  occurrenceId: text("occurrence_id").notNull(),
  workItemId: text("work_item_id").notNull(),
  version: integer().notNull(),
  rank: integer().notNull(),
  intent: text({ mode: "json" }).$type<RunWork>().notNull(),
  state: text({ enum: ["active", "rejected", "settled"] }).notNull(),
  detail: text(),
});
const eventPositions = sqliteTable(
  "work_dispatch_event_positions",
  {
    scope: text().notNull(),
    policyKey: text("policy_key").notNull(),
    checkpoint: text().notNull(),
  },
  (table) => [primaryKey({ columns: [table.scope, table.policyKey] })],
);

const rejectionCodes = new Set([
  "admission_rejected",
  "already_reserved",
  "assignment_conflict",
  "assignment_scope",
  "not_actionable",
  "version_conflict",
  "VERSION_CONFLICT",
]);
function codeOf(error: unknown) {
  return error instanceof Error &&
    "code" in error &&
    typeof error.code === "string"
    ? error.code
    : "work_dispatch_error";
}

/** Schedules select authorized items, while WorkService admits and tracks each execution. */
export class WorkDispatcher {
  private readonly sqlite;
  private readonly db;
  private readonly scheduler;
  private readonly scope: string;

  constructor(
    private readonly options: {
      directory: string;
      scope: string;
      workManager: WorkManagerOwner;
      work: Pick<
        WorkService,
        "executionBinding" | "inspect" | "run" | "stopUnsubmitted"
      >;
      now?: () => number;
    },
  ) {
    this.scope = operationScope.parse(options.scope);
    this.sqlite = openPrivateDatabase(
      options.directory,
      "work-dispatch.sqlite3",
    );
    try {
      this.sqlite.pragma("busy_timeout = 5000");
      this.sqlite.pragma("journal_mode = WAL");
      this.sqlite.pragma("synchronous = FULL");
      this.sqlite.pragma("foreign_keys = ON");
      this.scheduler = new AutomationScheduler(
        this.sqlite,
        this.scope,
        options.now,
      );
      this.sqlite.exec(`
        CREATE TABLE IF NOT EXISTS work_dispatch_policies (
          scope TEXT NOT NULL, policy_key TEXT NOT NULL,
          schedule_id TEXT NOT NULL REFERENCES automation_schedules(id),
          route TEXT NOT NULL, spec TEXT NOT NULL, execution_routes TEXT NOT NULL,
          PRIMARY KEY(scope, policy_key)
        );
        CREATE TABLE IF NOT EXISTS work_dispatch_runs (
          request_key TEXT PRIMARY KEY NOT NULL, scope TEXT NOT NULL, policy_key TEXT NOT NULL,
          occurrence_id TEXT NOT NULL REFERENCES automation_occurrences(id),
          work_item_id TEXT NOT NULL, version INTEGER NOT NULL, rank INTEGER NOT NULL,
          intent TEXT NOT NULL, state TEXT NOT NULL, detail TEXT,
          FOREIGN KEY(scope, policy_key) REFERENCES work_dispatch_policies(scope, policy_key)
        );
        CREATE UNIQUE INDEX IF NOT EXISTS dispatch_item_version ON work_dispatch_runs
          (scope, work_item_id, version) WHERE state <> 'rejected';
        CREATE UNIQUE INDEX IF NOT EXISTS dispatch_active_item ON work_dispatch_runs
          (scope, work_item_id) WHERE state = 'active';
        CREATE UNIQUE INDEX IF NOT EXISTS dispatch_policy_item ON work_dispatch_runs
          (scope, policy_key, work_item_id) WHERE state <> 'rejected';
        CREATE INDEX IF NOT EXISTS dispatch_policy_state ON work_dispatch_runs(scope, policy_key, state);
        CREATE TABLE IF NOT EXISTS work_dispatch_event_positions (
          scope TEXT NOT NULL, policy_key TEXT NOT NULL, checkpoint TEXT NOT NULL,
          PRIMARY KEY(scope, policy_key),
          FOREIGN KEY(scope, policy_key) REFERENCES work_dispatch_policies(scope, policy_key)
        );
      `);
      this.sqlite
        .transaction(() => {
          installOperationFeed(this.sqlite, "automation_occurrences", {
            scope: "NEW.scope",
            route: `COALESCE((SELECT p.route FROM work_dispatch_policies p
              WHERE p.scope = NEW.scope AND p.schedule_id = NEW.schedule_id), '')`,
            kind: "'work-dispatch-occurrence'",
            key: "NEW.id",
            evidence: `json_object('id', NEW.id, 'scheduleId', NEW.schedule_id,
              'state', NEW.state, 'ownerState', NEW.owner_state, 'revision', NEW.revision,
              'detail', NEW.detail, 'target', json(NEW.target), 'receipt', json(NEW.receipt))`,
          });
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

  get operationBinding() {
    return `work-dispatch:${canonicalDigest([this.scope, this.options.workManager.route])}`;
  }

  operationChanges(after: number, limit: number) {
    return readOperationFeed(
      this.sqlite,
      { scope: this.scope, id: this.options.workManager.route },
      after,
      limit,
    );
  }

  operationOccurrence(id: string) {
    const occurrence = this.scheduler.scopedOccurrence(id);
    if (!occurrence) return null;
    const policy = this.policy(occurrence.target.reference);
    return policy?.route === this.options.workManager.route &&
      policy.scheduleId === occurrence.scheduleId
      ? occurrence
      : null;
  }

  operationAttempt(key: string) {
    return this.db
      .select({ id: runs.occurrenceId, policyKey: runs.policyKey })
      .from(runs)
      .innerJoin(
        policies,
        and(eq(policies.scope, runs.scope), eq(policies.key, runs.policyKey)),
      )
      .where(
        and(
          eq(runs.scope, this.scope),
          eq(runs.key, key),
          eq(policies.route, this.options.workManager.route),
        ),
      )
      .get();
  }

  create(raw: z.input<typeof workDispatchSchema>) {
    const spec = workDispatchSchema.parse(raw);
    if (
      new Set(spec.routes.map((route) => route.workItemId)).size !==
      spec.routes.length
    )
      throw new WorkError(
        "conflict",
        "Specify one dispatch target per work item.",
      );
    const executionRoutes = Object.fromEntries(
      spec.routes.map((route) => {
        if (route.target.kind !== "workflow" && !route.assignment)
          throw new WorkError(
            "assignment_scope",
            "Agent and supervisor dispatch require a work assignment.",
          );
        return [
          route.workItemId,
          this.options.work.executionBinding(route.target),
        ];
      }),
    );
    return this.sqlite
      .transaction(() => {
        const previous = this.policy(spec.key);
        if (previous) {
          this.requireOwner(previous);
          if (JSON.stringify(previous.spec) !== JSON.stringify(spec))
            throw new WorkError(
              "conflict",
              "This key already identifies a different dispatch policy.",
            );
          return this.view(previous);
        }
        const schedule = this.scheduler.create({
          timing: spec.timing,
          target: { kind: "work", reference: spec.key },
        });
        const policy = {
          scope: this.scope,
          key: spec.key,
          scheduleId: schedule.id,
          route: this.options.workManager.route,
          executionRoutes,
          spec,
        };
        this.db.insert(policies).values(policy).run();
        return this.view(policy);
      })
      .immediate();
  }

  inspect(key: string, after = 0) {
    const policy = this.policy(key);
    if (!policy) return null;
    this.requireOwner(policy);
    const occurrences = this.scheduler.history(policy.scheduleId, after);
    return {
      ...this.view(policy),
      occurrences,
      runs: this.db
        .select({
          key: runs.key,
          occurrenceId: runs.occurrenceId,
          workItemId: runs.workItemId,
          version: runs.version,
          state: runs.state,
          detail: runs.detail,
        })
        .from(runs)
        .where(
          and(
            eq(runs.scope, this.scope),
            eq(runs.policyKey, key),
            inArray(
              runs.occurrenceId,
              occurrences.map(({ id }) => id),
            ),
          ),
        )
        .orderBy(asc(runs.rank))
        .all(),
      active: this.active(policy.key).map(
        ({ key, occurrenceId, workItemId, version, detail }) => ({
          key,
          occurrenceId,
          workItemId,
          version,
          detail,
        }),
      ),
    };
  }

  cancel(key: string) {
    const policy = this.policy(key);
    if (!policy) return null;
    this.requireOwner(policy);
    this.scheduler.cancel(policy.scheduleId);
    return this.inspect(key);
  }

  async tick(key: string) {
    const policy = this.policy(key);
    if (!policy) return null;
    this.requireOwner(policy);
    await Promise.all(this.active(key).map((row) => this.advance(row, policy)));
    const occurrence = this.scheduler.take(policy.scheduleId);
    if (occurrence) await this.select(policy, occurrence);
    if (
      policy.spec.onWorkChange &&
      this.scheduler.inspect(policy.scheduleId)?.enabled
    ) {
      let event = this.scheduler.pendingEvent(policy.scheduleId);
      if (!event) {
        await this.observeEvents(policy);
        event = this.scheduler.pendingEvent(policy.scheduleId);
      }
      if (event) await this.select(policy, event);
    }
    return this.inspect(key);
  }

  automationBinding(key: string) {
    const policy = this.automationPolicy(key);
    return `work:${createHash("sha256")
      .update(
        JSON.stringify([
          this.scope,
          policy.route,
          policy.scheduleId,
          policy.executionRoutes,
        ]),
      )
      .digest("hex")}`;
  }

  async automationWake(
    policyKey: string,
    invocationKey: string,
    submit: boolean,
  ) {
    const policy = this.automationPolicy(policyKey);
    const eventKey = `conductor:${operationKey.parse(invocationKey)}`;
    let occurrence = this.scheduler.event(policy.scheduleId, eventKey);
    if (submit && (!occurrence || occurrence.state === "pending")) {
      occurrence ??= this.scheduler.enqueueEvent(policy.scheduleId, eventKey);
      if (!occurrence)
        throw new WorkError(
          "schedule_cancelled",
          "The work dispatch policy is disabled.",
        );
      await this.select(policy, occurrence);
      occurrence = this.scheduler.event(policy.scheduleId, eventKey);
    } else if (occurrence?.state === "admitted") {
      await this.advanceOccurrence(policy, occurrence.id);
    }
    if (!occurrence || occurrence.state === "pending") return null;
    return {
      policyKey,
      operationId: invocationKey,
      occurrenceId: occurrence.id,
      state: occurrence.state,
      receipt: occurrence.receipt,
      active: this.active(policyKey).some(
        (row) => row.occurrenceId === occurrence?.id,
      ),
    };
  }

  private automationPolicy(key: string) {
    const policy = this.policy(key);
    if (!policy?.spec.onAutomation)
      throw new WorkError(
        "not_found",
        "No work dispatch policy permits automation wakes under this key.",
      );
    this.requireOwner(policy);
    return policy;
  }

  private async observeEvents(policy: typeof policies.$inferSelect) {
    const position = and(
      eq(eventPositions.scope, this.scope),
      eq(eventPositions.policyKey, policy.key),
    );
    const read = () =>
      this.db
        .select({ checkpoint: eventPositions.checkpoint })
        .from(eventPositions)
        .where(position)
        .get()?.checkpoint ?? null;
    const previous = read();
    const page = await this.options.workManager.dispatchEvents(previous);
    this.sqlite
      .transaction(() => {
        if (
          !this.scheduler.inspect(policy.scheduleId)?.enabled ||
          read() !== previous
        )
          return;
        for (const id of page.eventIds)
          this.scheduler.enqueueEvent(policy.scheduleId, `work-manager:${id}`);
        if (page.reset) {
          const identity =
            previous === null
              ? "initial"
              : createHash("sha256").update(previous).digest("hex");
          this.scheduler.enqueueEvent(
            policy.scheduleId,
            `work-manager-rescan:${page.reset}:${identity}`,
          );
        }
        this.db
          .insert(eventPositions)
          .values({
            scope: this.scope,
            policyKey: policy.key,
            checkpoint: page.checkpoint,
          })
          .onConflictDoUpdate({
            target: [eventPositions.scope, eventPositions.policyKey],
            set: { checkpoint: page.checkpoint },
          })
          .run();
      })
      .immediate();
  }

  private async select(
    policy: typeof policies.$inferSelect,
    occurrence: AutomationOccurrence,
  ) {
    const key = policy.key;
    const routes = new Map(
      policy.spec.routes.map((route) => [route.workItemId, route]),
    );
    const candidates =
      this.active(key).length >= policy.spec.concurrency
        ? []
        : await this.options.workManager.prioritized([...routes.keys()]);
    const selection = this.scheduler.deliver(occurrence.id, (current) => {
      if (current.target.kind !== "work" || current.target.reference !== key)
        throw new WorkError(
          "owner_receipt",
          "The occurrence belongs to a different dispatch policy.",
        );
      const selected: { key: string; workItemId: string; version: number }[] =
        [];
      const capacity = policy.spec.concurrency - this.active(key).length;
      for (const candidate of candidates) {
        if (selected.length >= capacity) break;
        if (
          current.eventKey?.startsWith("work-slot-released:") &&
          this.db
            .select({ key: runs.key })
            .from(runs)
            .where(
              and(
                eq(runs.scope, this.scope),
                eq(runs.policyKey, key),
                eq(runs.workItemId, candidate.workItemId),
                eq(runs.version, candidate.version),
                eq(runs.state, "rejected"),
              ),
            )
            .get()
        )
          continue;
        const route = routes.get(candidate.workItemId);
        if (!route)
          throw new WorkError(
            "owner_receipt",
            "Work Manager returned an item outside the dispatch policy.",
          );
        const requestKey = `work-auto:${createHash("sha256")
          .update(
            JSON.stringify([
              current.id,
              candidate.workItemId,
              candidate.version,
            ]),
          )
          .digest("hex")}`;
        const intent: RunWork = {
          ...route,
          key: requestKey,
          workspaceId: this.options.workManager.workspaceId,
          expectedVersion: candidate.version,
        };
        const inserted = this.db
          .insert(runs)
          .values({
            key: requestKey,
            scope: this.scope,
            policyKey: key,
            occurrenceId: current.id,
            workItemId: candidate.workItemId,
            version: candidate.version,
            rank: selected.length,
            state: "active",
            intent,
          })
          .onConflictDoNothing()
          .run();
        if (inserted.changes > 0)
          selected.push({ key: requestKey, ...candidate });
      }
      return selected.length
        ? { state: "admitted", receipt: { selected, reason: null } }
        : {
            state: "skipped",
            receipt: {
              selected,
              reason: capacity > 0 ? "no_actionable_work" : "concurrency_limit",
            },
          };
    });
    if (selection?.state === "admitted") {
      await this.advanceOccurrence(policy, occurrence.id);
    }
  }

  private async advanceOccurrence(
    policy: typeof policies.$inferSelect,
    occurrenceId: string,
  ) {
    await Promise.all(
      this.active(policy.key)
        .filter((row) => row.occurrenceId === occurrenceId)
        .map((row) => this.advance(row, policy)),
    );
  }

  private policy(key: string) {
    return this.db
      .select()
      .from(policies)
      .where(
        and(
          eq(policies.scope, this.scope),
          eq(policies.key, operationKey.parse(key)),
        ),
      )
      .get();
  }

  private active(key: string) {
    return this.db
      .select()
      .from(runs)
      .where(
        and(
          eq(runs.scope, this.scope),
          eq(runs.policyKey, key),
          eq(runs.state, "active"),
        ),
      )
      .orderBy(asc(runs.rank))
      .all();
  }

  private view(policy: typeof policies.$inferSelect) {
    return {
      policy: policy.spec,
      schedule: this.scheduler.inspect(policy.scheduleId),
    };
  }

  private requireOwner(policy: typeof policies.$inferSelect) {
    if (
      policy.route !== this.options.workManager.route ||
      policy.spec.routes.some(
        (route) =>
          this.options.work.executionBinding(route.target) !==
          policy.executionRoutes[route.workItemId],
      )
    )
      throw new WorkError(
        "owner_changed",
        "The dispatch policy belongs to a different owner route.",
      );
  }

  private async advance(
    row: typeof runs.$inferSelect,
    policy: typeof policies.$inferSelect,
  ) {
    const work = this.options.work;
    let state: typeof row.state = "active";
    let detail: string | null = null;
    try {
      const view = await work.inspect(row.key);
      if (
        view?.result &&
        ["completed", "failed", "cancelled", "blocked"].includes(
          view.state ?? "",
        )
      ) {
        state = "settled";
        detail = view.state;
      } else if (view?.attempt.admissionState === "rejected") {
        state = "rejected";
        detail = view.attempt.admissionError?.code ?? "admission_rejected";
      } else if (
        !view?.attempt.reference &&
        this.scheduler.inspect(policy.scheduleId)?.enabled
      ) {
        await work.run(row.intent);
      } else if (
        (!view || view.attempt.admissionState === "reserved") &&
        work.stopUnsubmitted(
          row.key,
          "The dispatch policy was cancelled before submission.",
        )
      ) {
        state = "rejected";
        detail = "schedule_cancelled";
      }
    } catch (error) {
      detail = codeOf(error);
      // A request that has started submission retains its slot until the owner settles it.
      if (rejectionCodes.has(detail) && work.stopUnsubmitted(row.key, detail))
        state = "rejected";
    }
    this.sqlite
      .transaction(() => {
        const changed = this.db
          .update(runs)
          .set({ state, detail })
          .where(
            and(
              eq(runs.key, row.key),
              eq(runs.state, "active"),
              eq(runs.scope, this.scope),
            ),
          )
          .run();
        if (
          changed.changes > 0 &&
          state !== "active" &&
          policy.spec.onWorkChange
        )
          this.scheduler.enqueueEvent(
            policy.scheduleId,
            `work-slot-released:${row.key}`,
          );
      })
      .immediate();
  }
}
