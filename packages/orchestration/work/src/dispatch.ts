import { createHash } from "node:crypto";
import {
  type AutomationOccurrence,
  AutomationScheduler,
  admissionTimeoutSeconds,
  timerTiming,
} from "@conductor/automation";
import type { WorkManagerOwner } from "@conductor/manager-suite/work-manager";
import {
  type AutomationOrigin,
  automationOriginSchema,
  canonicalDigest,
  installOperationFeed,
  openPrivateDatabase,
  operationKey,
  operationScope,
  readOperationFeed,
} from "@conductor/operations";
import {
  type OperationPolicy,
  type RunIncidentKind,
  SentinelPolicyError,
} from "@conductor/operations/sentinel";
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
import type { WorkHandoffClosure } from "./executions.js";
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
    admissionTimeoutSeconds: admissionTimeoutSeconds.optional(),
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
  "definition_retired",
  "not_actionable",
  "version_conflict",
  "VERSION_CONFLICT",
]);
const automationEventPrefix = "conductor:";
export type WorkWakeAdmission = {
  budgetGuarded?: boolean;
  checkBudgetBeforeHandoff?(): Promise<void>;
  checkSourceBeforeHandoff?(): Promise<boolean>;
  closeUnsubmitted?: Exclude<WorkHandoffClosure, "admission_expired">;
};

function codeOf(error: unknown) {
  if (
    error instanceof SentinelPolicyError &&
    error.decision?.reason === "budget_queue_waiting"
  )
    return "budget_queue_waiting";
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
  private readonly now: () => number;

  constructor(
    private readonly options: {
      directory: string;
      scope: string;
      workManager: WorkManagerOwner;
      work: Pick<
        WorkService,
        "executionBinding" | "inspect" | "run" | "stopUnsubmitted"
      > &
        Partial<
          Pick<
            WorkService,
            | "expireAdmission"
            | "hasAcceptedAdmission"
            | "closeUnsubmittedAutomationHandoff"
            | "supportsWorkflowRunIncidents"
            | "inspectWorkflowRunIncident"
          >
        >;
      now?: () => number;
      policy?: OperationPolicy;
    },
  ) {
    this.scope = operationScope.parse(options.scope);
    this.now = options.now ?? Date.now;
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
        this.now,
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
        CREATE TABLE IF NOT EXISTS work_dispatch_decisions (
          scope TEXT NOT NULL, policy_key TEXT NOT NULL, action TEXT NOT NULL,
          decision_id TEXT NOT NULL,
          PRIMARY KEY(scope, policy_key, action),
          FOREIGN KEY(scope, policy_key) REFERENCES work_dispatch_policies(scope, policy_key)
        );
        CREATE TABLE IF NOT EXISTS work_dispatch_origins (
          occurrence_id TEXT PRIMARY KEY NOT NULL REFERENCES automation_occurrences(id),
          origin TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS work_dispatch_budget_guards (
          occurrence_id TEXT PRIMARY KEY NOT NULL REFERENCES automation_occurrences(id),
          guarded INTEGER NOT NULL CHECK (guarded IN (0, 1))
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

  occurrenceOrigin(id: string) {
    if (!this.operationOccurrence(id)) return undefined;
    const row = this.sqlite
      .prepare<[string], { origin: string }>(
        "SELECT origin FROM work_dispatch_origins WHERE occurrence_id = ?",
      )
      .get(id);
    return row
      ? automationOriginSchema.parse(JSON.parse(row.origin))
      : undefined;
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
    this.requireDirectAdministration();
    return this.saveCreation(this.prepareCreation(raw));
  }

  private prepareCreation(raw: z.input<typeof workDispatchSchema>) {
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
    return { spec, executionRoutes };
  }

  private replayCreation(spec: Policy) {
    const previous = this.policy(spec.key);
    if (!previous) return undefined;
    this.requireOwner(previous);
    if (canonicalDigest(previous.spec) !== canonicalDigest(spec))
      throw new WorkError(
        "conflict",
        "This key already identifies a different dispatch policy.",
      );
    return this.view(previous);
  }

  async createAuthorized(raw: z.input<typeof workDispatchSchema>) {
    const prepared = this.prepareCreation(raw);
    const { spec, executionRoutes } = prepared;
    const previous = this.replayCreation(spec);
    if (previous) return previous;
    const decision = await this.options.policy?.authorize({
      operation: "work.dispatch.create",
      operationKey: spec.key,
      scope: this.scope,
      route: this.options.workManager.route,
      target: spec.key,
      intentDigest: canonicalDigest([spec, executionRoutes]),
      context: {
        route_count: spec.routes.length,
        work_item_ids: spec.routes.map((route) => route.workItemId),
        target_kinds: spec.routes.map((route) => route.target.kind),
        execution_routes: executionRoutes,
        concurrency: spec.concurrency,
        timer: spec.timing ?? null,
        ...(spec.admissionTimeoutSeconds !== undefined && {
          admission_timeout_seconds: spec.admissionTimeoutSeconds,
        }),
        on_work_change: spec.onWorkChange === true,
        on_automation: spec.onAutomation === true,
      },
    });
    return this.saveCreation(prepared, decision);
  }

  private saveCreation(
    { spec, executionRoutes }: ReturnType<WorkDispatcher["prepareCreation"]>,
    decision?: string,
  ) {
    return this.sqlite
      .transaction(() => {
        const previous = this.replayCreation(spec);
        if (previous) return previous;
        const schedule = this.scheduler.create({
          timing: spec.timing,
          admissionTimeoutSeconds: spec.admissionTimeoutSeconds,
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
        this.requireOwner(policy);
        this.db.insert(policies).values(policy).run();
        this.recordDecision(spec.key, "create", decision);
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
    this.requireDirectAdministration();
    const policy = this.policy(key);
    return policy ? this.saveCancellation(policy) : null;
  }

  async cancelAuthorized(key: string, operation = key) {
    const policy = this.policy(key);
    if (!policy) return null;
    this.requireOwner(policy);
    const schedule = this.scheduler.inspect(policy.scheduleId);
    if (!schedule || schedule.cancelled) return this.inspect(key);
    const decision = await this.options.policy?.authorize({
      operation: "work.dispatch.cancel",
      operationKey: operationKey.parse(operation),
      scope: this.scope,
      route: policy.route,
      target: policy.scheduleId,
      intentDigest: canonicalDigest([
        key,
        policy.scheduleId,
        schedule.revision,
      ]),
      context: { policy_key: key, expected_revision: schedule.revision },
    });
    return this.saveCancellation(policy, schedule.revision, decision);
  }

  private saveCancellation(
    policy: typeof policies.$inferSelect,
    expected?: number,
    decision?: string,
  ) {
    return this.sqlite
      .transaction(() => {
        this.requireOwner(policy);
        const current = this.scheduler.inspect(policy.scheduleId);
        if (!current?.cancelled) {
          this.scheduler.cancel(policy.scheduleId, expected);
          this.recordDecision(policy.key, "cancel", decision);
        }
        return this.inspect(policy.key);
      })
      .immediate();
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
      const pendingWorkChange = () =>
        this.scheduler.pendingEvent(policy.scheduleId, {
          excludePrefix: automationEventPrefix,
        });
      let event = pendingWorkChange();
      if (!event) {
        await this.observeEvents(policy);
        event = pendingWorkChange();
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

  supportsAutomationRunIncidents(key: string) {
    return Boolean(
      this.options.work.supportsWorkflowRunIncidents &&
        this.automationPolicy(key).spec.routes.some(
          ({ target }) => target.kind === "workflow",
        ),
    );
  }

  async inspectAutomationRunIncidents(
    policyKey: string,
    invocationKey: string,
    kind: RunIncidentKind,
  ) {
    const policy = this.automationPolicy(policyKey);
    const occurrence = this.scheduler.event(
      policy.scheduleId,
      `${automationEventPrefix}${operationKey.parse(invocationKey)}`,
    );
    const work = this.options.work;
    if (!work.supportsWorkflowRunIncidents || !work.inspectWorkflowRunIncident)
      return { incidents: [], complete: false };
    if (occurrence?.state !== "admitted")
      return { incidents: [], complete: occurrence !== null };
    const candidates = this.db
      .select({ key: runs.key })
      .from(runs)
      .where(
        and(
          eq(runs.scope, this.scope),
          eq(runs.policyKey, policy.key),
          eq(runs.occurrenceId, occurrence.id),
          eq(runs.state, "active"),
        ),
      )
      .orderBy(asc(runs.rank))
      .all();
    const inspected = await Promise.allSettled(
      candidates.map(({ key }) => work.inspectWorkflowRunIncident?.(key, kind)),
    );
    return {
      incidents: inspected.flatMap((result) =>
        result.status === "fulfilled" && result.value ? [result.value] : [],
      ),
      complete: inspected.every((result) => result.status === "fulfilled"),
    };
  }

  async automationWake(
    policyKey: string,
    invocationKey: string,
    submit: boolean,
    canDispatch?: () => boolean,
    admissionDeadline?: number,
    automationOrigin?: AutomationOrigin,
    admission?: WorkWakeAdmission,
  ) {
    const policy = this.automationPolicy(policyKey);
    const eventKey = `${automationEventPrefix}${operationKey.parse(invocationKey)}`;
    if (
      automationOrigin &&
      invocationKey !== `automation:${automationOrigin.occurrenceId}`
    )
      throw new WorkError(
        "owner_receipt",
        "The Work wake belongs to a different automation occurrence.",
      );
    let occurrence = this.sqlite
      .transaction(() => {
        const existing = this.scheduler.event(policy.scheduleId, eventKey);
        const saved =
          existing ??
          (submit
            ? this.scheduler.enqueueEvent(
                policy.scheduleId,
                eventKey,
                admissionDeadline,
              )
            : null);
        if (!saved) return null;
        const guarded =
          admission?.budgetGuarded ??
          (submit && canDispatch?.() !== false
            ? Boolean(admission?.checkBudgetBeforeHandoff)
            : undefined);
        if (guarded !== undefined)
          this.sqlite
            .prepare(`INSERT INTO work_dispatch_budget_guards VALUES (?, ?)
            ON CONFLICT(occurrence_id) DO UPDATE SET guarded = max(guarded, excluded.guarded)`)
            .run(saved.id, Number(guarded));
        if (automationOrigin) {
          const retained = this.occurrenceOrigin(saved.id);
          if (
            retained &&
            canonicalDigest(retained) !== canonicalDigest(automationOrigin)
          )
            throw new WorkError(
              "conflict",
              "This Work wake already has a different automation origin.",
            );
          this.sqlite
            .prepare(`INSERT INTO work_dispatch_origins
          VALUES (?, ?) ON CONFLICT(occurrence_id) DO NOTHING`)
            .run(
              saved.id,
              JSON.stringify(automationOriginSchema.parse(automationOrigin)),
            );
        }
        return saved.admissionDeadline === null &&
          admissionDeadline !== undefined
          ? (this.scheduler.retainEventAdmissionDeadline(
              saved.id,
              admissionDeadline,
            ) ?? null)
          : saved;
      })
      .immediate();
    const guarded = occurrence ? this.requiresBudgetHandoff(occurrence) : false;
    const authority = {
      ...admission,
      canDispatch: guarded ? canDispatch : undefined,
      closeUnsubmitted: guarded ? admission?.closeUnsubmitted : undefined,
    };
    if (
      submit &&
      guarded &&
      !authority.checkBudgetBeforeHandoff &&
      canDispatch?.() !== false
    )
      throw new WorkError(
        "automation_authority_required",
        "The Work wake requires a current project budget check.",
      );
    if (submit && (!occurrence || occurrence.state === "pending")) {
      if (!occurrence)
        throw new WorkError(
          "schedule_cancelled",
          "The work dispatch policy is disabled.",
        );
      await this.select(policy, occurrence, canDispatch, authority);
      occurrence = this.scheduler.event(policy.scheduleId, eventKey);
    } else if (occurrence?.state === "admitted") {
      await this.advanceOccurrence(policy, occurrence.id, true, authority);
    }
    if (!occurrence || occurrence.state === "pending") return null;
    const selected = this.db
      .select({ key: runs.key, state: runs.state, detail: runs.detail })
      .from(runs)
      .where(
        and(eq(runs.scope, this.scope), eq(runs.occurrenceId, occurrence.id)),
      )
      .all();
    const accepted = selected.some(
      ({ key, state }) =>
        this.options.work.hasAcceptedAdmission?.(key) ?? state === "settled",
    );
    const pendingBudgetHandoff =
      guarded &&
      selected.some(
        ({ key, state }) =>
          state === "active" &&
          this.options.work.hasAcceptedAdmission?.(key) !== true,
      );
    return {
      policyKey,
      operationId: invocationKey,
      occurrenceId: occurrence.id,
      state: occurrence.state,
      receipt: occurrence.receipt,
      admissionDeadline: occurrence.admissionDeadline,
      budgetGuarded: guarded,
      pendingBudgetHandoff,
      accepted,
      admissionExpired:
        selected.length > 0 &&
        selected.every(
          ({ state, detail }) =>
            state === "rejected" && detail === "admission_expired",
        ),
      pendingAdmission:
        occurrence.admissionDeadline !== null &&
        selected.some(({ state }) => state === "active") &&
        !accepted &&
        !selected.some(({ state }) => state === "settled"),
      active: selected.some(({ state }) => state === "active"),
    };
  }

  private requiresBudgetHandoff(occurrence: AutomationOccurrence) {
    if (!occurrence.eventKey?.startsWith(automationEventPrefix)) return false;
    const row = this.sqlite
      .prepare<[string], { guarded: number }>(
        "SELECT guarded FROM work_dispatch_budget_guards WHERE occurrence_id = ?",
      )
      .get(occurrence.id);
    // Retained wakes from earlier builds need their parent to classify them.
    return row?.guarded !== 0;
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
    canDispatch?: () => boolean,
    authority?: WorkWakeAdmission & { canDispatch?: () => boolean },
  ) {
    const key = policy.key;
    const routes = new Map(
      policy.spec.routes.map((route) => [route.workItemId, route]),
    );
    const candidates =
      canDispatch?.() === false ||
      this.expired(occurrence) ||
      this.active(key).length >= policy.spec.concurrency
        ? []
        : await this.options.workManager.prioritized([...routes.keys()]);
    if (authority?.checkBudgetBeforeHandoff && canDispatch?.() !== false)
      await authority.checkBudgetBeforeHandoff();
    const sourceAllowed =
      authority?.checkSourceBeforeHandoff && canDispatch?.() !== false
        ? await authority.checkSourceBeforeHandoff()
        : undefined;
    const selection = this.scheduler.deliver(occurrence.id, (current) => {
      if (current.target.kind !== "work" || current.target.reference !== key)
        throw new WorkError(
          "owner_receipt",
          "The occurrence belongs to a different dispatch policy.",
        );
      if (this.expired(current))
        return {
          state: "skipped",
          receipt: { selected: [], reason: "admission_expired" },
        };
      if (sourceAllowed === false || canDispatch?.() === false)
        return {
          state: "skipped",
          receipt: { selected: [], reason: "event_source_revoked" },
        };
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
      await this.advanceOccurrence(
        policy,
        occurrence.id,
        occurrence.eventKey?.startsWith(automationEventPrefix) === true,
        authority,
      );
    }
  }

  private async advanceOccurrence(
    policy: typeof policies.$inferSelect,
    occurrenceId: string,
    fromAutomation: boolean,
    authority?: WorkWakeAdmission & { canDispatch?: () => boolean },
  ) {
    const selected = this.active(policy.key).filter(
      (row) => row.occurrenceId === occurrenceId,
    );
    if (authority?.checkBudgetBeforeHandoff) {
      for (const row of selected)
        await this.advance(row, policy, fromAutomation, authority);
      return;
    }
    await Promise.all(
      selected.map((row) =>
        this.advance(row, policy, fromAutomation, authority),
      ),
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
    const decisions = this.sqlite
      .prepare<[string, string], { action: string; decisionId: string }>(
        "SELECT action, decision_id AS decisionId FROM work_dispatch_decisions WHERE scope = ? AND policy_key = ?",
      )
      .all(this.scope, policy.key);
    return {
      policy: policy.spec,
      schedule: this.scheduler.inspect(policy.scheduleId),
      ...(decisions.length && { policyDecisions: decisions }),
    };
  }

  private recordDecision(key: string, action: string, decision?: string) {
    if (decision)
      this.sqlite
        .prepare("INSERT INTO work_dispatch_decisions VALUES (?, ?, ?, ?)")
        .run(this.scope, key, action, decision);
  }

  private requireDirectAdministration() {
    if (this.options.policy)
      throw new WorkError(
        "policy_required",
        "Use authorized Work dispatch administration.",
      );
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
    fromAutomation = false,
    authority?: WorkWakeAdmission & { canDispatch?: () => boolean },
  ) {
    const work = this.options.work;
    let state: typeof row.state = "active";
    let detail: string | null = null;
    const occurrence = this.scheduler.scopedOccurrence(row.occurrenceId);
    const deadline = occurrence?.admissionDeadline ?? null;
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
      } else if (!view?.attempt.reference && authority?.closeUnsubmitted) {
        detail = authority.closeUnsubmitted;
        const closed = work.closeUnsubmittedAutomationHandoff
          ? await work.closeUnsubmittedAutomationHandoff(
              row.key,
              authority.closeUnsubmitted,
            )
          : work.stopUnsubmitted(row.key, detail);
        if (closed) state = "rejected";
      } else if (
        !view?.attempt.reference &&
        occurrence &&
        this.expired(occurrence)
      ) {
        detail = "admission_expired";
        if (
          await this.expire(
            row.key,
            deadline,
            view?.attempt.admissionState === "submitting",
          )
        ) {
          state = "rejected";
        }
      } else if (this.scheduler.inspect(policy.scheduleId)?.enabled) {
        // Only the parent can tell an older wake whether its deadline is absent.
        if (
          !view?.attempt.reference &&
          (!occurrence ||
            !this.requiresBudgetHandoff(occurrence) ||
            authority?.checkBudgetBeforeHandoff) &&
          (deadline !== null ||
            fromAutomation ||
            !occurrence?.eventKey?.startsWith(automationEventPrefix))
        ) {
          const origin = this.occurrenceOrigin(row.occurrenceId);
          if (
            deadline === null &&
            !origin &&
            !authority?.checkBudgetBeforeHandoff
          )
            await work.run(row.intent);
          else
            await work.run(row.intent, {
              deadline: deadline ?? undefined,
              now: this.now,
              automationOrigin: origin,
              ...(authority?.checkBudgetBeforeHandoff && {
                canDispatch: authority.canDispatch,
                checkBudgetBeforeHandoff: authority.checkBudgetBeforeHandoff,
              }),
            });
        }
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
      if (
        authority?.checkBudgetBeforeHandoff &&
        (detail === "authority_revoked" ||
          (error instanceof SentinelPolicyError &&
            error.decision?.automation_budget_threshold?.state === "reached" &&
            error.decision.reason === "automation_project_budget_reached"))
      )
        throw error;
      const denied =
        error instanceof SentinelPolicyError &&
        error.code === "policy_denied" &&
        [
          "deny_rule_matched",
          "no_matching_allow",
          "invalid_request_context",
        ].includes(error.decision?.reason ?? "");
      // A request that has started submission retains its slot until the owner settles it.
      if (detail === "admission_expired") {
        if (await this.expire(row.key, deadline, true)) state = "rejected";
      } else if (
        (denied || rejectionCodes.has(detail)) &&
        work.stopUnsubmitted(row.key, detail)
      )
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

  private expired(occurrence: AutomationOccurrence) {
    return (
      occurrence.admissionDeadline !== null &&
      this.now() >= occurrence.admissionDeadline
    );
  }

  private async expire(
    key: string,
    deadline: number | null,
    submissionUncertain: boolean,
  ) {
    if (deadline === null) return false;
    const work = this.options.work;
    try {
      if (work.expireAdmission)
        return await work.expireAdmission(key, { deadline, now: this.now });
      return (
        !submissionUncertain && work.stopUnsubmitted(key, "admission_expired")
      );
    } catch {
      // Keep the original attempt available for owner reconciliation.
      return false;
    }
  }
}
