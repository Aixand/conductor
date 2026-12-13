import { createHash, randomUUID } from "node:crypto";
import {
  type WorkManagerOwner,
  type WorkProgressReceipt,
  type WorkResultReceipt,
  workAssignmentSchema,
  workBlockerSchema,
  workCompletionReceipt,
  workContextSchema,
  workLifecycleSchema,
  workProgressReceipt,
  workResultReceipt,
  workReviewSchema,
} from "@conductor/manager-suite/work-manager";
import {
  canonicalDigest,
  installOperationFeed,
  openPrivateDatabase,
  operationKey,
  operationScope,
  readOperationFeed,
} from "@conductor/operations";
import { and, desc, eq, isNull, ne } from "drizzle-orm";
import { drizzle } from "drizzle-orm/better-sqlite3";
import {
  integer,
  primaryKey,
  sqliteTable,
  text,
} from "drizzle-orm/sqlite-core";
import type { z } from "zod";
import {
  completeWorkSchema,
  type ExecutionContext,
  escalateBlockerSchema,
  type RunWork,
  reviewWorkSchema,
  runWorkSchema,
  syncWorkProgressSchema,
  syncWorkSchema,
  WorkError,
  type WorkExecutionReference,
  type WorkExecutionResult,
  workProgressKeySchema,
} from "./contracts.js";
import {
  type ExecutionOwners,
  executionId,
  executionPrompt,
  executionRoute,
  isFinal,
  reflectLifecycle,
  routeId,
} from "./executions.js";

export * from "./contracts.js";
export { WorkDispatcher, workDispatchSchema } from "./dispatch.js";
export type { ExecutionOwners } from "./executions.js";

const attempts = sqliteTable("work_attempts", {
  id: text().primaryKey(),
  scope: text().notNull(),
  key: text("request_key").notNull(),
  digest: text().notNull(),
  route: text("work_route").notNull(),
  runner: text("runner_route").notNull(), // Execution route, including other owners on newer attempts.
  workflowKey: text("workflow_key").notNull(), // Stable key sent to the selected execution owner.
  workspaceId: text("workspace_id").notNull(),
  workItemId: text("work_item_id").notNull(),
  version: integer("item_version").notNull(),
  intent: text({ mode: "json" }).$type<RunWork>().notNull(),
  context: text({ mode: "json" }).$type<ExecutionContext>().notNull(),
  reference: text({ mode: "json" }).$type<WorkExecutionReference>(),
  admissionState: text("admission_state", {
    enum: ["reserved", "submitting", "rejected"],
  }).notNull(),
  admissionError: text("admission_error", { mode: "json" }).$type<{
    code: string;
    message: string;
  }>(),
});
type WorkAttempt = typeof attempts.$inferSelect;
type WritebackIssue = {
  state: "conflict" | "denied" | "unavailable" | "error";
  code: string;
  message: string;
  expectedVersion: number;
};
const outcomes = sqliteTable("work_outcomes", {
  attemptId: text("attempt_id").primaryKey(),
  result: text({ mode: "json" }).$type<WorkExecutionResult>().notNull(),
  receipt: text({ mode: "json" }).$type<WorkResultReceipt>(),
  issue: text({ mode: "json" }).$type<WritebackIssue>(),
});
type WorkOutcome = typeof outcomes.$inferSelect;
const progressReports = sqliteTable(
  "work_progress_reports",
  {
    attemptId: text("attempt_id").notNull(),
    key: text("request_key").notNull(),
    percent: integer().notNull(),
    receipt: text({ mode: "json" }).$type<WorkProgressReceipt>(),
    issue: text({ mode: "json" }).$type<WritebackIssue>(),
  },
  (table) => [primaryKey({ columns: [table.attemptId, table.key] })],
);
const admissionStops = sqliteTable(
  "work_admission_stops",
  {
    scope: text().notNull(),
    key: text("request_key").notNull(),
    reason: text().notNull(),
  },
  (table) => [primaryKey({ columns: [table.scope, table.key] })],
);
const lifecycleControls = sqliteTable(
  "work_lifecycle_controls",
  {
    attemptId: text("attempt_id").notNull(),
    version: integer("transition_version").notNull(),
    action: text({ enum: ["pause", "cancel"] }).notNull(),
    state: text({
      enum: ["pending", "recorded", "denied", "unsupported"],
    }).notNull(),
    receipt: text({ mode: "json" }).$type<unknown>(),
  },
  (table) => [
    primaryKey({ columns: [table.attemptId, table.version, table.action] }),
  ],
);

const escalations = sqliteTable("work_blocker_escalations", {
  key: text("request_key").primaryKey(),
  scope: text().notNull(),
  workRoute: text("work_route").notNull(),
  supervisorRoute: text("supervisor_route").notNull(),
  digest: text().notNull(),
  monitorId: text("monitor_id"),
  workItemId: text("work_item_id"),
  blockerId: text("blocker_id"),
  blockerVersion: integer("blocker_version"),
});

function migrateAttempts(sqlite: ReturnType<typeof openPrivateDatabase>) {
  sqlite
    .transaction(() => {
      const version = sqlite.pragma("user_version", { simple: true });
      if ([1, 2, 3, 4, 5].includes(Number(version))) return;
      if (version !== 0) throw new Error("Unsupported work journal version.");
      const upgrade = sqlite
        .prepare(
          "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'work_attempts'",
        )
        .get();
      const oldOutcomes = sqlite
        .prepare(
          "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'work_outcomes'",
        )
        .get();
      if (oldOutcomes)
        sqlite.exec("ALTER TABLE work_outcomes RENAME TO work_outcomes_v0");
      if (upgrade)
        sqlite.exec("ALTER TABLE work_attempts RENAME TO work_attempts_v0");
      sqlite.exec(`CREATE TABLE work_attempts (
      id TEXT PRIMARY KEY NOT NULL, scope TEXT NOT NULL, request_key TEXT NOT NULL,
      digest TEXT NOT NULL, work_route TEXT NOT NULL, runner_route TEXT NOT NULL, workflow_key TEXT NOT NULL,
      workspace_id TEXT NOT NULL, work_item_id TEXT NOT NULL, item_version INTEGER NOT NULL,
      intent TEXT NOT NULL, context TEXT NOT NULL, reference TEXT, admission_state TEXT NOT NULL,
      admission_error TEXT, UNIQUE(scope, request_key)
    );
    CREATE UNIQUE INDEX work_active_version
      ON work_attempts(scope, workspace_id, work_item_id, item_version)
      WHERE admission_state <> 'rejected';
    CREATE TABLE work_outcomes (
      attempt_id TEXT PRIMARY KEY NOT NULL REFERENCES work_attempts(id),
      result TEXT NOT NULL, receipt TEXT, issue TEXT
    )`);
      if (upgrade) {
        // The previous schema could not establish whether submission had started.
        sqlite.exec(`INSERT INTO work_attempts (
        id, scope, request_key, digest, work_route, runner_route, workflow_key, workspace_id,
        work_item_id, item_version, intent, context, reference, admission_state
      )
      SELECT id, scope, request_key, digest, work_route, runner_route, workflow_key, workspace_id,
        work_item_id, item_version, intent, context, reference, 'submitting' FROM work_attempts_v0`);
      }
      if (oldOutcomes)
        sqlite.exec(`INSERT INTO work_outcomes (attempt_id, result, receipt, issue)
        SELECT attempt_id, result, receipt, issue FROM work_outcomes_v0;
        DROP TABLE work_outcomes_v0`);
      if (upgrade) sqlite.exec("DROP TABLE work_attempts_v0");
      sqlite.pragma("user_version = 1");
    })
    .immediate();
}

function migrate(sqlite: ReturnType<typeof openPrivateDatabase>) {
  sqlite
    .transaction(() => {
      migrateAttempts(sqlite);
      const version = sqlite.pragma("user_version", { simple: true });
      if (version === 1) {
        sqlite.exec(`CREATE TABLE work_progress_reports (
          attempt_id TEXT NOT NULL REFERENCES work_attempts(id),
          request_key TEXT NOT NULL, percent INTEGER NOT NULL,
          receipt TEXT, issue TEXT, PRIMARY KEY (attempt_id, request_key)
        )`);
      }
      if (version === 1 || version === 2) {
        sqlite.exec(`CREATE TABLE work_admission_stops (
          scope TEXT NOT NULL, request_key TEXT NOT NULL, reason TEXT NOT NULL,
          PRIMARY KEY (scope, request_key)
        )`);
      }
      if (version === 1 || version === 2 || version === 3) {
        sqlite.exec(`CREATE TABLE work_lifecycle_controls (
          attempt_id TEXT NOT NULL REFERENCES work_attempts(id),
          transition_version INTEGER NOT NULL, action TEXT NOT NULL, state TEXT NOT NULL,
          receipt TEXT, PRIMARY KEY (attempt_id, transition_version, action)
        )`);
      }
      if (version !== 5) {
        sqlite.exec(`CREATE TABLE work_blocker_escalations (
          request_key TEXT PRIMARY KEY NOT NULL, scope TEXT NOT NULL,
          work_route TEXT NOT NULL, supervisor_route TEXT NOT NULL,
          digest TEXT NOT NULL, monitor_id TEXT
        )`);
        sqlite.pragma("user_version = 5");
      }
      const columns = sqlite.pragma(
        "table_info('work_blocker_escalations')",
      ) as { name: string }[];
      if (!columns.some(({ name }) => name === "work_item_id"))
        sqlite.exec(`ALTER TABLE work_blocker_escalations ADD COLUMN work_item_id TEXT;
          ALTER TABLE work_blocker_escalations ADD COLUMN blocker_id TEXT;
          ALTER TABLE work_blocker_escalations ADD COLUMN blocker_version INTEGER;`);
    })
    .immediate();
}

function writeback(outcome: WorkOutcome | undefined) {
  if (!outcome) return null;
  if (outcome.receipt)
    return { state: "recorded" as const, receipt: outcome.receipt };
  if (outcome.result.state !== "completed")
    return { state: "review_required" as const };
  return outcome.issue ?? { state: "pending" as const };
}

function writebackIssue(
  error: unknown,
  expectedVersion: number,
): WritebackIssue {
  const code =
    error instanceof Error && "code" in error && typeof error.code === "string"
      ? error.code
      : "work_result_error";
  const message =
    error instanceof Error ? error.message : "Result writeback failed.";
  switch (code) {
    case "VERSION_CONFLICT":
    case "DEFINITION_REVISION_MISMATCH":
    case "IDEMPOTENCY_CONFLICT":
      return { state: "conflict", code, message, expectedVersion };
    case "ACCESS_DENIED":
    case "ACTOR_INACTIVE":
    case "RESOURCE_ARCHIVED":
    case "WORKSPACE_ARCHIVED":
    case "owner_changed":
      return { state: "denied", code, message, expectedVersion };
    case "work_manager_unavailable":
    case "SERVICE_UNAVAILABLE":
    case "PERSISTENCE_ERROR":
      return { state: "unavailable", code, message, expectedVersion };
    default:
      return { state: "error", code, message, expectedVersion };
  }
}

function digest(value: unknown) {
  return createHash("sha256")
    .update(
      JSON.stringify(value, (_key, entry) =>
        entry && typeof entry === "object" && !Array.isArray(entry)
          ? Object.fromEntries(
              Object.entries(entry).sort(([a], [b]) =>
                a < b ? -1 : a > b ? 1 : 0,
              ),
            )
          : entry,
      ),
    )
    .digest("hex");
}

/** Trusted hosts bind Work Manager and the execution owner before accepting requests. */
export class WorkService {
  private readonly scope: string;
  private readonly sqlite;
  private readonly db;

  constructor(
    private readonly options: ExecutionOwners & {
      directory: string;
      scope: string;
      workManager: WorkManagerOwner;
      lifecyclePolicy?: { pause?: boolean; cancel?: boolean };
    },
  ) {
    this.scope = operationScope.parse(options.scope);
    this.sqlite = openPrivateDatabase(options.directory, "work.sqlite3");
    try {
      this.sqlite.pragma("busy_timeout = 5000");
      this.sqlite.pragma("journal_mode = WAL");
      this.sqlite.pragma("synchronous = FULL");
      this.sqlite.pragma("foreign_keys = ON");
      migrate(this.sqlite);
      this.sqlite
        .transaction(() => {
          const work = (field: string) =>
            `(SELECT a.${field} FROM work_attempts a WHERE a.id = NEW.attempt_id)`;
          const evidence = (
            column: (field: string) => string,
            state: string,
            detail: string,
            extra = "",
          ) =>
            `json_object('id', ${column("id")}, 'key', ${column("request_key")},
            'workItemId', ${column("work_item_id")}, 'version', ${column("item_version")},
            'workspaceId', ${column("workspace_id")}, 'route', ${column("runner_route")},
            'admission', ${column("admission_state")}, 'reference', json(${column("reference")}),
            'definition', json_extract(${column("intent")}, '$.target.reference'),
            'assignmentId', json_extract(${column("intent")}, '$.assignment.id'),
            'state', ${state}, 'detail', ${detail}${extra})`;
          installOperationFeed(this.sqlite, "work_attempts", {
            scope: "NEW.scope",
            route: "NEW.work_route",
            kind: "'work'",
            key: "NEW.request_key",
            evidence: evidence(
              (field) => `NEW.${field}`,
              "NULL",
              "json_extract(NEW.admission_error, '$.code')",
            ),
          });
          installOperationFeed(this.sqlite, "work_outcomes", {
            scope: work("scope"),
            route: work("work_route"),
            kind: "'work'",
            key: work("request_key"),
            evidence: evidence(
              work,
              "json_extract(NEW.result, '$.state')",
              "json_extract(NEW.issue, '$.code')",
              ", 'workResultId', json_extract(NEW.receipt, '$.resultId')",
            ),
          });
          installOperationFeed(this.sqlite, "work_lifecycle_controls", {
            scope: work("scope"),
            route: work("work_route"),
            kind: "'work'",
            key: work("request_key"),
            evidence: evidence(
              work,
              "NULL",
              "NULL",
              ", 'controlState', NEW.state, 'controlVersion', NEW.transition_version, 'controlAction', NEW.action",
            ),
          });
          installOperationFeed(this.sqlite, "work_blocker_escalations", {
            scope: "NEW.scope",
            route: "NEW.work_route",
            kind: "'work-escalation'",
            key: "NEW.request_key",
            evidence: `json_object('kind', 'escalation', 'key', NEW.request_key,
              'workItemId', NEW.work_item_id, 'blockerId', NEW.blocker_id,
              'blockerVersion', NEW.blocker_version, 'monitorId', NEW.monitor_id,
              'supervisorRoute', NEW.supervisor_route)`,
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
    return `work:${canonicalDigest([this.scope, this.options.workManager.route])}`;
  }

  get operationOwnerRoutes() {
    return {
      agent: this.options.agent?.id,
      supervisor: this.options.supervisor?.id,
    };
  }

  operationChanges(after: number, limit: number) {
    return readOperationFeed(
      this.sqlite,
      { scope: this.scope, id: this.options.workManager.route },
      after,
      limit,
    );
  }

  operationEscalation(key: string) {
    return this.db
      .select({
        key: escalations.key,
        workItemId: escalations.workItemId,
        blockerId: escalations.blockerId,
        blockerVersion: escalations.blockerVersion,
        monitorId: escalations.monitorId,
        supervisorRoute: escalations.supervisorRoute,
      })
      .from(escalations)
      .where(
        and(
          eq(escalations.scope, this.scope),
          eq(escalations.workRoute, this.options.workManager.route),
          eq(escalations.key, key),
        ),
      )
      .get();
  }

  operationReceipts(key: string, limit = 16) {
    const attempt = this.lookup(key);
    if (!attempt || attempt.route !== this.options.workManager.route)
      return null;
    return {
      writeback: writeback(this.outcome(attempt.id)),
      controls: this.db
        .select()
        .from(lifecycleControls)
        .where(eq(lifecycleControls.attemptId, attempt.id))
        .orderBy(desc(lifecycleControls.version), lifecycleControls.action)
        .limit(limit)
        .all(),
    };
  }

  executionBinding(target: RunWork["target"]) {
    if (target.kind === "workflow" && target.reference.scope !== this.scope)
      throw new WorkError(
        "scope",
        "The workflow definition is outside this work scope.",
      );
    return operationKey.parse(routeId(this.options, target));
  }

  stopUnsubmitted(key: string, reason: string) {
    const requestKey = operationKey.parse(key);
    return this.sqlite
      .transaction(() => {
        const attempt = this.lookup(requestKey);
        if (attempt?.admissionState === "submitting") return false;
        if (attempt?.admissionState === "reserved") {
          this.db
            .update(attempts)
            .set({
              admissionState: "rejected",
              admissionError: { code: "admission_rejected", message: reason },
            })
            .where(eq(attempts.id, attempt.id))
            .run();
        }
        this.db
          .insert(admissionStops)
          .values({
            scope: this.scope,
            key: requestKey,
            reason,
          })
          .onConflictDoNothing()
          .run();
        return true;
      })
      .immediate();
  }

  private checkAdmissionStop(key: string) {
    const stopped = this.db
      .select()
      .from(admissionStops)
      .where(
        and(eq(admissionStops.scope, this.scope), eq(admissionStops.key, key)),
      )
      .get();
    if (stopped) throw new WorkError("admission_rejected", stopped.reason);
  }

  async run(input: z.input<typeof runWorkSchema>) {
    const intent = runWorkSchema.parse(input);
    this.checkAdmissionStop(intent.key);
    const target = intent.target;
    if (
      intent.workspaceId !== this.options.workManager.workspaceId ||
      (target.kind === "workflow" && target.reference.scope !== this.scope)
    )
      throw new WorkError(
        "scope",
        "The work item or execution target is outside this execution scope.",
      );
    if (target.kind !== "workflow" && !intent.assignment)
      throw new WorkError(
        "assignment_scope",
        "Agent and supervisor launches require a work assignment.",
      );
    const ownerRoute = operationKey.parse(routeId(this.options, target));
    const sameIntent = digest(intent);
    const attempt =
      this.lookup(intent.key) ??
      this.reserve(intent, await this.capture(intent), sameIntent, ownerRoute);
    if (attempt.digest !== sameIntent)
      throw new WorkError(
        "conflict",
        "The request key already identifies a different work execution.",
      );
    this.requireRoute(attempt, ownerRoute);
    if (attempt.reference) return attempt;
    if (attempt.admissionError)
      throw new WorkError(
        attempt.admissionError.code,
        attempt.admissionError.message,
      );
    const execution = executionRoute(this.options, attempt);
    if (attempt.admissionState === "submitting") {
      const existing = await execution.lookup();
      if (existing.reference) return this.bind(attempt, existing.reference);
      if (isFinal(existing.result)) return attempt;
    }

    try {
      await this.capture(intent);
    } catch (error) {
      if (
        error instanceof WorkError &&
        [
          "not_actionable",
          "version_conflict",
          "assignment_conflict",
          "assignment_scope",
        ].includes(error.code)
      ) {
        this.db
          .update(attempts)
          .set({
            admissionState: "rejected",
            admissionError: { code: error.code, message: error.message },
          })
          .where(
            and(
              eq(attempts.id, attempt.id),
              eq(attempts.admissionState, "reserved"),
            ),
          )
          .run();
      }
      throw error;
    }
    const admitted = this.db
      .update(attempts)
      .set({ admissionState: "submitting" })
      .where(
        and(
          eq(attempts.id, attempt.id),
          ne(attempts.admissionState, "rejected"),
        ),
      )
      .returning()
      .get();
    if (!admitted)
      throw new WorkError(
        "admission_rejected",
        "Another check rejected this execution attempt.",
      );
    if (admitted.reference) return admitted;
    const reference = await execution.submit();
    return reference ? this.bind(attempt, reference) : admitted;
  }

  async inspect(key: string) {
    const attempt = this.lookup(operationKey.parse(key));
    if (!attempt) return null;
    this.requireRoute(attempt, routeId(this.options, attempt.intent.target));
    if (attempt.admissionState !== "submitting")
      return { attempt, state: null, result: null, writeback: null };
    const retained = this.outcome(attempt.id);
    if (retained)
      return {
        attempt,
        state: retained.result.state,
        result: retained.result,
        writeback: writeback(retained),
      };
    const execution = executionRoute(this.options, attempt);
    const observation = await execution.lookup();
    const bound = observation.reference
      ? this.bind(attempt, observation.reference)
      : attempt;
    const { result, state } = await execution.observe(observation);
    const identity = bound.reference
      ? executionId(bound.reference)
      : bound.workflowKey;
    if (result && result.id !== identity)
      throw new WorkError(
        "owner_receipt",
        "The result belongs to a different work execution.",
      );
    if (isFinal(result)) {
      this.db
        .insert(outcomes)
        .values({ attemptId: bound.id, result })
        .onConflictDoNothing({ target: outcomes.attemptId })
        .run();
      const saved = this.outcome(bound.id);
      return {
        attempt: bound,
        state: saved?.result.state ?? result.state,
        result: saved?.result ?? result,
        writeback: writeback(saved),
      };
    }
    return {
      attempt: bound,
      state: state ?? (bound.reference ? "uncertain" : null),
      result,
      writeback: null,
    };
  }

  async syncLifecycle(key: string) {
    const attempt = this.lookup(operationKey.parse(key));
    if (!attempt) return null;
    this.requireRoute(attempt, routeId(this.options, attempt.intent.target));
    const read = async () => {
      const lifecycle = workLifecycleSchema.parse(
        await this.options.workManager.lifecycle(attempt.workItemId),
      );
      if (
        lifecycle.workspaceId !== attempt.workspaceId ||
        lifecycle.workItemId !== attempt.workItemId
      )
        throw new WorkError(
          "owner_receipt",
          "Work Manager returned another item's lifecycle.",
        );
      return lifecycle;
    };
    const observed = await read();
    const action =
      observed.state === "paused"
        ? "pause"
        : observed.state === "cancelled"
          ? "cancel"
          : null;
    if (!action || !observed.transitionVersion)
      return { lifecycle: observed, action, control: null };
    const transitionVersion = observed.transitionVersion;
    const identity = and(
      eq(lifecycleControls.attemptId, attempt.id),
      eq(lifecycleControls.version, transitionVersion),
      eq(lifecycleControls.action, action),
    );
    const previous = this.db
      .select()
      .from(lifecycleControls)
      .where(identity)
      .get();
    if (previous && previous.state !== "pending")
      return { lifecycle: observed, action, control: previous };
    if (!this.options.lifecyclePolicy?.[action])
      return { lifecycle: observed, action, control: previous ?? null };
    const view = await this.inspect(key);
    if (!view?.attempt.reference || (isFinal(view.result) && !previous))
      return { lifecycle: observed, action, control: previous ?? null };
    const latest = await read();
    if (
      latest.state !== observed.state ||
      latest.transitionVersion !== transitionVersion
    )
      throw new WorkError(
        "version_conflict",
        "The Work Manager lifecycle changed during reconciliation.",
      );

    this.db
      .insert(lifecycleControls)
      .values({
        attemptId: attempt.id,
        version: transitionVersion,
        action,
        state: "pending",
      })
      .onConflictDoNothing()
      .run();
    const operationId = `work-lifecycle:${attempt.id}:${transitionVersion}:${action}`;
    let result: Awaited<ReturnType<typeof reflectLifecycle>>;
    try {
      result = await reflectLifecycle(
        this.options,
        view.attempt.reference,
        action,
        operationId,
      );
    } catch (error) {
      result = {
        state: "pending",
        receipt: {
          code:
            error instanceof Error && "code" in error
              ? error.code
              : "execution_control_error",
        },
      };
    }
    this.db
      .update(lifecycleControls)
      .set(result)
      .where(and(identity, eq(lifecycleControls.state, "pending")))
      .run();
    return {
      lifecycle: latest,
      action,
      control: this.db.select().from(lifecycleControls).where(identity).get(),
    };
  }

  async review(input: z.input<typeof reviewWorkSchema>) {
    const { key, ...page } = reviewWorkSchema.parse(input);
    const execution = await this.inspect(key);
    if (!execution) return null;
    const { attempt } = execution;
    const outcome = workReviewSchema.parse(
      await this.options.workManager.review(attempt.workItemId, page),
    );
    if (
      outcome.work_item.workspace_id !== attempt.workspaceId ||
      outcome.work_item.id !== attempt.workItemId
    )
      throw new WorkError(
        "owner_receipt",
        "Work Manager returned another item's review.",
      );
    return { execution, outcome };
  }

  async complete(input: z.input<typeof completeWorkSchema>) {
    const { key, decisionKey, expectedVersion, acceptanceId, reason } =
      completeWorkSchema.parse(input);
    const view = await this.inspect(key);
    if (!view) return null;
    if (view.writeback?.state !== "recorded")
      throw new WorkError(
        "result_required",
        "Record the execution result before confirming completion.",
      );
    const { attempt } = view;
    const operationId = `work-complete:${createHash("sha256")
      .update(JSON.stringify([attempt.id, decisionKey]))
      .digest("hex")}`;
    const receipt = workCompletionReceipt.parse(
      await this.options.workManager.complete({
        workItemId: attempt.workItemId,
        expectedVersion,
        acceptanceId,
        operationId,
        reason,
        definitionRevision: attempt.context.definitionRevision,
        resultId: view.writeback.receipt.resultId,
      }),
    );
    if (
      receipt.workspaceId !== attempt.workspaceId ||
      receipt.workItemId !== attempt.workItemId ||
      receipt.acceptanceId !== acceptanceId ||
      receipt.operationId !== operationId
    )
      throw new WorkError(
        "owner_receipt",
        "Work Manager returned another completion decision.",
      );
    return receipt;
  }

  async escalateBlocker(raw: z.input<typeof escalateBlockerSchema>) {
    const input = escalateBlockerSchema.parse(raw);
    const owner = this.options.supervisor;
    if (!owner?.service.createWorkEscalation)
      throw new WorkError(
        "owner_unconfigured",
        "No scoped Supervisor owner supports work escalation.",
      );
    const workspaceId = this.options.workManager.workspaceId;
    const workRoute = this.options.workManager.route;
    const requestKey = `work-blocker:${digest([this.scope, workRoute, input.blockerId, input.blockerVersion])}`;
    const identity = and(
      eq(escalations.scope, this.scope),
      eq(escalations.key, requestKey),
    );
    const lookup = () =>
      this.db.select().from(escalations).where(identity).get();
    const readBlocker = async () => {
      const blocker = workBlockerSchema.parse(
        await this.options.workManager.blocker(input.blockerId),
      );
      if (
        blocker.workspaceId !== workspaceId ||
        blocker.workItemId !== input.workItemId ||
        blocker.id !== input.blockerId
      )
        throw new WorkError(
          "scope",
          "The blocker belongs to another work item.",
        );
      if (!blocker.active || blocker.version !== input.blockerVersion)
        throw new WorkError(
          "version_conflict",
          "The Work Manager blocker was changed or resolved.",
        );
      return blocker;
    };
    const fingerprint = digest(input);
    let retained = lookup();
    if (!retained) {
      await readBlocker();
      await this.captureAssignment({ ...input, workspaceId });
      this.db
        .insert(escalations)
        .values({
          key: requestKey,
          scope: this.scope,
          workRoute,
          supervisorRoute: owner.id,
          digest: fingerprint,
          workItemId: input.workItemId,
          blockerId: input.blockerId,
          blockerVersion: input.blockerVersion,
        })
        .onConflictDoNothing()
        .run();
      retained = lookup();
    }
    if (
      retained?.workRoute !== workRoute ||
      retained.supervisorRoute !== owner.id
    )
      throw new WorkError(
        "owner_changed",
        "The blocker event belongs to a different supervisor route.",
      );
    if (retained.digest !== fingerprint)
      throw new WorkError(
        "conflict",
        "The blocker event already identifies a different escalation.",
      );
    if (!retained.workItemId)
      this.db
        .update(escalations)
        .set({
          workItemId: input.workItemId,
          blockerId: input.blockerId,
          blockerVersion: input.blockerVersion,
        })
        .where(and(identity, isNull(escalations.workItemId)))
        .run();
    const receipt = {
      key: requestKey,
      blockerId: input.blockerId,
      blockerVersion: input.blockerVersion,
    };
    if (retained.monitorId)
      return { ...receipt, monitorId: retained.monitorId };
    let monitor = owner.service.lookup(requestKey)?.monitor;
    if (!monitor) {
      await this.captureAssignment({ ...input, workspaceId });
      const blocker = await readBlocker();
      ({ monitor } = await owner.service.createWorkEscalation(
        {
          key: requestKey,
          mandate: input.target.mandate,
        },
        blocker,
      ));
    }
    if (monitor.key !== requestKey)
      throw new WorkError(
        "owner_receipt",
        "Supervision returned a different escalation.",
      );
    this.db
      .update(escalations)
      .set({ monitorId: monitor.id })
      .where(and(identity, isNull(escalations.monitorId)))
      .run();
    if (lookup()?.monitorId !== monitor.id)
      throw new WorkError(
        "owner_receipt",
        "The blocker event already retains another monitor.",
      );
    return { ...receipt, monitorId: monitor.id };
  }

  async sync(input: z.input<typeof syncWorkSchema>) {
    const { key, expectedVersion } = syncWorkSchema.parse(input);
    const view = await this.inspect(key);
    if (view?.state !== "completed" || view.writeback?.state === "recorded")
      return view;
    const { attempt, result } = view;
    if (!result)
      throw new WorkError(
        "owner_receipt",
        "The execution owner did not return a completed result.",
      );
    const version = expectedVersion ?? attempt.version;
    const owner = this.options.workManager;
    let receipt: WorkResultReceipt;
    try {
      receipt = workResultReceipt.parse(
        await owner.recordResult({
          attemptId: attempt.id,
          workItemId: attempt.workItemId,
          definitionRevision: attempt.context.definitionRevision,
          expectedVersion: version,
          executionKind: attempt.intent.target.kind,
          executionId: result.id,
        }),
      );
      if (
        receipt.workItemId !== attempt.workItemId ||
        receipt.workspaceId !== attempt.workspaceId ||
        receipt.actorId !== attempt.context.actorId ||
        receipt.definitionRevision !== attempt.context.definitionRevision
      )
        throw new WorkError(
          "owner_receipt",
          "Work Manager returned a different result identity.",
        );
    } catch (error) {
      this.db
        .update(outcomes)
        .set({ issue: writebackIssue(error, version) })
        .where(
          and(eq(outcomes.attemptId, attempt.id), isNull(outcomes.receipt)),
        )
        .run();
      return this.inspect(key);
    }
    this.db
      .update(outcomes)
      .set({ receipt, issue: null })
      .where(and(eq(outcomes.attemptId, attempt.id), isNull(outcomes.receipt)))
      .run();
    const saved = this.outcome(attempt.id);
    if (saved?.receipt?.resultId !== receipt.resultId)
      throw new WorkError(
        "owner_receipt",
        "The attempt already retains another Work Manager result.",
      );
    return this.inspect(key);
  }

  inspectProgress(input: z.input<typeof workProgressKeySchema>) {
    const { key, reportKey } = workProgressKeySchema.parse(input);
    const attempt = this.lookup(key);
    if (!attempt) return null;
    this.requireRoute(attempt, routeId(this.options, attempt.intent.target));
    const row = this.db
      .select()
      .from(progressReports)
      .where(
        and(
          eq(progressReports.attemptId, attempt.id),
          eq(progressReports.key, reportKey),
        ),
      )
      .get();
    if (!row) return null;
    return {
      key,
      reportKey,
      percent: row.percent,
      writeback: row.receipt
        ? { state: "recorded" as const, receipt: row.receipt }
        : (row.issue ?? { state: "pending" as const }),
    };
  }

  async syncProgress(input: z.input<typeof syncWorkProgressSchema>) {
    const { key, reportKey, expectedVersion, percent } =
      syncWorkProgressSchema.parse(input);
    const view = await this.inspect(key);
    if (!view) return null;
    if (view.writeback?.state !== "recorded")
      throw new WorkError(
        "result_required",
        "Record the execution result before reviewing and reporting progress.",
      );
    const { attempt } = view;
    const progressKey = and(
      eq(progressReports.attemptId, attempt.id),
      eq(progressReports.key, reportKey),
    );
    this.db
      .insert(progressReports)
      .values({ attemptId: attempt.id, key: reportKey, percent })
      .onConflictDoNothing()
      .run();
    const retained = this.inspectProgress({ key, reportKey });
    if (retained?.percent !== percent)
      throw new WorkError(
        "conflict",
        "This report key already identifies another progress decision.",
      );
    if (retained.writeback.state === "recorded") return retained;
    const operationId = `work-progress:${createHash("sha256")
      .update(JSON.stringify([attempt.id, reportKey]))
      .digest("hex")}`;
    try {
      const receipt = workProgressReceipt.parse(
        await this.options.workManager.reportProgress({
          operationId,
          workItemId: attempt.workItemId,
          percent,
          expectedVersion,
          definitionRevision: attempt.context.definitionRevision,
          resultId: view.writeback.receipt.resultId,
        }),
      );
      if (
        receipt.workspaceId !== attempt.workspaceId ||
        receipt.actorId !== attempt.context.actorId ||
        receipt.workItemId !== attempt.workItemId ||
        receipt.operationId !== operationId ||
        receipt.percent !== percent
      )
        throw new WorkError(
          "owner_receipt",
          "Work Manager returned a different progress identity.",
        );
      this.db
        .update(progressReports)
        .set({ receipt, issue: null })
        .where(and(progressKey, isNull(progressReports.receipt)))
        .run();
    } catch (error) {
      this.db
        .update(progressReports)
        .set({ issue: writebackIssue(error, expectedVersion) })
        .where(and(progressKey, isNull(progressReports.receipt)))
        .run();
    }
    return this.inspectProgress({ key, reportKey });
  }

  private outcome(attemptId: string) {
    return this.db
      .select()
      .from(outcomes)
      .where(eq(outcomes.attemptId, attemptId))
      .get();
  }

  private lookup(key: string) {
    return this.db
      .select()
      .from(attempts)
      .where(and(eq(attempts.scope, this.scope), eq(attempts.key, key)))
      .get();
  }

  private async capture(intent: RunWork): Promise<ExecutionContext> {
    const owner = this.options.workManager;
    const assignment = await this.captureAssignment(intent);
    const context = workContextSchema.parse(
      await owner.capture(intent.workItemId),
    );
    if (
      context.workItemId !== intent.workItemId ||
      context.workspaceId !== intent.workspaceId ||
      context.actorId !== owner.actorId
    )
      throw new WorkError(
        "owner_receipt",
        "Work Manager returned a different context identity.",
      );
    if (context.version !== intent.expectedVersion)
      throw new WorkError(
        "version_conflict",
        "The work item version changed before execution.",
      );
    if (!context.readiness.ready || !context.actionable)
      throw new WorkError(
        "not_actionable",
        "Work Manager does not consider the item actionable.",
      );
    return assignment ? { ...context, assignment } : context;
  }

  private async captureAssignment(
    intent: Pick<
      RunWork,
      "assignment" | "target" | "workspaceId" | "workItemId"
    >,
  ) {
    if (!intent.assignment) return undefined;
    const assignment = workAssignmentSchema.parse(
      await this.options.workManager.assignment(intent.assignment.id),
    );
    if (
      assignment.id !== intent.assignment.id ||
      assignment.workspaceId !== intent.workspaceId ||
      assignment.workItemId !== intent.workItemId ||
      !assignment.active ||
      !["assignee", "owner"].includes(assignment.role) ||
      (intent.target.kind !== "workflow" &&
        intent.target.actorId !== assignment.actorId)
    )
      throw new WorkError(
        "assignment_scope",
        "The assignment is ineligible for this work item.",
      );
    if (assignment.version !== intent.assignment.expectedVersion)
      throw new WorkError(
        "assignment_conflict",
        "The assignment changed before execution.",
      );
    if (
      intent.target.kind === "supervisor" &&
      intent.target.mandate.workAssignments?.some(
        (grant) =>
          grant.workspaceId !== assignment.workspaceId ||
          grant.workItemId !== assignment.workItemId ||
          grant.assignmentId !== assignment.id ||
          grant.owner !== this.options.workManager.route,
      )
    )
      throw new WorkError(
        "assignment_scope",
        "Supervision can only receive authority for this work assignment.",
      );
    return assignment;
  }

  private reserve(
    intent: RunWork,
    context: ExecutionContext,
    intentDigest: string,
    ownerRoute: string,
  ): WorkAttempt {
    executionPrompt(intent, context);
    return this.sqlite
      .transaction(() => {
        this.checkAdmissionStop(intent.key);
        const existing = this.lookup(intent.key);
        if (existing) return existing;
        const occupied = this.db
          .select({ id: attempts.id })
          .from(attempts)
          .where(
            and(
              eq(attempts.scope, this.scope),
              eq(attempts.workspaceId, context.workspaceId),
              eq(attempts.workItemId, context.workItemId),
              eq(attempts.version, context.version),
              ne(attempts.admissionState, "rejected"),
            ),
          )
          .get();
        if (occupied)
          throw new WorkError(
            "already_reserved",
            "This work item version already has an execution attempt.",
          );
        const id = randomUUID();
        const attempt = {
          id,
          key: intent.key,
          scope: this.scope,
          digest: intentDigest,
          route: this.options.workManager.route,
          runner: ownerRoute,
          workflowKey: `work:${id}`,
          workspaceId: context.workspaceId,
          workItemId: context.workItemId,
          version: context.version,
          reference: null,
          admissionState: "reserved" as const,
          admissionError: null,
          intent,
          context,
        };
        this.db.insert(attempts).values(attempt).run();
        return attempt;
      })
      .immediate();
  }

  private requireRoute(attempt: WorkAttempt, ownerRoute: string) {
    if (
      attempt.route !== this.options.workManager.route ||
      attempt.runner !== ownerRoute
    )
      throw new WorkError(
        "owner_changed",
        "The saved work execution belongs to another owner route.",
      );
  }

  private bind(attempt: WorkAttempt, reference: WorkExecutionReference) {
    if (
      reference.key !== attempt.workflowKey ||
      reference.route !== attempt.runner ||
      !executionId(reference)
    )
      throw new WorkError(
        "owner_receipt",
        "The owner returned a different work execution identity.",
      );
    this.db
      .update(attempts)
      .set({ reference })
      .where(and(eq(attempts.id, attempt.id), isNull(attempts.reference)))
      .run();
    const retained = this.lookup(attempt.key);
    if (
      !retained?.reference ||
      digest(retained.reference) !== digest(reference)
    )
      throw new WorkError(
        "owner_receipt",
        "The work attempt already retains another execution.",
      );
    return retained;
  }
}
