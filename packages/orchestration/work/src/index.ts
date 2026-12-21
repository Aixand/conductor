import { createHash, randomUUID } from "node:crypto";
import {
  type WorkAcceptanceExceptionReceipt,
  type WorkChangeReceipt,
  type WorkManagerOwner,
  type WorkProgressReceipt,
  type WorkReopenReceipt,
  type WorkResultReceipt,
  workAcceptanceExceptionReceipt,
  workAcceptanceExceptionTarget,
  workAssignmentSchema,
  workBlockerSchema,
  type workChange,
  workChangeReceipt,
  workChangeTarget,
  workCompletionReceipt,
  workContextSchema,
  workLifecycleSchema,
  workProgressReceipt,
  workReopenReceipt,
  workResultReceipt,
  workReviewSchema,
} from "@conductor/manager-suite/work-manager";
import {
  type AutomationOrigin,
  automationOriginSchema,
  canonicalDigest,
  combineAutomationOrigins,
  installOperationFeed,
  openPrivateDatabase,
  operationKey,
  operationScope,
  readOperationFeed,
} from "@conductor/operations";
import {
  authorizeReviewedOperation,
  type GovernedOperation,
  type OperationPolicy,
  type RunIncidentKind,
  SentinelPolicyError,
} from "@conductor/operations/sentinel";
import { RunnerError } from "@conductor/workflows";
import { and, desc, eq, isNull, ne, sql } from "drizzle-orm";
import { drizzle } from "drizzle-orm/better-sqlite3";
import {
  integer,
  primaryKey,
  sqliteTable,
  text,
} from "drizzle-orm/sqlite-core";
import type { z } from "zod";
import {
  acceptWithExceptionSchema,
  changeWorkAssignmentSchema,
  completeWorkSchema,
  type ExecutionContext,
  escalateBlockerSchema,
  overrideWorkSchema,
  type RunWork,
  reopenWorkSchema,
  reviewAcceptanceExceptionSchema,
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
  type WorkHandoffClosure,
} from "./executions.js";

export * from "./contracts.js";
export { WorkDispatcher, workDispatchSchema } from "./dispatch.js";
export type { ExecutionOwners } from "./executions.js";

function describeWorkChange(change: z.infer<typeof workChange>): {
  operation: string;
  priorVersion: number;
  facts: NonNullable<GovernedOperation["context"]>;
} {
  const facts = { expected_version: change.expectedVersion };
  switch (change.kind) {
    case "blocker":
      return {
        operation: "waive_blocker",
        priorVersion: change.expectedBlockerVersion,
        facts: {
          ...facts,
          blocker_id: change.blockerId,
          blocker_version: change.expectedBlockerVersion,
        },
      };
    case "disposition":
      return {
        operation: "override_disposition",
        priorVersion: change.expectedVersion,
        facts: {
          ...facts,
          from_disposition: change.fromDisposition,
          to_disposition: change.toDisposition,
        },
      };
    case "assign":
      return {
        operation: "assign",
        priorVersion: 0,
        facts: {
          ...facts,
          to_actor_id: change.toActorId,
          assignment_role: "assignee",
        },
      };
    case "assignment":
    case "reassign":
      return {
        operation:
          change.kind === "reassign" ? "reassign" : "override_assignment",
        priorVersion: change.expectedAssignmentVersion,
        facts: {
          ...facts,
          assignment_id: change.assignmentId,
          assignment_version: change.expectedAssignmentVersion,
          from_actor_id: change.fromActorId,
          to_actor_id: change.toActorId,
        },
      };
  }
}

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
  admissionDeadline: integer("admission_deadline"),
  budgetGuarded: integer("budget_guarded", { mode: "boolean" })
    .notNull()
    .default(false),
  automationOrigin: text("automation_origin", {
    mode: "json",
  }).$type<AutomationOrigin>(),
  assignmentOrigin: text("assignment_origin", {
    mode: "json",
  }).$type<AutomationOrigin>(),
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

const reopenRequests = sqliteTable(
  "work_reopen_requests",
  {
    scope: text().notNull(),
    key: text("request_key").notNull(),
    route: text("work_route").notNull(),
    policy: text("policy_identity").notNull(),
    digest: text("intent_digest").notNull(),
    decision: text("decision_id"),
    receipt: text({ mode: "json" }).$type<WorkReopenReceipt>(),
  },
  (table) => [primaryKey({ columns: [table.scope, table.key] })],
);

const acceptanceExceptionRequests = sqliteTable(
  "work_acceptance_exception_requests",
  {
    scope: text().notNull(),
    key: text("request_key").notNull(),
    route: text("work_route").notNull(),
    policy: text("policy_identity").notNull(),
    digest: text("intent_digest").notNull(),
    approval: text("approval_id"),
    decision: text("decision_id"),
    receipt: text({ mode: "json" }).$type<WorkAcceptanceExceptionReceipt>(),
  },
  (table) => [primaryKey({ columns: [table.scope, table.key] })],
);

const workChangeRequests = sqliteTable(
  "work_change_requests",
  {
    scope: text().notNull(),
    key: text("request_key").notNull(),
    route: text("work_route").notNull(),
    policy: text("policy_identity").notNull(),
    digest: text("intent_digest").notNull(),
    approval: text("approval_id"),
    decision: text("decision_id"),
    receipt: text({ mode: "json" }).$type<WorkChangeReceipt>(),
  },
  (table) => [primaryKey({ columns: [table.scope, table.key] })],
);

function migrateAttempts(sqlite: ReturnType<typeof openPrivateDatabase>) {
  sqlite
    .transaction(() => {
      const version = sqlite.pragma("user_version", { simple: true });
      if (
        Number.isInteger(version) &&
        Number(version) >= 1 &&
        Number(version) <= 14
      )
        return;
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
      if (Number(version) < 5) {
        sqlite.exec(`CREATE TABLE work_blocker_escalations (
          request_key TEXT PRIMARY KEY NOT NULL, scope TEXT NOT NULL,
          work_route TEXT NOT NULL, supervisor_route TEXT NOT NULL,
          digest TEXT NOT NULL, monitor_id TEXT
        )`);
      }
      const columns = sqlite.pragma(
        "table_info('work_blocker_escalations')",
      ) as { name: string }[];
      if (!columns.some(({ name }) => name === "work_item_id"))
        sqlite.exec(`ALTER TABLE work_blocker_escalations ADD COLUMN work_item_id TEXT;
          ALTER TABLE work_blocker_escalations ADD COLUMN blocker_id TEXT;
          ALTER TABLE work_blocker_escalations ADD COLUMN blocker_version INTEGER;`);
      if (Number(version) < 6) {
        sqlite.exec(`CREATE TABLE work_policy_decisions (
          decision_id TEXT PRIMARY KEY NOT NULL, scope TEXT NOT NULL, work_route TEXT NOT NULL,
          work_key TEXT NOT NULL, operation_key TEXT NOT NULL, operation TEXT NOT NULL, effect TEXT NOT NULL
        );
        CREATE INDEX work_policy_decisions_by_key ON work_policy_decisions(scope, work_route, work_key);
        CREATE TABLE work_completion_receipts (
          attempt_id TEXT NOT NULL REFERENCES work_attempts(id), operation_id TEXT NOT NULL,
          intent_digest TEXT NOT NULL, receipt TEXT NOT NULL, PRIMARY KEY(attempt_id, operation_id)
        );`);
        sqlite.pragma("user_version = 6");
      }
      if (Number(version) < 7) {
        sqlite.exec(`CREATE TABLE work_reopen_requests (
          scope TEXT NOT NULL, request_key TEXT NOT NULL,
          work_route TEXT NOT NULL, policy_identity TEXT NOT NULL,
          intent_digest TEXT NOT NULL, decision_id TEXT, receipt TEXT,
          PRIMARY KEY(scope, request_key)
        )`);
        sqlite.pragma("user_version = 7");
      }
      if (Number(version) < 8) {
        sqlite.exec(`CREATE TABLE work_acceptance_exception_requests (
          scope TEXT NOT NULL, request_key TEXT NOT NULL,
          work_route TEXT NOT NULL, policy_identity TEXT NOT NULL,
          intent_digest TEXT NOT NULL, approval_id TEXT, decision_id TEXT, receipt TEXT,
          PRIMARY KEY(scope, request_key)
        )`);
        sqlite.pragma("user_version = 8");
      }
      if (Number(version) < 9) {
        sqlite.exec(
          "ALTER TABLE work_attempts ADD COLUMN admission_deadline INTEGER",
        );
        sqlite.pragma("user_version = 9");
      }
      if (Number(version) < 10) {
        sqlite.exec(
          "ALTER TABLE work_attempts ADD COLUMN automation_origin TEXT",
        );
        sqlite.pragma("user_version = 10");
      }
      if (Number(version) < 11) {
        sqlite.exec(
          "ALTER TABLE work_attempts ADD COLUMN assignment_origin TEXT",
        );
        sqlite.pragma("user_version = 11");
      }
      if (Number(version) < 12) {
        sqlite.exec(
          "ALTER TABLE work_attempts ADD COLUMN budget_guarded INTEGER NOT NULL DEFAULT 0",
        );
        sqlite.pragma("user_version = 12");
      }
      if (Number(version) < 13) {
        sqlite.exec(`CREATE TABLE work_override_requests (
          scope TEXT NOT NULL, request_key TEXT NOT NULL,
          work_route TEXT NOT NULL, policy_identity TEXT NOT NULL,
          intent_digest TEXT NOT NULL, approval_id TEXT, decision_id TEXT, receipt TEXT,
          PRIMARY KEY(scope, request_key)
        )`);
        sqlite.pragma("user_version = 13");
      }
      if (Number(version) < 14) {
        sqlite.exec(
          "ALTER TABLE work_override_requests RENAME TO work_change_requests",
        );
        sqlite.pragma("user_version = 14");
      }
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
      assignmentOrigin?(
        workItemId: string,
        assignmentId: string,
      ): Promise<AutomationOrigin | undefined>;
      assignmentRoles?: string[];
      managedApprovalScope?: string;
      lifecyclePolicy?: { pause?: boolean; cancel?: boolean };
      policy?: OperationPolicy;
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
      if (options.managedApprovalScope)
        this.sqlite.exec(
          "CREATE TABLE IF NOT EXISTS managed_work_reviews(intent TEXT PRIMARY KEY,approval TEXT NOT NULL)",
        );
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
    const policyDecisions = this.sqlite
      .prepare(`
      SELECT decision_id AS decisionId, operation_key AS operationKey, operation, effect
      FROM work_policy_decisions WHERE scope = ? AND work_route = ? AND work_key = ?
      ORDER BY rowid DESC LIMIT ?
    `)
      .all(this.scope, attempt.route, attempt.key, limit);
    return {
      ...(policyDecisions.length ? { policyDecisions } : {}),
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
              admissionError: {
                code:
                  reason === "admission_expired" ||
                  reason === "automation_project_budget_reached" ||
                  reason === "event_source_revoked" ||
                  reason === "verified_run_incident"
                    ? reason
                    : "admission_rejected",
                message: reason,
              },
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
    if (stopped)
      throw new WorkError(
        stopped.reason === "admission_expired"
          ? stopped.reason
          : "admission_rejected",
        stopped.reason,
      );
  }

  async expireAdmission(
    key: string,
    { deadline, now = Date.now }: { deadline: number; now?: () => number },
  ) {
    if (now() < deadline) return false;
    return this.closeUnsubmittedAdmission(key, "admission_expired", deadline);
  }

  async closeUnsubmittedAutomationHandoff(
    key: string,
    reason: Exclude<WorkHandoffClosure, "admission_expired">,
  ) {
    return this.closeUnsubmittedAdmission(key, reason);
  }

  private async closeUnsubmittedAdmission(
    key: string,
    reason: WorkHandoffClosure,
    deadline?: number,
  ) {
    const requestKey = operationKey.parse(key);
    let attempt = this.lookup(requestKey);
    if (attempt) {
      this.requireRoute(attempt, routeId(this.options, attempt.intent.target));
      if (deadline !== undefined)
        attempt = this.retainAdmissionDeadline(attempt, deadline);
    }
    if (
      attempt?.admissionState !== "submitting" &&
      this.stopUnsubmitted(requestKey, reason)
    )
      return true;
    attempt = this.lookup(requestKey);
    if (attempt?.admissionState !== "submitting") return false;
    if (attempt.reference) return false;
    const result = await executionRoute(
      this.options,
      attempt,
    ).expireUnsubmitted?.(reason);
    if (result?.reference) this.bind(attempt, result.reference);
    if (!result?.sealed) return false;
    return this.rejectClosedAttempt(attempt, reason);
  }

  private rejectClosedAttempt(attempt: WorkAttempt, reason: string) {
    this.db
      .update(attempts)
      .set({
        admissionState: "rejected",
        admissionError: {
          code: reason,
          message:
            reason === "admission_expired"
              ? "The work admission deadline elapsed."
              : reason,
        },
      })
      .where(and(eq(attempts.id, attempt.id), isNull(attempts.reference)))
      .run();
    return this.lookup(attempt.key)?.admissionError?.code === reason;
  }

  hasAcceptedAdmission(key: string) {
    return Boolean(this.lookup(operationKey.parse(key))?.reference);
  }

  get supportsWorkflowRunIncidents() {
    const owner = this.options.workflows;
    return Boolean(
      owner?.supportsUsageExtensions && owner.inspectActiveRunIncident,
    );
  }

  async inspectWorkflowRunIncident(key: string, kind: RunIncidentKind) {
    const owner = this.options.workflows;
    if (!owner?.supportsUsageExtensions || !owner.inspectActiveRunIncident)
      return null;
    const attempt = this.lookup(operationKey.parse(key));
    const reference = attempt?.reference;
    if (
      attempt?.intent.target.kind !== "workflow" ||
      reference?.schema !== "aixand.workflow-job-ref/v1" ||
      reference.key !== attempt.workflowKey ||
      reference.route !== attempt.runner ||
      !reference.jobId
    )
      return null;
    this.requireRoute(attempt, routeId(this.options, attempt.intent.target));
    if (this.outcome(attempt.id)) return null;
    const incident = await owner.inspectActiveRunIncident(
      reference.key,
      reference.jobId,
      kind,
    );
    if (
      !incident ||
      incident.kind !== kind ||
      (reference.runDecisionId &&
        incident.decision_id !== reference.runDecisionId)
    )
      return null;
    return {
      id: incident.id,
      runDecisionId: incident.decision_id,
      costOverrun: incident.usage?.find(({ metric }) => metric === "cost"),
      work: {
        attemptId: attempt.id,
        workItemId: attempt.workItemId,
        jobId: reference.jobId,
        route: reference.route,
      },
    };
  }

  operationOrigin(key: string) {
    const attempt = this.lookup(operationKey.parse(key));
    return attempt?.route === this.options.workManager.route
      ? (combineAutomationOrigins(
          attempt.automationOrigin,
          attempt.assignmentOrigin,
        ) ?? undefined)
      : undefined;
  }

  private retainAdmissionDeadline(attempt: WorkAttempt, deadline: number) {
    if (attempt.admissionDeadline === null) {
      attempt =
        this.db
          .update(attempts)
          .set({ admissionDeadline: deadline })
          .where(
            and(
              eq(attempts.id, attempt.id),
              isNull(attempts.admissionDeadline),
            ),
          )
          .returning()
          .get() ??
        this.lookup(attempt.key) ??
        attempt;
    }
    if (attempt.admissionDeadline !== deadline)
      throw new WorkError(
        "conflict",
        "This work attempt has a different admission deadline.",
      );
    return attempt;
  }

  async run(
    input: z.input<typeof runWorkSchema>,
    admission?: {
      deadline?: number;
      now?: () => number;
      automationOrigin?: AutomationOrigin;
      canDispatch?: () => boolean;
      checkBudgetBeforeHandoff?: (ownerOperationId?: string) => Promise<void>;
      onReserved?: (attemptId: string) => Promise<void>;
    },
  ) {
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
    let attempt = this.lookup(intent.key);
    const deadline = admission?.deadline ?? attempt?.admissionDeadline ?? null;
    const now = admission?.now ?? Date.now;
    const authority =
      deadline === null &&
      !admission?.canDispatch &&
      !admission?.checkBudgetBeforeHandoff
        ? undefined
        : {
            admissionDeadline: deadline ?? undefined,
            admit: () =>
              (deadline === null || now() < deadline) &&
              admission?.canDispatch?.() !== false,
            checkBudgetBeforeHandoff: admission?.checkBudgetBeforeHandoff,
          };
    const requireAdmission = () => {
      if (deadline !== null && now() >= deadline)
        throw new WorkError(
          "admission_expired",
          "The work admission deadline elapsed.",
        );
      if (admission?.canDispatch?.() === false)
        throw new WorkError(
          "authority_revoked",
          "The Work execution lost its automation authority.",
        );
    };
    let evaluated: ExecutionContext | undefined;
    if (!attempt) {
      requireAdmission();
      const context = await this.capture(intent);
      const assignmentOrigin = context.assignment
        ? await this.options.assignmentOrigin?.(
            context.workItemId,
            context.assignment.id,
          )
        : undefined;
      if (this.options.policy) {
        await this.authorizeRun(intent, context, ownerRoute, deadline);
        evaluated = context;
      }
      requireAdmission();
      attempt = this.reserve(
        intent,
        context,
        sameIntent,
        ownerRoute,
        deadline,
        admission?.automationOrigin
          ? automationOriginSchema.parse(admission.automationOrigin)
          : null,
        assignmentOrigin
          ? automationOriginSchema.parse(assignmentOrigin)
          : null,
        Boolean(admission?.checkBudgetBeforeHandoff),
      );
    }
    if (attempt.digest !== sameIntent)
      throw new WorkError(
        "conflict",
        "The request key already identifies a different work execution.",
      );
    this.requireRoute(attempt, ownerRoute);
    if (
      admission?.automationOrigin &&
      attempt.automationOrigin &&
      digest(attempt.automationOrigin) !== digest(admission.automationOrigin)
    )
      throw new WorkError(
        "conflict",
        "This work attempt already has a different automation origin.",
      );
    if (deadline !== null)
      attempt = this.retainAdmissionDeadline(attempt, deadline);
    else if (attempt.admissionDeadline !== null)
      throw new WorkError(
        "submission_pending",
        "Retry against the retained Work admission deadline.",
      );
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
    if (
      (attempt.automationOrigin && !admission?.automationOrigin) ||
      (attempt.budgetGuarded && !admission?.checkBudgetBeforeHandoff)
    )
      throw new WorkError(
        "automation_authority_required",
        "Retry the unsubmitted Work execution through its originating automation.",
      );
    requireAdmission();

    try {
      const live = await this.capture(intent);
      if (this.options.policy) {
        this.requireSameContext(attempt.context, live);
        if (!evaluated) {
          await this.authorizeRun(intent, live, ownerRoute, deadline);
          this.requireSameContext(live, await this.capture(intent));
        } else {
          this.requireSameContext(evaluated, live);
        }
      }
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
    await admission?.onReserved?.(attempt.id);
    this.checkAdmissionStop(intent.key);
    requireAdmission();
    const admitted = this.db
      .update(attempts)
      .set({
        admissionState: "submitting",
        ...(admission?.checkBudgetBeforeHandoff && { budgetGuarded: true }),
      })
      .where(
        and(
          eq(attempts.id, attempt.id),
          ne(attempts.admissionState, "rejected"),
          ...(admission?.checkBudgetBeforeHandoff
            ? []
            : [eq(attempts.budgetGuarded, false)]),
          sql`${attempts.admissionDeadline} IS ${deadline}`,
        ),
      )
      .returning()
      .get();
    if (!admitted) {
      const current = this.lookup(intent.key);
      if (current?.reference) return current;
      if (
        current?.admissionDeadline !== deadline &&
        current?.admissionState !== "rejected"
      )
        throw new WorkError(
          "submission_pending",
          "Retry against the retained Work admission deadline.",
        );
      throw new WorkError(
        "admission_rejected",
        "Another check rejected this execution attempt.",
      );
    }
    if (admitted.reference) return admitted;
    try {
      const reference = authority
        ? await execution.submit(authority)
        : await execution.submit();
      return reference ? this.bind(attempt, reference) : admitted;
    } catch (error) {
      if (
        target.kind === "workflow" &&
        error instanceof RunnerError &&
        error.code === "definition_retired" &&
        error.details !== null &&
        typeof error.details === "object" &&
        "sealed" in error.details &&
        error.details.sealed === true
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
              eq(attempts.admissionState, "submitting"),
              isNull(attempts.reference),
            ),
          )
          .run();
      }
      if (
        deadline !== null &&
        now() >= deadline &&
        error instanceof Error &&
        "code" in error &&
        error.code === "authority_revoked"
      ) {
        throw new WorkError(
          "admission_expired",
          "The work admission deadline elapsed.",
        );
      }
      throw error;
    }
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

  async controlPlannedExecution(
    key: string,
    action: "pause" | "resume" | "cancel",
    operationId: string,
    guard: () => void,
    resume: () => Promise<string>,
  ) {
    const view = await this.inspect(key);
    if (!view?.attempt.reference || isFinal(view.result)) return null;
    const { attempt } = view;
    if (action === "resume") {
      if (!(await resume()))
        throw new WorkError(
          "policy_required",
          "Resume requires managed plan authority.",
        );
    } else
      await this.authorize(
        `propagate_${action}`,
        attempt,
        key,
        operationId,
        [action, attempt.reference],
        {
          work_attempt_id: attempt.id,
          target_kind: attempt.intent.target.kind,
        },
        attempt.runner,
      );
    guard();
    return reflectLifecycle(
      this.options,
      view.attempt.reference,
      action,
      operationId,
    );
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
    const operationId = `work-lifecycle:${attempt.id}:${transitionVersion}:${action}`;
    await this.authorize(
      `propagate_${action}`,
      attempt,
      key,
      operationId,
      [view.attempt.reference, observed],
      {
        lifecycle_state: observed.state,
        transition_version: transitionVersion,
        expected_version: observed.version,
        work_attempt_id: attempt.id,
        target_kind: attempt.intent.target.kind,
      },
      attempt.runner,
    );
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
    await this.authorize("review", attempt, key, key, page, {
      work_attempt_id: attempt.id,
      page_limit: page.limit,
    });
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

  async complete(
    input: z.input<typeof completeWorkSchema>,
    guard?: () => void,
  ) {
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
    const intent = {
      workItemId: attempt.workItemId,
      expectedVersion,
      acceptanceId,
      operationId,
      reason,
      definitionRevision: attempt.context.definitionRevision,
      resultId: view.writeback.receipt.resultId,
    };
    const intentDigest = digest(intent);
    const retained =
      this.options.policy &&
      this.sqlite
        .prepare<[string, string], { intent_digest: string; receipt: string }>(`
      SELECT intent_digest, receipt FROM work_completion_receipts WHERE attempt_id = ? AND operation_id = ?
    `)
        .get(attempt.id, operationId);
    if (retained) {
      if (retained.intent_digest !== intentDigest)
        throw new WorkError(
          "conflict",
          "This decision key already names a different completion request.",
        );
      const original = workCompletionReceipt.parse(
        JSON.parse(retained.receipt),
      );
      const current = workLifecycleSchema.parse(
        await this.options.workManager.lifecycle(attempt.workItemId),
      );
      if (
        current.workspaceId !== attempt.workspaceId ||
        current.workItemId !== attempt.workItemId
      ) {
        throw new WorkError(
          "owner_receipt",
          "Work Manager returned another item's completion state.",
        );
      }
      return {
        ...original,
        version: current.version,
        completed: current.state === "completed",
      };
    }
    if (this.options.policy) {
      const evidence = workReviewSchema.parse(
        await this.options.workManager.review(attempt.workItemId, {
          limit: 1,
          offset: 0,
        }),
      );
      if (
        evidence.work_item.id !== attempt.workItemId ||
        evidence.work_item.workspace_id !== attempt.workspaceId
      ) {
        throw new WorkError(
          "owner_receipt",
          "Work Manager returned another item's completion evidence.",
        );
      }
      await this.authorize("complete", attempt, key, operationId, intent, {
        expected_version: expectedVersion,
        definition_revision: intent.definitionRevision,
        acceptance_id: acceptanceId,
        result_id: intent.resultId,
        work_attempt_id: attempt.id,
        verification_state: evidence.verification.status,
        acceptance_state: evidence.acceptance.state,
      });
    }
    guard?.();
    const receipt = workCompletionReceipt.parse(
      await this.options.workManager.complete(intent),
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
    if (this.options.policy)
      this.sqlite
        .prepare(`INSERT INTO work_completion_receipts VALUES (?, ?, ?, ?)
      ON CONFLICT(attempt_id, operation_id) DO NOTHING
    `)
        .run(attempt.id, operationId, intentDigest, JSON.stringify(receipt));
    return receipt;
  }

  async reopen(raw: z.input<typeof reopenWorkSchema>) {
    const { key, ...request } = reopenWorkSchema.parse(raw);
    const owner = this.options.workManager;
    const policy = this.options.policy?.enforcementIdentity;
    if (!policy)
      throw new WorkError(
        "policy_required",
        "Reopening accepted work requires Sentinel enforcement.",
      );
    if (!owner.reopen || !owner.inspectReopen)
      throw new WorkError(
        "owner_unconfigured",
        "The Work Manager owner does not support governed reopen.",
      );
    const intentDigest = digest(request);
    const operationId = `work-reopen:${digest([this.scope, owner.route, key, intentDigest])}`;
    const intent = { ...request, operationId };
    const identity = and(
      eq(reopenRequests.scope, this.scope),
      eq(reopenRequests.key, key),
    );
    this.db
      .insert(reopenRequests)
      .values({
        scope: this.scope,
        key,
        route: owner.route,
        policy,
        digest: intentDigest,
      })
      .onConflictDoNothing()
      .run();
    const retained = this.db
      .select()
      .from(reopenRequests)
      .where(identity)
      .get();
    if (retained?.route !== owner.route || retained.policy !== policy)
      throw new WorkError(
        "owner_changed",
        "The operation belongs to another Work Manager or policy identity.",
      );
    if (retained.digest !== intentDigest)
      throw new WorkError(
        "conflict",
        "This key already identifies a different reopen decision.",
      );

    const confirm = (rawReceipt: WorkReopenReceipt) => {
      const receipt = workReopenReceipt.parse(rawReceipt);
      if (
        receipt.workspaceId !== owner.workspaceId ||
        receipt.actorId !== owner.actorId ||
        receipt.workItemId !== request.workItemId ||
        receipt.operationId !== operationId ||
        receipt.acceptanceId !== request.acceptanceId ||
        receipt.expectedVersion !== request.expectedVersion ||
        receipt.version !== request.expectedVersion + 1
      )
        throw new WorkError(
          "owner_receipt",
          "Work Manager returned another reopen decision.",
        );
      return receipt;
    };
    const saveReceipt = (rawReceipt: WorkReopenReceipt) => {
      const receipt = confirm(rawReceipt);
      this.db
        .update(reopenRequests)
        .set({ receipt })
        .where(and(identity, isNull(reopenRequests.receipt)))
        .run();
      return receipt;
    };
    if (retained.receipt) return confirm(retained.receipt);
    if (retained.decision) {
      const recovered = await owner.inspectReopen(intent);
      if (recovered) return saveReceipt(recovered);
    }
    const current = workReviewSchema.parse(
      await owner.review(request.workItemId, { limit: 1, offset: 0 }),
    );
    if (
      current.work_item.workspace_id !== owner.workspaceId ||
      current.work_item.id !== request.workItemId
    )
      throw new WorkError(
        "owner_receipt",
        "Work Manager returned another item's acceptance.",
      );
    if (current.work_item.version !== request.expectedVersion)
      throw new WorkError(
        "version_conflict",
        "The accepted work item version has changed.",
      );
    if (!current.work_item.completed_at)
      throw new WorkError(
        "invalid_source_status",
        "Only completed work can be reopened through this operation.",
      );
    if (
      current.acceptance.state !== "accepted" ||
      current.acceptance.record?.id !== request.acceptanceId
    )
      throw new WorkError(
        "acceptance_conflict",
        "The requested acceptance is no longer current.",
      );
    const facts = {
      expected_version: request.expectedVersion,
      acceptance_id: request.acceptanceId,
      definition_revision: current.work_item.definition_revision,
      acceptance_state: current.acceptance.state,
      verification_state: current.verification.status,
    };
    const decision = await this.authorize(
      "reopen",
      { workItemId: request.workItemId, workspaceId: owner.workspaceId },
      key,
      operationId,
      intent,
      facts,
      owner.route,
      {
        ...facts,
        workspace_id: owner.workspaceId,
        work_item_id: request.workItemId,
        reason: request.reason,
      },
    );
    if (!decision)
      throw new WorkError(
        "policy_unavailable",
        "Sentinel did not confirm authorization to reopen work.",
      );
    this.db.update(reopenRequests).set({ decision }).where(identity).run();
    return saveReceipt(await owner.reopen(intent));
  }

  async reviewAcceptanceException(
    raw: z.input<typeof reviewAcceptanceExceptionSchema>,
  ) {
    const { workItemId } = reviewAcceptanceExceptionSchema.parse(raw);
    const owner = this.options.workManager;
    if (!this.options.policy?.enforcementIdentity)
      throw new WorkError(
        "policy_required",
        "Acceptance exception reviews require Sentinel enforcement.",
      );
    if (!owner.acceptanceExceptionTarget)
      throw new WorkError(
        "owner_unconfigured",
        "Work Manager does not provide a scoped acceptance exception target.",
      );
    const target = workAcceptanceExceptionTarget.parse(
      await owner.acceptanceExceptionTarget(workItemId),
    );
    if (
      target.workspaceId !== owner.workspaceId ||
      target.actorId !== owner.actorId ||
      target.workItemId !== workItemId
    )
      throw new WorkError(
        "owner_receipt",
        "Work Manager returned another acceptance exception target.",
      );
    const decision = await this.authorize(
      "review_acceptance_exception",
      target,
      workItemId,
      `work-exception-review:${digest(target)}`,
      target,
      {
        expected_version: target.expectedVersion,
        definition_revision: target.definitionRevision,
        verification_digest: target.verificationDigest,
        outcome_assessment_id: target.outcomeAssessmentId,
      },
    );
    if (!decision)
      throw new WorkError(
        "policy_unavailable",
        "Sentinel did not authorize the acceptance exception target.",
      );
    return target;
  }

  async acceptWithException(raw: z.input<typeof acceptWithExceptionSchema>) {
    const { key, reason, ...binding } = acceptWithExceptionSchema.parse(raw);
    const owner = this.options.workManager;
    const policy = this.options.policy;
    if (!policy?.enforcementIdentity)
      throw new WorkError(
        "policy_required",
        "Acceptance exceptions require Sentinel enforcement.",
      );
    if (!owner.acceptWithException || !owner.inspectAcceptanceException)
      throw new WorkError(
        "owner_unconfigured",
        "Work Manager does not support reviewed acceptance exceptions.",
      );
    const intentDigest = digest([binding, reason]);
    const operationId = `work-accept-exception:${digest([this.scope, owner.route, key, intentDigest])}`;
    const intent = { ...binding, reason, operationId };
    const identity = and(
      eq(acceptanceExceptionRequests.scope, this.scope),
      eq(acceptanceExceptionRequests.key, key),
    );
    this.db
      .insert(acceptanceExceptionRequests)
      .values({
        scope: this.scope,
        key,
        route: owner.route,
        policy: policy.enforcementIdentity,
        digest: intentDigest,
      })
      .onConflictDoNothing()
      .run();
    const retained = this.db
      .select()
      .from(acceptanceExceptionRequests)
      .where(identity)
      .get();
    if (
      retained?.route !== owner.route ||
      retained.policy !== policy.enforcementIdentity
    )
      throw new WorkError(
        "owner_changed",
        "The request belongs to another Work Manager or policy identity.",
      );
    if (retained.digest !== intentDigest)
      throw new WorkError(
        "conflict",
        "This key already identifies a different acceptance exception.",
      );

    const confirm = (receipt: WorkAcceptanceExceptionReceipt) => {
      const confirmed = workAcceptanceExceptionReceipt.parse(receipt);
      const { acceptanceId: _, activityId: _activity, ...proof } = confirmed;
      if (
        digest(proof) !==
        digest({
          ...binding,
          operationId,
          state: "accepted_with_exception",
          workspaceId: owner.workspaceId,
          actorId: owner.actorId,
        })
      )
        throw new WorkError(
          "owner_receipt",
          "Work Manager returned another acceptance exception.",
        );
      return confirmed;
    };
    const save = (receipt: WorkAcceptanceExceptionReceipt) => {
      const confirmed = confirm(receipt);
      this.db
        .update(acceptanceExceptionRequests)
        .set({ receipt: confirmed })
        .where(and(identity, isNull(acceptanceExceptionRequests.receipt)))
        .run();
      return confirmed;
    };
    if (retained.receipt) return confirm(retained.receipt);
    if (retained.decision) {
      const recovered = await owner.inspectAcceptanceException(intent);
      if (recovered) return save(recovered);
    }
    const {
      workspaceId,
      actorId: _,
      outcomeResult,
      verificationStatus,
      ...target
    } = await this.reviewAcceptanceException({
      workItemId: binding.workItemId,
    });
    if (digest(target) !== digest(binding))
      throw new WorkError(
        "acceptance_conflict",
        "The assessed outcome or its reviewed verification state changed.",
      );
    const facts = {
      expected_version: binding.expectedVersion,
      definition_revision: binding.definitionRevision,
      expected_acceptance_id: binding.expectedAcceptanceId,
      outcome_assessment_id: binding.outcomeAssessmentId,
      work_result_id: binding.resultId,
      verification_digest: binding.verificationDigest,
      outcome_result: outcomeResult,
      verification_status: verificationStatus,
    };
    let decision: string | undefined;
    try {
      decision = await this.authorize(
        "accept_with_exception",
        { workItemId: binding.workItemId, workspaceId },
        key,
        operationId,
        { ...intent, outcomeResult, verificationStatus },
        facts,
        owner.route,
        {
          ...facts,
          workspace_id: workspaceId,
          work_item_id: binding.workItemId,
          work_manager_actor_id: owner.actorId,
          reason,
        },
        {
          recoverApproval: {
            approvalId: retained.approval ?? undefined,
            revalidate: true,
          },
        },
      );
    } catch (error) {
      if (
        error instanceof SentinelPolicyError &&
        error.code === "policy_approval_required" &&
        error.decision?.approval_id
      )
        this.db
          .update(acceptanceExceptionRequests)
          .set({ approval: error.decision.approval_id })
          .where(identity)
          .run();
      throw error;
    }
    if (!decision)
      throw new WorkError(
        "policy_unavailable",
        "Sentinel did not authorize the acceptance exception.",
      );
    const approval =
      retained.approval &&
      (await policy.inspectApprovalStatus?.(retained.approval));
    if (approval !== "approved" && approval !== "redeemed")
      throw new WorkError(
        "exception_review_required",
        "The acceptance exception requires a recorded operator review.",
      );
    this.db
      .update(acceptanceExceptionRequests)
      .set({ decision })
      .where(identity)
      .run();
    return save(await owner.acceptWithException(intent));
  }

  async overrideWork(raw: z.input<typeof overrideWorkSchema>) {
    return this.applyWorkChange(overrideWorkSchema.parse(raw));
  }

  async changeAssignment(
    raw: z.input<typeof changeWorkAssignmentSchema>,
    guard?: () => void,
  ) {
    return this.applyWorkChange(changeWorkAssignmentSchema.parse(raw), guard);
  }

  private async applyWorkChange(
    {
      key,
      change,
      reason,
    }: {
      key: string;
      change: z.infer<typeof workChange>;
      reason: string;
    },
    guard?: () => void,
  ) {
    const owner = this.options.workManager;
    const policyClient = this.options.policy;
    const policy = policyClient?.enforcementIdentity;
    if (!policy)
      throw new WorkError(
        "policy_required",
        "Work changes require Sentinel enforcement.",
      );
    if (!owner.reviewChange || !owner.applyChange || !owner.inspectChange)
      throw new WorkError(
        "owner_unconfigured",
        "Work Manager does not support versioned Work changes.",
      );

    const intentDigest = digest([change, reason]);
    const group =
      change.kind === "assign" || change.kind === "reassign"
        ? "assignment"
        : "override";
    const operationId = `work-${group}:${digest([this.scope, owner.route, key, intentDigest])}`;
    const intent = { change, reason, operationId };
    const identity = and(
      eq(workChangeRequests.scope, this.scope),
      eq(workChangeRequests.key, key),
    );
    this.db
      .insert(workChangeRequests)
      .values({
        scope: this.scope,
        key,
        route: owner.route,
        policy,
        digest: intentDigest,
      })
      .onConflictDoNothing()
      .run();
    const retained = this.db
      .select()
      .from(workChangeRequests)
      .where(identity)
      .get();
    if (retained?.route !== owner.route || retained.policy !== policy)
      throw new WorkError(
        "owner_changed",
        "The change belongs to another Work Manager or policy identity.",
      );
    if (retained.digest !== intentDigest)
      throw new WorkError(
        "conflict",
        "This key already identifies a different Work change.",
      );

    const { operation, priorVersion, facts } = describeWorkChange(change);
    const confirm = (rawReceipt: WorkChangeReceipt) => {
      const receipt = workChangeReceipt.parse(rawReceipt);
      const replacement = receipt.replacementAssignment;
      if (
        receipt.workspaceId !== owner.workspaceId ||
        receipt.actorId !== owner.actorId ||
        receipt.operationId !== operationId ||
        digest(receipt.change) !== digest(change) ||
        receipt.resultingVersion !== priorVersion + 1 ||
        (change.kind === "assignment" || change.kind === "reassign"
          ? !replacement ||
            replacement.id === change.assignmentId ||
            replacement.version !== 1
          : replacement !== undefined) ||
        (change.kind === "assign"
          ? receipt.createdAssignment?.version !== 1
          : receipt.createdAssignment !== undefined)
      )
        throw new WorkError(
          "owner_receipt",
          "Work Manager returned a different change.",
        );
      return receipt;
    };
    const save = (rawReceipt: WorkChangeReceipt) => {
      const receipt = confirm(rawReceipt);
      this.db
        .update(workChangeRequests)
        .set({ receipt })
        .where(and(identity, isNull(workChangeRequests.receipt)))
        .run();
      return receipt;
    };
    if (retained.receipt) return confirm(retained.receipt);
    if (retained.decision) {
      const recovered = await owner.inspectChange(intent);
      if (recovered) return save(recovered);
    }

    const reviewed = workChangeTarget.parse(await owner.reviewChange(change));
    if (
      reviewed.workspaceId !== owner.workspaceId ||
      reviewed.actorId !== owner.actorId ||
      digest(reviewed.change) !== digest(change)
    )
      throw new WorkError(
        "owner_receipt",
        "Work Manager returned a different change target.",
      );
    let decision: string | undefined;
    try {
      decision = await this.authorize(
        operation,
        { workItemId: change.workItemId, workspaceId: owner.workspaceId },
        key,
        operationId,
        intent,
        facts,
        owner.route,
        {
          ...facts,
          workspace_id: owner.workspaceId,
          work_item_id: change.workItemId,
          work_manager_actor_id: owner.actorId,
          reason,
        },
        {
          recoverApproval: {
            approvalId: retained.approval ?? undefined,
            revalidate: true,
          },
        },
      );
    } catch (error) {
      if (
        error instanceof SentinelPolicyError &&
        error.code === "policy_approval_required" &&
        error.decision?.approval_id
      )
        this.db
          .update(workChangeRequests)
          .set({ approval: error.decision.approval_id })
          .where(identity)
          .run();
      throw error;
    }
    if (!decision)
      throw new WorkError(
        "policy_unavailable",
        "Sentinel did not authorize the Work change.",
      );
    if (
      change.kind === "assignment" &&
      (!retained.approval ||
        !(await policyClient?.hasIndependentApproval?.(retained.approval)))
    )
      throw new WorkError(
        "exception_review_required",
        "The assignment override requires an independently approved review.",
      );
    this.db.update(workChangeRequests).set({ decision }).where(identity).run();
    guard?.();
    return save(await owner.applyChange(intent));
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
      const assignment = await this.captureAssignment({
        ...input,
        workspaceId,
      });
      const blocker = await readBlocker();
      await this.authorize(
        "escalate_blocker",
        blocker,
        requestKey,
        requestKey,
        [input, blocker, assignment],
        {
          blocker_id: blocker.id,
          blocker_version: blocker.version,
          assignment_id: input.assignment.id,
          assignment_version: input.assignment.expectedVersion,
          target_actor_id: input.target.actorId,
        },
        owner.id,
      );
      if (this.options.policy) {
        await this.captureAssignment({ ...input, workspaceId });
        await readBlocker();
      }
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

  async sync(input: z.input<typeof syncWorkSchema>, guard?: () => void) {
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
    await this.authorize(
      "record_result",
      attempt,
      key,
      attempt.id,
      [result.id, version, attempt.context.definitionRevision],
      {
        expected_version: version,
        definition_revision: attempt.context.definitionRevision,
        work_attempt_id: attempt.id,
        execution_id: result.id,
        target_kind: attempt.intent.target.kind,
      },
    );
    guard?.();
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

  async syncProgress(
    input: z.input<typeof syncWorkProgressSchema>,
    guard?: () => void,
  ) {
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
    await this.authorize(
      "report_progress",
      attempt,
      key,
      operationId,
      [percent, expectedVersion, view.writeback.receipt.resultId],
      {
        percent,
        expected_version: expectedVersion,
        work_attempt_id: attempt.id,
        definition_revision: attempt.context.definitionRevision,
        result_id: view.writeback.receipt.resultId,
      },
    );
    guard?.();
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

  private authorizeRun(
    intent: RunWork,
    context: ExecutionContext,
    route: string,
    deadline: number | null,
  ) {
    const target = intent.target;
    return this.authorize(
      "run",
      context,
      intent.key,
      intent.key,
      deadline === null ? [intent, context] : [intent, context, deadline],
      {
        expected_version: context.version,
        definition_revision: context.definitionRevision,
        assignment_id: context.assignment?.id ?? null,
        assignment_version: context.assignment?.version ?? null,
        assignment_actor_id: context.assignment?.actorId ?? null,
        target_kind: target.kind,
        target_actor_id: target.kind === "workflow" ? null : target.actorId,
        workflow_definition_id:
          target.kind === "workflow" ? target.reference.definitionId : null,
        workflow_digest:
          target.kind === "workflow" ? target.reference.digest : null,
        prerequisites: context.readiness.prerequisites,
        explicit_blockers: context.readiness.explicitBlockers,
        ...(deadline !== null && { admission_deadline: deadline }),
      },
      route,
      deadline === null ? undefined : { admission_deadline: deadline },
    );
  }

  private requireSameContext(
    expected: ExecutionContext,
    current: ExecutionContext,
  ) {
    if (digest(expected) !== digest(current)) {
      throw new WorkError(
        "version_conflict",
        "The captured work context changed before dispatch.",
      );
    }
  }

  private async authorize(
    name: string,
    subject: Pick<ExecutionContext, "workspaceId" | "workItemId">,
    workKey: string,
    operationKey: string,
    intent: unknown,
    context: NonNullable<GovernedOperation["context"]>,
    route = this.options.workManager.route,
    parameters?: GovernedOperation["parameters"],
    policyOptions?: Parameters<OperationPolicy["authorize"]>[1],
  ) {
    if (!this.options.policy) return;
    const operation = `work.${name}`;
    const owner = this.options.workManager;
    const retain = (id: string, effect: string) =>
      this.sqlite
        .prepare(`
      INSERT INTO work_policy_decisions VALUES (?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT(decision_id) DO NOTHING
    `)
        .run(
          id,
          this.scope,
          owner.route,
          workKey,
          operationKey,
          operation,
          effect,
        );
    try {
      const policy = this.options.policy;
      const request: GovernedOperation = {
        operation,
        operationKey,
        scope: this.scope,
        route,
        target: subject.workItemId,
        intentDigest: digest([subject.workspaceId, subject.workItemId, intent]),
        parameters,
        context: {
          ...context,
          work_item_id: subject.workItemId,
          workspace_id: subject.workspaceId,
          work_manager_actor_id: owner.actorId,
          work_manager_route: owner.route,
        },
      };
      const admission = this.options.managedApprovalScope;
      let decision: string | undefined;
      if (admission && !policyOptions) {
        const intent = canonicalDigest([
          admission,
          policy.enforcementIdentity,
          owner.route,
          request,
        ]);
        const review = this.sqlite
          .prepare<[string], { approval: string }>(
            "SELECT approval FROM managed_work_reviews WHERE intent=?",
          )
          .get(intent);
        decision = await authorizeReviewedOperation(
          (options) => policy.authorize(request, options),
          review?.approval,
          (id) => {
            this.sqlite
              .prepare(
                "INSERT OR REPLACE INTO managed_work_reviews VALUES (?,?)",
              )
              .run(intent, id);
          },
        );
        if (!decision)
          throw new WorkError(
            "policy_required",
            "The managed action requires a live authorization.",
          );
      } else decision = await policy.authorize(request, policyOptions);
      if (decision) retain(decision, "ALLOW");
      return decision;
    } catch (error) {
      if (error instanceof SentinelPolicyError && error.decision?.decision_id) {
        retain(error.decision.decision_id, error.decision.effect);
      }
      throw error;
    }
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
      !(this.options.assignmentRoles ?? ["assignee", "owner"]).includes(
        assignment.role,
      ) ||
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
    admissionDeadline: number | null,
    automationOrigin: AutomationOrigin | null,
    assignmentOrigin: AutomationOrigin | null,
    budgetGuarded: boolean,
  ): WorkAttempt {
    executionPrompt(intent, context, this.options.focus);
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
          admissionDeadline,
          automationOrigin,
          assignmentOrigin,
          budgetGuarded,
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
