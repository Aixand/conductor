import { AutomationScheduler } from "@conductor/automation";
import type { ConversationOperation } from "@conductor/conversation";
import {
  type AutomationOrigin,
  installOperationFeed,
  openPrivateDatabase,
  readOperationFeed,
} from "@conductor/operations";
import type { SentinelPolicyError } from "@conductor/operations/sentinel";
import { drizzle } from "drizzle-orm/better-sqlite3";
import { integer, sqliteTable, text } from "drizzle-orm/sqlite-core";
import type {
  Checkpoint,
  Mandate,
  MonitorState,
  SupervisorAction,
  Watch,
} from "./contracts.js";
import type {
  DelegationActionReceipt,
  HumanEscalationReceipt,
  WorkflowInterventionReceipt,
  WorkflowLaunchReceipt,
  WorkflowRevisionReceipt,
  WorkReassignmentReceipt,
} from "./interventions.js";
import type { SourceCursor } from "./sources.js";

export const monitors = sqliteTable("monitors", {
  sequence: integer().primaryKey({ autoIncrement: true }),
  id: text().notNull(),
  scope: text().notNull(),
  key: text().notNull(),
  digest: text().notNull(),
  state: text().$type<MonitorState>().notNull(),
  revision: integer().notNull(),
  generation: integer().notNull(),
  supervisorId: text("supervisor_id"),
  evaluations: integer().notNull(),
  currentId: text("current_id"),
  progress: text().notNull(),
  memory: text().notNull(),
  error: text(),
  automationOrigin: text("automation_origin", {
    mode: "json",
  }).$type<AutomationOrigin>(),
  evaluationOrigin: text("evaluation_origin", {
    mode: "json",
  }).$type<AutomationOrigin>(),
});
export const revisions = sqliteTable("mandate_revisions", {
  monitorId: text("monitor_id").notNull(),
  revision: integer().notNull(),
  mandate: text({ mode: "json" }).$type<Mandate>().notNull(),
});
export type OperatorWake = {
  kind: "operator";
  reason: "created" | "resumed" | "revised" | "scheduled";
};
export type ChildWatch = { kind: "nested_monitor"; monitorId: string };
export const monitorLinks = sqliteTable("monitor_links", {
  childId: text("child_id").primaryKey(),
  parentId: text("parent_id").notNull(),
  evaluationId: text("evaluation_id").notNull(),
  digest: text().notNull(),
});
export const watches = sqliteTable("watches", {
  id: text().primaryKey(),
  monitorId: text("monitor_id").notNull(),
  target: text({ mode: "json" })
    .$type<Watch | OperatorWake | ChildWatch>()
    .notNull(),
  active: integer({ mode: "boolean" }).notNull(),
  cursor: text({ mode: "json" }).$type<SourceCursor>(),
  version: integer().notNull().default(0),
  scheduleId: text("schedule_id"),
  error: text(),
});
export const observations = sqliteTable("observations", {
  sequence: integer().primaryKey({ autoIncrement: true }),
  id: text().notNull(),
  monitorId: text("monitor_id").notNull(),
  watchId: text("watch_id").notNull(),
  sourceKey: text("source_key").notNull().default("once"),
  outcome: text().notNull(),
  data: text({ mode: "json" }).$type<unknown>().notNull(),
  recordedAt: integer("recorded_at").notNull(),
  evaluationId: text("evaluation_id"),
  automationOrigin: text("automation_origin", {
    mode: "json",
  }).$type<AutomationOrigin>(),
});
export const evaluations = sqliteTable("evaluations", {
  id: text().primaryKey(),
  monitorId: text("monitor_id").notNull(),
  revision: integer().notNull(),
  generation: integer().notNull(),
  phase: text()
    .$type<
      "launching" | "ready" | "sending" | "active" | "settled" | "revoked"
    >()
    .notNull(),
  conversationId: text("conversation_id"),
  turnId: text("turn_id"),
  prompt: text().notNull(),
  authorityDigest: text("authority_digest"),
  lineageDigest: text("lineage_digest"),
  checkpoint: text({ mode: "json" }).$type<Checkpoint>(),
  outcome: text(),
  automationOrigin: text("automation_origin", {
    mode: "json",
  }).$type<AutomationOrigin>(),
});
export const launchApprovals = sqliteTable("launch_approvals", {
  evaluationId: text("evaluation_id").primaryKey(),
  authority: text().notNull(),
  intentDigest: text("intent_digest").notNull(),
  approvalId: text("approval_id").notNull(),
});
export const evaluationApprovals = sqliteTable("evaluation_approvals", {
  evaluationId: text("evaluation_id").primaryKey(),
  authority: text().notNull(),
  intentDigest: text("intent_digest").notNull(),
  approvalId: text("approval_id").notNull(),
});
export const actions = sqliteTable("actions", {
  id: text().primaryKey(),
  monitorId: text("monitor_id").notNull(),
  evaluationId: text("evaluation_id").notNull(),
  digest: text().notNull(),
  input: text({ mode: "json" }).$type<SupervisorAction>().notNull(),
  receipt: text({ mode: "json" }).$type<ActionReceipt>(),
});
export const actionAdmissions = sqliteTable("action_admissions", {
  actionId: text("action_id").primaryKey().notNull(),
  dispatchStarted: integer("dispatch_started", { mode: "boolean" }).notNull(),
});
export const actionApprovals = sqliteTable("action_approvals", {
  actionId: text("action_id").primaryKey().notNull(),
  authority: text().notNull(),
  requestDigest: text("request_digest").notNull(),
  approvalId: text("approval_id").notNull(),
});
export const actionReceiptChecks = sqliteTable("action_receipt_checks", {
  actionId: text("action_id").primaryKey().notNull(),
  checkAfter: integer("check_after").notNull(),
  continueCheckpoint: integer("continue_checkpoint", {
    mode: "boolean",
  }).notNull(),
});
export const humanEscalationChecks = sqliteTable("human_escalation_checks", {
  actionId: text("action_id").primaryKey().notNull(),
  checkAfter: integer("check_after").notNull(),
  deadlineAt: integer("deadline_at"),
  acknowledgedAt: integer("acknowledged_at"),
  fallbackMessageId: integer("fallback_message_id"),
  policyDecisionId: text("policy_decision_id"),
  approvalId: text("approval_id"),
  fallbackStarted: integer("fallback_started", { mode: "boolean" })
    .notNull()
    .default(false),
  status: text()
    .$type<
      "waiting" | "acknowledged" | "fallback_sent" | "revoked" | "denied"
    >()
    .notNull()
    .default("waiting"),
});
export const humanDeliveries = sqliteTable("human_deliveries", {
  id: text().primaryKey(),
  scope: text().notNull(),
  actionId: text("action_id").notNull(),
  monitorId: text("monitor_id").notNull(),
  evaluationId: text("evaluation_id").notNull(),
  primaryId: text("primary_id"),
  route: text().notNull(),
  messageId: integer("message_id").notNull(),
  acknowledgedAt: integer("acknowledged_at"),
  automationOrigin: text("automation_origin", {
    mode: "json",
  }).$type<AutomationOrigin>(),
});
export const workflowControlTargets = sqliteTable("workflow_control_targets", {
  actionId: text("action_id").primaryKey().notNull(),
  target: text({ mode: "json" }).$type<JobControlTarget>(),
});
export const workReassignmentVersions = sqliteTable(
  "work_reassignment_versions",
  {
    actionId: text("action_id").primaryKey().notNull(),
    workVersion: integer("work_version").notNull(),
  },
);
export const unconfirmedAction =
  "A supervisor action has an unconfirmed outcome.";
export type PolicyDenialReceipt = {
  kind: "policy_denial";
  status: "denied";
  operationId: string;
  message: string;
  decision?: SentinelPolicyError["decision"];
};
export type ActionReceipt =
  | ConversationOperation
  | DelegationActionReceipt
  | HumanEscalationReceipt
  | WorkflowInterventionReceipt
  | WorkflowLaunchReceipt
  | WorkflowRevisionReceipt
  | {
      kind: "workflow_revision_refused";
      status: "failed";
      operationId: string;
      code: string;
      message: string;
    }
  | WorkReassignmentReceipt
  | PolicyDenialReceipt
  | {
      kind: "escalation";
      status: "completed";
      operationId: string;
      parentMonitorId: string;
      evidenceId: string;
    };
export const activity = sqliteTable("activity", {
  sequence: integer().primaryKey({ autoIncrement: true }),
  monitorId: text("monitor_id").notNull(),
  kind: text().notNull(),
  data: text({ mode: "json" }).$type<Record<string, unknown>>().notNull(),
  recordedAt: integer("recorded_at").notNull(),
});
export const revisionApprovals = sqliteTable("revision_approvals", {
  scope: text().notNull(),
  key: text().notNull(),
  authority: text().notNull(),
  requestDigest: text("request_digest").notNull(),
  approvalId: text("approval_id").notNull(),
});
export const operatorRequests = sqliteTable("operator_requests", {
  scope: text().notNull(),
  key: text().notNull(),
  digest: text().notNull(),
  monitorId: text("monitor_id").notNull(),
  revision: integer().notNull(),
  generation: integer().notNull(),
  automationOrigin: text("automation_origin", {
    mode: "json",
  }).$type<AutomationOrigin>(),
});

export type Monitor = typeof monitors.$inferSelect;
export type Evaluation = typeof evaluations.$inferSelect;
export type Action = typeof actions.$inferSelect;

export class SupervisionStore {
  readonly db;
  readonly scheduler;
  private readonly sqlite;

  constructor(directory: string, scope: string, now?: () => number) {
    this.sqlite = openPrivateDatabase(directory, "supervision.sqlite3");
    try {
      this.sqlite.pragma("busy_timeout = 5000");
      this.sqlite.pragma("journal_mode = WAL");
      this.sqlite.pragma("synchronous = FULL");
      this.sqlite.pragma("foreign_keys = ON");
      this.sqlite
        .transaction(() => {
          const version = this.sqlite.pragma("user_version", { simple: true });
          if (
            version === 5 ||
            version === 6 ||
            version === 7 ||
            version === 8 ||
            version === 9
          )
            return;
          if (
            version !== 0 &&
            version !== 1 &&
            version !== 2 &&
            version !== 3 &&
            version !== 4
          )
            throw new Error("Unsupported supervision database version.");
          if (version === 1) {
            this.sqlite.exec(`
              ALTER TABLE watches ADD COLUMN cursor TEXT;
              ALTER TABLE watches ADD COLUMN version INTEGER NOT NULL DEFAULT 0;
              ALTER TABLE observations RENAME TO observations_v1;
              CREATE TABLE observations (sequence INTEGER PRIMARY KEY AUTOINCREMENT,
                id TEXT NOT NULL UNIQUE, monitor_id TEXT NOT NULL REFERENCES monitors(id),
                watch_id TEXT NOT NULL REFERENCES watches(id), source_key TEXT NOT NULL DEFAULT 'once',
                outcome TEXT NOT NULL, data TEXT NOT NULL, recorded_at INTEGER NOT NULL,
                evaluation_id TEXT REFERENCES evaluations(id), UNIQUE(watch_id, source_key));
              INSERT INTO observations (sequence, id, monitor_id, watch_id, outcome, data, recorded_at, evaluation_id)
                SELECT sequence, id, monitor_id, watch_id, outcome, data, recorded_at, evaluation_id FROM observations_v1;
              DROP TABLE observations_v1;
              CREATE INDEX observations_by_monitor ON observations(monitor_id, evaluation_id, sequence);
            `);
          }
          if (version === 1 || version === 2) {
            this.sqlite.exec(`
              ALTER TABLE watches ADD COLUMN schedule_id TEXT;
            `);
          }
          if (version !== 0) {
            if (version !== 4)
              this.sqlite.exec(
                "ALTER TABLE evaluations ADD COLUMN authority_digest TEXT",
              );
            this.sqlite.exec(`
              ALTER TABLE evaluations ADD COLUMN lineage_digest TEXT;
              PRAGMA user_version = 5;
            `);
            return;
          }
          this.sqlite.exec(`
          CREATE TABLE monitors (sequence INTEGER PRIMARY KEY AUTOINCREMENT,
            id TEXT NOT NULL UNIQUE, scope TEXT NOT NULL, key TEXT NOT NULL, digest TEXT NOT NULL,
            state TEXT NOT NULL, revision INTEGER NOT NULL, generation INTEGER NOT NULL,
            supervisor_id TEXT, evaluations INTEGER NOT NULL, current_id TEXT,
            progress TEXT NOT NULL, memory TEXT NOT NULL, error TEXT, UNIQUE(scope, key));
          CREATE INDEX monitors_by_scope ON monitors(scope, sequence);
          CREATE TABLE mandate_revisions (monitor_id TEXT NOT NULL REFERENCES monitors(id),
            revision INTEGER NOT NULL, mandate TEXT NOT NULL, PRIMARY KEY(monitor_id, revision));
          CREATE TABLE watches (id TEXT PRIMARY KEY NOT NULL, monitor_id TEXT NOT NULL REFERENCES monitors(id),
            target TEXT NOT NULL, active INTEGER NOT NULL, cursor TEXT, version INTEGER NOT NULL DEFAULT 0,
            schedule_id TEXT);
          CREATE INDEX watches_by_monitor ON watches(monitor_id, active);
          CREATE TABLE evaluations (id TEXT PRIMARY KEY NOT NULL, monitor_id TEXT NOT NULL REFERENCES monitors(id),
            revision INTEGER NOT NULL, generation INTEGER NOT NULL, phase TEXT NOT NULL,
            conversation_id TEXT, turn_id TEXT, prompt TEXT NOT NULL, authority_digest TEXT, lineage_digest TEXT,
            checkpoint TEXT, outcome TEXT,
            FOREIGN KEY(monitor_id, revision) REFERENCES mandate_revisions(monitor_id, revision));
          CREATE INDEX evaluations_by_monitor ON evaluations(monitor_id);
          CREATE TABLE observations (sequence INTEGER PRIMARY KEY AUTOINCREMENT,
            id TEXT NOT NULL UNIQUE, monitor_id TEXT NOT NULL REFERENCES monitors(id),
            watch_id TEXT NOT NULL REFERENCES watches(id), source_key TEXT NOT NULL DEFAULT 'once',
            outcome TEXT NOT NULL, data TEXT NOT NULL, recorded_at INTEGER NOT NULL,
            evaluation_id TEXT REFERENCES evaluations(id), UNIQUE(watch_id, source_key));
          CREATE INDEX observations_by_monitor ON observations(monitor_id, evaluation_id, sequence);
          CREATE TABLE actions (id TEXT PRIMARY KEY NOT NULL, monitor_id TEXT NOT NULL REFERENCES monitors(id),
            evaluation_id TEXT NOT NULL REFERENCES evaluations(id), digest TEXT NOT NULL, input TEXT NOT NULL, receipt TEXT);
          CREATE INDEX actions_by_evaluation ON actions(evaluation_id);
          CREATE TABLE activity (sequence INTEGER PRIMARY KEY AUTOINCREMENT,
            monitor_id TEXT NOT NULL REFERENCES monitors(id), kind TEXT NOT NULL, data TEXT NOT NULL, recorded_at INTEGER NOT NULL);
          CREATE INDEX activity_by_monitor ON activity(monitor_id, sequence);
          PRAGMA user_version = 5;
        `);
        })
        .immediate();
      this.db = drizzle(this.sqlite);
      this.transaction(() => {
        this.sqlite.exec(`
        CREATE TABLE IF NOT EXISTS revision_approvals (
          scope TEXT NOT NULL, key TEXT NOT NULL, authority TEXT NOT NULL,
          request_digest TEXT NOT NULL, approval_id TEXT NOT NULL, PRIMARY KEY(scope, key)
        );
        CREATE TABLE IF NOT EXISTS operator_requests (
          scope TEXT NOT NULL, key TEXT NOT NULL, digest TEXT NOT NULL,
          monitor_id TEXT NOT NULL REFERENCES monitors(id),
          revision INTEGER NOT NULL, generation INTEGER NOT NULL, PRIMARY KEY(scope, key)
        );
        CREATE TABLE IF NOT EXISTS monitor_links (
          child_id TEXT PRIMARY KEY REFERENCES monitors(id), parent_id TEXT NOT NULL REFERENCES monitors(id),
          evaluation_id TEXT NOT NULL REFERENCES evaluations(id), digest TEXT NOT NULL, CHECK(child_id <> parent_id)
        );
        CREATE INDEX IF NOT EXISTS monitor_links_by_parent ON monitor_links(parent_id);
        CREATE INDEX IF NOT EXISTS supervision_wakes_by_time ON observations(monitor_id, outcome, recorded_at);
        CREATE INDEX IF NOT EXISTS monitor_links_by_evaluation ON monitor_links(evaluation_id);
        CREATE TABLE IF NOT EXISTS action_receipt_checks (
          action_id TEXT PRIMARY KEY NOT NULL REFERENCES actions(id),
          check_after INTEGER NOT NULL,
          continue_checkpoint INTEGER NOT NULL CHECK(continue_checkpoint IN (0,1))
        );
        CREATE INDEX IF NOT EXISTS action_receipt_checks_due ON action_receipt_checks(check_after, action_id);
        CREATE TABLE IF NOT EXISTS launch_approvals (
          evaluation_id TEXT PRIMARY KEY NOT NULL REFERENCES evaluations(id),
          authority TEXT NOT NULL, intent_digest TEXT NOT NULL, approval_id TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS evaluation_approvals (
          evaluation_id TEXT PRIMARY KEY NOT NULL REFERENCES evaluations(id),
          authority TEXT NOT NULL, intent_digest TEXT NOT NULL, approval_id TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS action_admissions (
          action_id TEXT PRIMARY KEY NOT NULL REFERENCES actions(id),
          dispatch_started INTEGER NOT NULL CHECK(dispatch_started IN (0,1))
        );
        CREATE TABLE IF NOT EXISTS action_approvals (
          action_id TEXT PRIMARY KEY NOT NULL REFERENCES actions(id),
          authority TEXT NOT NULL, request_digest TEXT NOT NULL, approval_id TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS human_escalation_checks (
          action_id TEXT PRIMARY KEY NOT NULL REFERENCES actions(id),
          check_after INTEGER NOT NULL, deadline_at INTEGER, acknowledged_at INTEGER,
          fallback_message_id INTEGER, policy_decision_id TEXT, approval_id TEXT,
          fallback_started INTEGER NOT NULL DEFAULT 0, status TEXT NOT NULL DEFAULT 'waiting'
        );
        CREATE INDEX IF NOT EXISTS human_escalation_checks_due ON human_escalation_checks(status, check_after);
        CREATE TABLE IF NOT EXISTS workflow_control_targets (
          action_id TEXT PRIMARY KEY NOT NULL REFERENCES actions(id), target TEXT
        );
        CREATE TABLE IF NOT EXISTS work_reassignment_versions (
          action_id TEXT PRIMARY KEY NOT NULL REFERENCES actions(id), work_version INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS activity_recorded_action
          ON activity(monitor_id, json_extract(data, '$.actionId'), sequence)
          WHERE kind = 'action_recorded';
        `);
        if (this.sqlite.pragma("user_version", { simple: true }) === 5) {
          this.sqlite
            .prepare(`
            INSERT INTO action_receipt_checks (action_id, check_after, continue_checkpoint)
            SELECT actions.id, 0, COALESCE(evaluations.phase = 'settled'
              AND evaluations.outcome = 'completed' AND evaluations.checkpoint IS NOT NULL
              AND monitors.state = 'needs_input' AND monitors.error = ?
              AND monitors.revision = evaluations.revision AND monitors.generation = evaluations.generation, 0)
            FROM actions JOIN evaluations ON evaluations.id = actions.evaluation_id
              JOIN monitors ON monitors.id = actions.monitor_id
            WHERE evaluations.phase IN ('settled','revoked')
              AND (actions.receipt IS NULL OR json_extract(actions.receipt, '$.status') IN ('pending','uncertain'))
          `)
            .run(unconfirmedAction);
          this.sqlite.pragma("user_version = 6");
        }
        if (this.sqlite.pragma("user_version", { simple: true }) === 6) {
          // Older transient errors had no target identity. Their activity is retained.
          this.sqlite.exec(`
            ALTER TABLE watches ADD COLUMN error TEXT;
            UPDATE monitors SET error = NULL WHERE error LIKE 'Supervision could not reconcile its owner (%).';
            PRAGMA user_version = 7;
          `);
        }
        if (this.sqlite.pragma("user_version", { simple: true }) === 7) {
          // Earlier releases stopped at uncertainty even when Runner could resume that job.
          this.sqlite.exec(`
            CREATE INDEX IF NOT EXISTS observations_by_monitor_source ON observations(monitor_id, source_key);
            UPDATE observations AS o SET source_key = json_array(
              'workflow_job', json_extract(w.target, '$.key'), json_extract(w.target, '$.jobId'),
              json_extract(o.data, '$.status_sequence')
            ) FROM watches w WHERE w.id = o.watch_id AND o.source_key = 'once'
              AND json_extract(w.target, '$.kind') = 'workflow_job'
              AND json_extract(o.data, '$.id') = json_extract(w.target, '$.jobId')
              AND json_type(o.data, '$.status_sequence') = 'integer'
              AND json_extract(o.data, '$.status_sequence') > 0;
            WITH resumable AS (
              SELECT w.id, json_extract(w.target, '$.jobId') AS job_id,
                json_extract(o.data, '$.status_sequence') AS status_sequence
              FROM watches w JOIN monitors m ON m.id = w.monitor_id
              JOIN observations o ON o.id = (
                SELECT id FROM observations WHERE watch_id = w.id ORDER BY sequence DESC LIMIT 1
              )
              WHERE w.active = 0 AND json_extract(w.target, '$.kind') = 'workflow_job'
                AND m.state NOT IN ('completed', 'cancelled') AND o.outcome = 'uncertain'
                AND json_extract(o.data, '$.id') = json_extract(w.target, '$.jobId')
                AND json_type(o.data, '$.status_sequence') = 'integer'
                AND json_extract(o.data, '$.status_sequence') > 0
                AND NOT EXISTS (
                  SELECT 1 FROM activity removed, json_each(removed.data, '$.ids') selected
                  WHERE removed.monitor_id = w.monitor_id AND removed.kind = 'watches_removed'
                    AND selected.value = w.id AND removed.sequence > COALESCE((
                      SELECT MAX(a.sequence) FROM activity a WHERE a.monitor_id = w.monitor_id
                        AND a.kind = 'observed' AND json_extract(a.data, '$.evidenceId') = o.id
                    ), 0)
                )
            )
            UPDATE watches SET active = 1, cursor = json_object('dataset', resumable.job_id, 'position', resumable.status_sequence),
              version = version + 1 FROM resumable WHERE watches.id = resumable.id;
            PRAGMA user_version = 8;
          `);
        }
        const upgraded =
          this.sqlite.pragma("user_version", { simple: true }) === 8;
        if (upgraded) {
          this.sqlite.exec(`
            ALTER TABLE monitors ADD COLUMN automation_origin TEXT;
            ALTER TABLE monitors ADD COLUMN evaluation_origin TEXT;
            ALTER TABLE observations ADD COLUMN automation_origin TEXT;
            ALTER TABLE evaluations ADD COLUMN automation_origin TEXT;
            ALTER TABLE operator_requests ADD COLUMN automation_origin TEXT;
            PRAGMA user_version = 9;
          `);
        }
        this.sqlite.exec(`CREATE TABLE IF NOT EXISTS supervision_mandate_grants (
          monitor_id TEXT NOT NULL REFERENCES monitors(id), revision INTEGER NOT NULL,
          project_authority TEXT NOT NULL, decision_id TEXT NOT NULL UNIQUE,
          PRIMARY KEY(monitor_id, revision)
        );
        CREATE TABLE IF NOT EXISTS supervision_replay_owners (
          monitor_id TEXT NOT NULL REFERENCES monitors(id),
          operation TEXT NOT NULL, request_key TEXT NOT NULL,
          policy_identity TEXT NOT NULL, decision_id TEXT NOT NULL,
          PRIMARY KEY(monitor_id, operation, request_key)
        )`);
        installOperationFeed(
          this.sqlite,
          "monitors",
          {
            scope: "NEW.scope",
            route: "'supervision'",
            kind: "'supervision'",
            key: "NEW.id",
            evidence: `json_object('id', NEW.id, 'key', NEW.key, 'state', NEW.state, 'revision', NEW.revision,
          'generation', NEW.generation, 'evaluationId', NEW.current_id, 'conversationId', NEW.supervisor_id,
          'automationOrigin', json(NEW.automation_origin), 'evaluationOrigin', json(NEW.evaluation_origin))`,
          },
          upgraded,
        );
        if (upgraded)
          this.sqlite.exec(`CREATE INDEX IF NOT EXISTS supervision_operation_by_key
            ON operation_feed(scope, route, operation_key, sequence);`);
        this.sqlite.exec(`CREATE TABLE IF NOT EXISTS human_deliveries (
          id TEXT PRIMARY KEY, scope TEXT NOT NULL, action_id TEXT NOT NULL,
          monitor_id TEXT NOT NULL, evaluation_id TEXT NOT NULL, primary_id TEXT,
          route TEXT NOT NULL, message_id INTEGER NOT NULL CHECK(message_id > 0),
          acknowledged_at INTEGER, automation_origin TEXT
        );
        CREATE INDEX IF NOT EXISTS human_deliveries_receipt
          ON human_deliveries(scope, route, message_id);`);
        if (
          !this.sqlite
            .prepare(
              "SELECT 1 FROM sqlite_schema WHERE name = 'human_deliveries_operation_insert'",
            )
            .get()
        )
          this.sqlite.exec(`INSERT OR IGNORE INTO human_deliveries (
            id, scope, action_id, monitor_id, evaluation_id, primary_id, route,
            message_id, acknowledged_at, automation_origin
          )
          WITH accepted AS (
            SELECT a.id, a.monitor_id, a.evaluation_id, m.scope, e.automation_origin,
              json_extract(a.receipt, '$.messageId') AS message_id,
              json_extract(r.mandate, '$.humanEscalation.dataset') AS primary_route,
              json_extract(r.mandate, '$.humanEscalationFallback.target.dataset') AS fallback_route,
              c.acknowledged_at, c.fallback_message_id
            FROM actions a JOIN monitors m ON m.id = a.monitor_id
            JOIN evaluations e ON e.id = a.evaluation_id AND e.monitor_id = a.monitor_id
            JOIN mandate_revisions r ON r.monitor_id = a.monitor_id AND r.revision = e.revision
            LEFT JOIN human_escalation_checks c ON c.action_id = a.id
            WHERE json_extract(a.receipt, '$.kind') = 'human_escalation'
              AND json_extract(a.receipt, '$.status') = 'completed'
              AND json_extract(a.receipt, '$.operationId') = a.id
              AND json_type(a.receipt, '$.messageId') = 'integer'
          )
          SELECT 'human-delivery:' || id, scope, id, monitor_id, evaluation_id, NULL,
            primary_route, message_id, acknowledged_at, automation_origin FROM accepted
          WHERE primary_route IS NOT NULL AND message_id > 0
          UNION ALL
          SELECT 'human-delivery:' || id || ':fallback', scope, id, monitor_id, evaluation_id,
            'human-delivery:' || id, fallback_route, fallback_message_id, NULL, automation_origin FROM accepted
          WHERE primary_route IS NOT NULL AND message_id > 0
            AND fallback_route IS NOT NULL AND fallback_message_id > 0;`);
        installOperationFeed(this.sqlite, "human_deliveries", {
          scope: "NEW.scope",
          route: "'supervision'",
          kind: "'human-delivery'",
          key: "NEW.id",
          evidence: `json_object('id', NEW.id, 'actionId', NEW.action_id,
            'monitorId', NEW.monitor_id, 'evaluationId', NEW.evaluation_id,
            'primaryId', NEW.primary_id, 'route', NEW.route, 'messageId', NEW.message_id,
            'acknowledgedAt', NEW.acknowledged_at, 'automationOrigin', json(NEW.automation_origin))`,
        });
      });
      this.scheduler = new AutomationScheduler(this.sqlite, scope, now);
    } catch (error) {
      this.sqlite.close();
      throw error;
    }
  }

  retainMandateGrant(
    id: string,
    revision: number,
    authority: string,
    decision: string,
  ) {
    this.sqlite
      .prepare(`INSERT INTO supervision_mandate_grants
      (monitor_id, revision, project_authority, decision_id) VALUES (?, ?, ?, ?)`)
      .run(id, revision, authority, decision);
  }

  mandateGrant(id: string) {
    return this.sqlite
      .prepare<
        [string],
        { revision: number; authority: string; decisionId: string }
      >(`
      SELECT revision, project_authority AS authority, decision_id AS decisionId FROM supervision_mandate_grants
      WHERE monitor_id = ? ORDER BY revision DESC LIMIT 1`)
      .get(id);
  }

  retainReplayOwner(
    id: string,
    operation: string,
    key: string,
    authority: string,
    decision: string,
  ) {
    this.sqlite
      .prepare(`INSERT INTO supervision_replay_owners
      (monitor_id, operation, request_key, policy_identity, decision_id) VALUES (?, ?, ?, ?, ?)`)
      .run(id, operation, key, authority, decision);
  }

  replayOwner(id: string, operation: string, key: string) {
    return this.sqlite
      .prepare<
        [string, string, string],
        { authority: string; decisionId: string }
      >(`
      SELECT policy_identity AS authority, decision_id AS decisionId FROM supervision_replay_owners
      WHERE monitor_id = ? AND operation = ? AND request_key = ?`)
      .get(id, operation, key);
  }

  transaction<T>(run: () => T): T {
    return this.sqlite.transaction(run).immediate();
  }

  operationChanges(scope: string, after: number, limit: number) {
    return readOperationFeed(
      this.sqlite,
      { scope, id: "supervision" },
      after,
      limit,
    );
  }

  operationSequence(scope: string, id: string) {
    const row = this.sqlite
      .prepare(`SELECT sequence FROM operation_feed
        WHERE scope = ? AND route = 'supervision' AND operation_key = ?
        ORDER BY sequence DESC LIMIT 1`)
      .get(scope, id) as { sequence: number } | undefined;
    return row?.sequence;
  }

  close() {
    this.sqlite.close();
  }
}

import type { JobControlTarget } from "@conductor/runner";
