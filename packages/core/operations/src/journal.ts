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
import { isAbsolute, join, resolve } from "node:path";
import Database from "better-sqlite3";
import { and, asc, eq, gt, inArray, isNotNull, sql } from "drizzle-orm";
import { drizzle } from "drizzle-orm/better-sqlite3";
import { integer, sqliteTable, text, unique } from "drizzle-orm/sqlite-core";
import { z } from "zod";
import {
  type AutomationOrigin,
  automationOriginSchema,
} from "./automation-origin.js";
import { installOperationFeed, readOperationFeed } from "./feed.js";
import { operationPageSchema } from "./observation.js";
import type { UsageEstimate } from "./sentinel.js";
import { verifyWindowsJournalAccess } from "./windows-access.js";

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
export const runnerIncidentWatchKind = "runner-budget-incident";
type OwnerReservation = OwnerRoute & { ownerKey?: string };
export type Admission = {
  digest: string;
  parentOperationId?: string;
  automationOrigin?: AutomationOrigin;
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
    policyDecisionId: text("policy_decision_id"),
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

type WorkflowControlOrigin = {
  controlId: string;
  control: string;
  origin: string;
  appliedSequence: number | null;
  confirmed: number;
};

function exactOwnerRecord(id: string, scope: string, owner: OwnerRoute) {
  return and(
    eq(operations.id, id),
    eq(operations.scope, scope),
    eq(operations.owner, owner.owner),
    eq(operations.route, owner.route),
  );
}

type RunAdmission = {
  key: string;
  decisionId: string | null;
  closed: number;
  rejected: number;
  usageEstimate: string | null;
  meteringBinding: string | null;
  queueTicket: string | null;
  runnerAuthority: string | null;
  budgetOperation: "runner.child.run" | null;
};

type IncidentControl = {
  action: "hold" | "cancel";
  attemptId: string;
  decisionId: string | null;
};
export type IncidentNotice = {
  cursor: number;
  key: string;
  incidentId: string;
  runDecisionId: string;
  route: string;
  content: string;
  state:
    | "queued"
    | "sending"
    | "checking_receipt"
    | "delivered"
    | "retired"
    | "denied";
  policyApprovalId: string | null;
  ownerApprovalId: string | null;
  decisionId: string | null;
  receiptId: number | null;
};
const incidentNoticeProjection = `notice.rowid AS cursor, notice.notice_key AS key,
  notice.incident_id AS incidentId, notice.run_decision_id AS runDecisionId, notice.route,
  notice.content, notice.state, notice.policy_approval_id AS policyApprovalId,
  notice.owner_approval_id AS ownerApprovalId, notice.decision_id AS decisionId,
  notice.receipt_id AS receiptId`;

export function openPrivateDatabase(
  directory: string,
  filename: string,
  { readOnly = false } = {},
): Database.Database {
  if (!isAbsolute(directory))
    throw new Error("Use an absolute operation directory.");
  if (!/^[a-z0-9-]+\.sqlite3$/u.test(filename))
    throw new Error("Use a local SQLite file name.");
  if (!readOnly) mkdirSync(directory, { recursive: true, mode: 0o700 });
  if (process.platform === "win32")
    verifyWindowsJournalAccess(resolve(directory), filename);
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
    (readOnly ? constants.O_RDONLY : constants.O_CREAT | constants.O_RDWR) |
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
  return new Database(path, { readonly: readOnly, fileMustExist: readOnly });
}

export class OperationJournal {
  private readonly sqlite: Database.Database;
  private readonly db;

  constructor(directory: string, { readOnly = false } = {}) {
    this.sqlite = openPrivateDatabase(directory, "operations.sqlite3", {
      readOnly,
    });
    try {
      this.sqlite.pragma("busy_timeout = 5000");
      if (readOnly) {
        this.db = drizzle(this.sqlite);
        return;
      }
      this.sqlite.pragma("journal_mode = WAL");
      this.sqlite.pragma("synchronous = FULL");
      this.sqlite.pragma("foreign_keys = ON");
      this.sqlite
        .transaction(() => {
          const version = this.sqlite.pragma("user_version", { simple: true });
          if (version === 14) return;
          if (typeof version !== "number" || version < 0 || version > 14)
            throw new Error("Unsupported operation database version.");
          if (version === 0)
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
          if (version < 2)
            this.sqlite.exec(`
            ALTER TABLE operations ADD COLUMN policy_decision_id TEXT;
            PRAGMA user_version = 2;
          `);
          if (version < 3)
            this.sqlite.exec(`
            CREATE TABLE operation_run_admissions (
              operation_id TEXT PRIMARY KEY NOT NULL REFERENCES operations(id),
              admission_key TEXT NOT NULL UNIQUE,
              decision_id TEXT UNIQUE,
              closed INTEGER NOT NULL DEFAULT 0
            );
            PRAGMA user_version = 3;
          `);
          if (version < 4)
            this.sqlite.exec(`
            ALTER TABLE operation_run_admissions ADD COLUMN rejected INTEGER NOT NULL DEFAULT 0;
            PRAGMA user_version = 4;
          `);
          if (version < 5)
            this.sqlite.exec(`
            CREATE TABLE operation_control_approvals (
              operation_id TEXT NOT NULL REFERENCES operations(id),
              intent_digest TEXT NOT NULL,
              approval_id TEXT NOT NULL,
              PRIMARY KEY (operation_id, intent_digest)
            );
            PRAGMA user_version = 5;
          `);
          if (version < 6)
            this.sqlite.exec(`
            CREATE TABLE operation_incident_controls (
              operation_id TEXT NOT NULL REFERENCES operations(id),
              incident_id TEXT NOT NULL,
              action TEXT NOT NULL CHECK (action IN ('hold', 'cancel')),
              attempt_id TEXT NOT NULL,
              decision_id TEXT,
              PRIMARY KEY (operation_id, incident_id)
            );
            PRAGMA user_version = 6;
          `);
          if (version < 7)
            this.sqlite.exec(`
            ALTER TABLE operation_run_admissions ADD COLUMN usage_estimate TEXT;
            PRAGMA user_version = 7;
          `);
          if (version < 8)
            this.sqlite.exec(`
            CREATE TABLE operation_incident_notices (
              notice_key TEXT PRIMARY KEY NOT NULL,
              operation_id TEXT NOT NULL REFERENCES operations(id),
              incident_id TEXT NOT NULL,
              run_decision_id TEXT NOT NULL,
              route TEXT NOT NULL,
              content TEXT NOT NULL,
              state TEXT NOT NULL DEFAULT 'queued'
                CHECK (state IN ('queued', 'sending', 'checking_receipt', 'delivered', 'retired', 'denied')),
              policy_approval_id TEXT,
              owner_approval_id TEXT,
              decision_id TEXT,
              receipt_id INTEGER,
              UNIQUE (operation_id, incident_id),
              CHECK ((state = 'delivered') = (receipt_id IS NOT NULL))
            );
            CREATE INDEX pending_incident_notices ON operation_incident_notices (route, operation_id)
              WHERE state IN ('queued', 'sending', 'checking_receipt');
            PRAGMA user_version = 8;
          `);
          if (version < 9)
            this.sqlite.exec(`
            ALTER TABLE operation_run_admissions ADD COLUMN runner_authority TEXT;
            PRAGMA user_version = 9;
          `);
          if (version < 10)
            this.sqlite.exec(`
            CREATE TABLE runner_incident_sources (
              scope TEXT NOT NULL, route TEXT NOT NULL, authority TEXT NOT NULL, home TEXT NOT NULL,
              PRIMARY KEY (scope, route), UNIQUE (authority, home)
            );
            PRAGMA user_version = 10;
          `);
          if (version < 11)
            this.sqlite.exec(`
            ALTER TABLE operation_run_admissions ADD COLUMN runner_budget_operation TEXT
              CHECK (runner_budget_operation = 'runner.child.run');
            PRAGMA user_version = 11;
          `);
          if (version < 12)
            this.sqlite.exec(`
            ALTER TABLE operation_run_admissions ADD COLUMN metering_binding TEXT;
            PRAGMA user_version = 12;
          `);
          if (version < 13)
            this.sqlite.exec(`
            ALTER TABLE operation_run_admissions ADD COLUMN queue_ticket TEXT;
            PRAGMA user_version = 13;
          `);
          this.sqlite.exec(`
            CREATE TABLE operation_automation_origins (
              operation_id TEXT PRIMARY KEY NOT NULL REFERENCES operations(id),
              origin TEXT NOT NULL
            );
            PRAGMA user_version = 14;
          `);
        })
        .immediate();
      this.sqlite
        .transaction(() => {
          this.sqlite.exec(`
            CREATE TABLE IF NOT EXISTS operation_workflow_control_origins (
              operation_id TEXT NOT NULL REFERENCES operations(id),
              control_id TEXT NOT NULL, control TEXT NOT NULL, origin TEXT NOT NULL,
              applied_sequence INTEGER, confirmed INTEGER NOT NULL DEFAULT 0,
              PRIMARY KEY(operation_id, control_id)
            );
            CREATE TABLE IF NOT EXISTS operation_control_dispatches (
              operation_id TEXT NOT NULL REFERENCES operations(id),
              intent_digest TEXT NOT NULL,
              authority TEXT NOT NULL, decision_id TEXT NOT NULL,
              PRIMARY KEY(operation_id, intent_digest, authority)
            );
            CREATE TABLE IF NOT EXISTS operation_submission_authorities (
              operation_id TEXT PRIMARY KEY NOT NULL REFERENCES operations(id),
              authority TEXT NOT NULL
            );
          `);
          installOperationFeed(this.sqlite, "operations", {
            scope: "NEW.scope",
            route: "NEW.route",
            kind: "NEW.kind",
            key: "NEW.operation_key",
            evidence: `json_object('key', NEW.operation_key, 'operationId', NEW.id,
          'ownerKey', NEW.owner_key, 'jobId', NEW.external_id, 'parentOperationId', NEW.parent_operation_id,
          'cancellationRequested', NEW.cancellation_requested)`,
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
      .where(exactOwnerRecord(id, scope, owner))
      .get();
  }

  workflowAdmissionMetadata(id: string, scope: string, route: string) {
    return this.workflowAdmissionMetadataSet([id], scope, route)[0];
  }

  workflowAdmissionMetadataSet(
    ids: readonly string[],
    scope: string,
    route: string,
  ) {
    return this.db
      .select({
        operationId: operations.id,
        sourceScope: operations.scope,
        route: operations.route,
        revision: operations.revision,
        ownerBound: isNotNull(operations.externalId).mapWith(Boolean),
        cancellationRequested: operations.cancellationRequested,
      })
      .from(operations)
      .where(
        and(
          inArray(operations.id, ids),
          eq(operations.scope, scope),
          eq(operations.owner, "runner"),
          eq(operations.route, route),
          eq(operations.kind, "workflow"),
        ),
      )
      .orderBy(asc(operations.id))
      .all();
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
      } else {
        if (intent.parentOperationId) {
          const parent = this.db
            .select({ scope: operations.scope })
            .from(operations)
            .where(eq(operations.id, intent.parentOperationId))
            .get();
          if (parent?.scope !== identity.scope)
            throw new Error("The parent operation is outside this scope.");
        }
        record = this.update(record, {
          digest: intent.digest,
          parentOperationId: intent.parentOperationId ?? null,
        });
      }
      if (intent.automationOrigin) {
        const origin = JSON.stringify(
          automationOriginSchema.parse(intent.automationOrigin),
        );
        const retained = this.automationOrigin(record.id);
        if (retained && JSON.stringify(retained) !== origin)
          throw Object.assign(
            new Error(
              "The operation already has a different automation origin.",
            ),
            { code: "conflict" },
          );
        if (!retained)
          this.sqlite
            .prepare(
              `INSERT INTO operation_automation_origins (operation_id, origin) VALUES (?, ?)`,
            )
            .run(record.id, origin);
      }
      return record;
    });
  }

  automationOrigin(operationId: string) {
    const row = this.sqlite
      .prepare<[string], { origin: string }>(
        "SELECT origin FROM operation_automation_origins WHERE operation_id = ?",
      )
      .get(operationId);
    return row
      ? automationOriginSchema.parse(JSON.parse(row.origin))
      : undefined;
  }

  workflowControlOrigin(record: OperationRecord, controlId: string) {
    return this.sqlite
      .prepare<[string, string], WorkflowControlOrigin>(`
        SELECT control_id AS controlId, control, origin, applied_sequence AS appliedSequence, confirmed
        FROM operation_workflow_control_origins WHERE operation_id = ? AND control_id = ?
      `)
      .get(record.id, controlId);
  }

  workflowControlOrigins(record: OperationRecord, sequence: number) {
    return this.sqlite
      .prepare<[string, number], WorkflowControlOrigin>(`
        SELECT control_id AS controlId, control, origin, applied_sequence AS appliedSequence, confirmed
        FROM operation_workflow_control_origins
        WHERE operation_id = ? AND (confirmed = 0 OR applied_sequence <= ?)
        ORDER BY applied_sequence, control_id
      `)
      .all(record.id, sequence);
  }

  retainWorkflowControlOrigin(
    record: OperationRecord,
    controlId: string,
    control: string,
    origin: AutomationOrigin,
  ) {
    return this.sqlite
      .transaction(() => {
        const encoded = JSON.stringify(automationOriginSchema.parse(origin));
        this.sqlite
          .prepare(`
        INSERT INTO operation_workflow_control_origins(operation_id, control_id, control, origin)
        VALUES (?, ?, ?, ?) ON CONFLICT(operation_id, control_id) DO NOTHING
      `)
          .run(record.id, controlId, control, encoded);
        const saved = this.workflowControlOrigin(record, controlId);
        if (!saved || saved.control !== control || saved.origin !== encoded)
          throw Object.assign(
            new Error(
              "The workflow control already has a different intent or origin.",
            ),
            { code: "conflict" },
          );
        return saved;
      })
      .immediate();
  }

  confirmWorkflowControlOrigin(
    record: OperationRecord,
    controlId: string,
    sequence: number | null,
  ) {
    this.sqlite
      .transaction(() => {
        this.sqlite
          .prepare(`
        UPDATE operation_workflow_control_origins SET confirmed = 1, applied_sequence = ?
        WHERE operation_id = ? AND control_id = ? AND confirmed = 0
      `)
          .run(sequence, record.id, controlId);
        if (
          this.workflowControlOrigin(record, controlId)?.appliedSequence !==
          sequence
        )
          throw Object.assign(
            new Error("Runner returned a different workflow control sequence."),
            { code: "conflict" },
          );
      })
      .immediate();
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

  recordPolicyDecision(record: OperationRecord, policyDecisionId: string) {
    return this.sqlite
      .transaction(() => {
        const current = this.lookup(record);
        if (!current || current.id !== record.id)
          throw new Error("Unknown admitted operation.");
        if (
          current.externalId !== null ||
          current.cancellationRequested ||
          current.policyDecisionId === policyDecisionId
        ) {
          return current;
        }
        return this.update(current, { policyDecisionId });
      })
      .immediate();
  }

  controlApproval(record: OperationRecord, intentDigest: string) {
    return this.sqlite
      .prepare<[string, string], { approvalId: string }>(`
      SELECT approval_id AS approvalId FROM operation_control_approvals
      WHERE operation_id = ? AND intent_digest = ?
    `)
      .get(record.id, intentDigest)?.approvalId;
  }

  submissionAuthority(record: OperationRecord, authority?: string) {
    if (authority)
      this.sqlite
        .prepare(`INSERT OR IGNORE INTO operation_submission_authorities
          (operation_id, authority) VALUES (?, ?)`)
        .run(record.id, authority);
    return this.sqlite
      .prepare<[string], { authority: string }>(`SELECT authority
        FROM operation_submission_authorities WHERE operation_id = ?`)
      .get(record.id)?.authority;
  }

  controlDispatch(
    record: OperationRecord,
    intentDigest: string,
    authority: string,
  ) {
    return this.sqlite
      .prepare<[string, string, string], { decisionId: string }>(`
      SELECT decision_id AS decisionId FROM operation_control_dispatches
      WHERE operation_id = ? AND intent_digest = ? AND authority = ?
    `)
      .get(record.id, intentDigest, authority)?.decisionId;
  }

  rememberControlDispatch(
    record: OperationRecord,
    intentDigest: string,
    authority: string,
    decisionId: string,
  ) {
    this.sqlite
      .prepare(`
      INSERT OR IGNORE INTO operation_control_dispatches
        (operation_id, intent_digest, authority, decision_id)
      VALUES (?, ?, ?, ?)
    `)
      .run(record.id, intentDigest, authority, decisionId);
  }

  rememberControlApproval(
    record: OperationRecord,
    intentDigest: string,
    approvalId: string,
    replacedApprovalId?: string,
  ) {
    if (replacedApprovalId !== undefined) {
      this.sqlite
        .prepare(`
        UPDATE operation_control_approvals SET approval_id = ?
        WHERE operation_id = ? AND intent_digest = ? AND approval_id = ?
      `)
        .run(approvalId, record.id, intentDigest, replacedApprovalId);
      return;
    }
    this.sqlite
      .prepare(`
      INSERT INTO operation_control_approvals(operation_id, intent_digest, approval_id)
      VALUES (?, ?, ?) ON CONFLICT(operation_id, intent_digest) DO NOTHING
    `)
      .run(record.id, intentDigest, approvalId);
  }

  forgetControlApproval(
    record: OperationRecord,
    intentDigest: string,
    approvalId: string,
  ) {
    this.sqlite
      .prepare(`
      DELETE FROM operation_control_approvals
      WHERE operation_id = ? AND intent_digest = ? AND approval_id = ?
    `)
      .run(record.id, intentDigest, approvalId);
  }

  incidentControl(record: OperationRecord, incidentId: string) {
    return this.sqlite
      .prepare<[string, string], IncidentControl>(`
      SELECT action, attempt_id AS attemptId, decision_id AS decisionId
      FROM operation_incident_controls WHERE operation_id = ? AND incident_id = ?
    `)
      .get(record.id, incidentId);
  }

  openIncidentControl(
    record: OperationRecord,
    incidentId: string,
    action: IncidentControl["action"],
    attemptId: string,
  ) {
    this.sqlite
      .prepare(`
      INSERT INTO operation_incident_controls(operation_id, incident_id, action, attempt_id)
      VALUES (?, ?, ?, ?) ON CONFLICT(operation_id, incident_id) DO NOTHING
    `)
      .run(record.id, incidentId, action, attemptId);
    const control = this.incidentControl(record, incidentId);
    if (!control) throw new Error("The incident control was not retained.");
    return control;
  }

  recordIncidentDecision(
    record: OperationRecord,
    incidentId: string,
    decisionId: string,
  ) {
    this.sqlite
      .prepare(`
      UPDATE operation_incident_controls SET decision_id = COALESCE(decision_id, ?)
      WHERE operation_id = ? AND incident_id = ?
    `)
      .run(decisionId, record.id, incidentId);
  }

  openIncidentNotice(
    record: OperationRecord,
    input: Pick<
      IncidentNotice,
      "key" | "incidentId" | "runDecisionId" | "route" | "content"
    >,
  ) {
    this.sqlite
      .prepare(`
      INSERT INTO operation_incident_notices (notice_key, operation_id, incident_id, run_decision_id, route, content)
      VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (operation_id, incident_id) DO NOTHING
    `)
      .run(
        input.key,
        record.id,
        input.incidentId,
        input.runDecisionId,
        input.route,
        input.content,
      );
  }

  pendingIncidentNotices(
    scope: string,
    runnerRoute: string,
    noticeRoute: string,
    after: number,
    limit: number,
  ) {
    return this.sqlite
      .prepare<[string, string, string, number, number], IncidentNotice>(`
      SELECT ${incidentNoticeProjection}
      FROM operation_incident_notices AS notice JOIN operations AS operation ON operation.id = notice.operation_id
      WHERE operation.scope = ? AND operation.route = ? AND notice.route = ?
      AND notice.rowid > ? AND notice.state IN ('queued', 'sending', 'checking_receipt')
      ORDER BY notice.rowid LIMIT ?
    `)
      .all(scope, runnerRoute, noticeRoute, after, limit);
  }

  rememberIncidentNoticeApproval(
    key: string,
    owner: "policy" | "carrier",
    approvalId: string,
  ) {
    const column =
      owner === "policy" ? "policy_approval_id" : "owner_approval_id";
    this.sqlite
      .prepare(`
      UPDATE operation_incident_notices SET ${column} = ?
      WHERE notice_key = ? AND state IN ('queued', 'sending')
    `)
      .run(approvalId, key);
  }

  startIncidentNotice(key: string, decisionId: string) {
    const result = this.sqlite
      .prepare(`
      UPDATE operation_incident_notices SET state = 'sending', decision_id = COALESCE(decision_id, ?)
      WHERE notice_key = ? AND state IN ('queued', 'sending')
    `)
      .run(decisionId, key);
    return result.changes === 1;
  }

  settleIncidentNotice(
    key: string,
    outcome: "retired" | "denied" | { receiptId: number },
  ) {
    if (typeof outcome === "object") {
      this.sqlite
        .prepare(`
        UPDATE operation_incident_notices SET state = 'delivered', receipt_id = ?, content = ''
        WHERE notice_key = ? AND state IN ('sending', 'checking_receipt')
      `)
        .run(outcome.receiptId, key);
      return;
    }
    this.sqlite
      .prepare(`
      UPDATE operation_incident_notices
      SET state = CASE WHEN state = 'sending' THEN 'checking_receipt' ELSE ? END,
          content = CASE WHEN state = 'sending' THEN content ELSE '' END
      WHERE notice_key = ? AND state IN ('queued', 'sending')
    `)
      .run(outcome, key);
  }

  runAdmission(record: OperationRecord) {
    return this.sqlite
      .prepare<[string], RunAdmission>(`
      SELECT admission_key AS key, decision_id AS decisionId, closed, rejected,
        usage_estimate AS usageEstimate, metering_binding AS meteringBinding,
        queue_ticket AS queueTicket,
        runner_authority AS runnerAuthority,
        runner_budget_operation AS budgetOperation
      FROM operation_run_admissions WHERE operation_id = ?
    `)
      .get(record.id);
  }

  openRunAdmission(
    record: OperationRecord,
    estimate?: UsageEstimate,
    meteringBinding?: string,
  ) {
    this.sqlite
      .prepare(`
      INSERT INTO operation_run_admissions(operation_id, admission_key, usage_estimate, metering_binding)
      VALUES (?, ?, ?, ?) ON CONFLICT(operation_id) DO NOTHING
    `)
      .run(
        record.id,
        randomUUID(),
        estimate ? JSON.stringify(estimate) : null,
        meteringBinding ?? null,
      );
    const admission = this.runAdmission(record);
    if (!admission) throw new Error("The run admission was not retained.");
    if (admission.runnerAuthority !== null)
      throw new Error("Runner owns this workflow budget.");
    return admission;
  }

  trackRunnerRun(
    record: OperationRecord,
    authority: string,
    budgetOperation: RunAdmission["budgetOperation"] = null,
  ) {
    this.sqlite
      .prepare(`
      INSERT INTO operation_run_admissions(
        operation_id, admission_key, runner_authority, runner_budget_operation
      )
      VALUES (?, ?, ?, ?) ON CONFLICT(operation_id) DO NOTHING
    `)
      .run(record.id, randomUUID(), authority, budgetOperation);
    const admission = this.runAdmission(record);
    if (
      admission?.runnerAuthority !== authority ||
      admission.budgetOperation !== budgetOperation
    )
      throw new Error("The retained workflow budget has a different owner.");
  }

  retainRunnerIncidentHome(
    scope: string,
    route: string,
    authority: string,
    home: string,
  ) {
    this.sqlite
      .prepare(`
      INSERT INTO runner_incident_sources(scope, route, authority, home) VALUES (?, ?, ?, ?)
      ON CONFLICT(scope, route) DO NOTHING
    `)
      .run(scope, route, authority, home);
    if (this.runnerIncidentHome(scope, route, authority) !== home)
      throw new Error(
        "The Runner incident route has a different retained home.",
      );
  }

  runnerIncidentHome(scope: string, route: string, authority: string) {
    return this.sqlite
      .prepare<[string, string, string], { home: string }>(`
      SELECT home FROM runner_incident_sources WHERE scope=? AND route=? AND authority=?
    `)
      .get(scope, route, authority)?.home;
  }

  private runnerRunBinding(decisionId: string) {
    return this.sqlite
      .prepare<
        [string],
        {
          id: string;
          kind: string;
          scope: string;
          route: string;
          jobId: string | null;
          authority: string | null;
          budgetOperation: RunAdmission["budgetOperation"];
        }
      >(`
      SELECT operation.id, operation.kind, operation.scope, operation.route,
        operation.external_id AS jobId, admission.runner_authority AS authority,
        admission.runner_budget_operation AS budgetOperation
      FROM operation_run_admissions AS admission
      JOIN operations AS operation ON operation.id = admission.operation_id
      WHERE admission.decision_id = ?
    `)
      .get(decisionId);
  }

  retainRunnerIncidentRun(
    scope: string,
    route: OwnerRoute,
    authority: string,
    jobId: string,
    decisionId: string,
    budgetOperation?: "runner.child.run",
  ) {
    this.sqlite
      .transaction(() => {
        const prior = this.runnerRunBinding(decisionId);
        if (prior) {
          if (
            prior.scope !== scope ||
            prior.route !== route.route ||
            prior.authority !== authority ||
            prior.jobId !== jobId ||
            prior.budgetOperation !== (budgetOperation ?? null)
          )
            throw new Error(
              "The Runner incident has a different retained job.",
            );
          return;
        }
        const operation = budgetOperation
          ? undefined
          : this.lookupExternal(scope, "workflow", route, jobId);
        const watchRoute = {
          owner: runnerIncidentWatchKind,
          route: route.route,
          ownerKey: jobId,
        };
        const identity = { scope, kind: runnerIncidentWatchKind, key: jobId };
        const watch =
          operation ??
          this.bind(
            this.admit(identity, watchRoute, { digest: decisionId }),
            watchRoute,
            jobId,
            jobId,
          );
        this.trackRunnerRun(watch, authority, budgetOperation);
        this.observeRunnerRun(watch, authority, decisionId, false);
      })
      .immediate();
  }

  observeRunnerRun(
    record: OperationRecord,
    authority: string,
    decisionId: string | null,
    closed: boolean,
  ) {
    this.sqlite
      .transaction(() => {
        const prior = decisionId
          ? this.runnerRunBinding(decisionId)
          : undefined;
        if (prior && prior.id !== record.id) {
          if (
            prior.kind !== runnerIncidentWatchKind ||
            record.kind !== "workflow" ||
            prior.scope !== record.scope ||
            prior.route !== record.route ||
            prior.jobId !== record.externalId ||
            prior.authority !== authority
          )
            throw new Error("The Runner budget is bound to a different job.");
          if (closed)
            this.sqlite
              .prepare(
                "UPDATE operation_run_admissions SET closed=1 WHERE operation_id=?",
              )
              .run(prior.id);
          const alias = this.sqlite
            .prepare(`
          UPDATE operation_run_admissions SET closed=1
          WHERE operation_id=? AND runner_authority=? AND decision_id IS NULL
        `)
            .run(record.id, authority);
          if (alias.changes !== 1)
            throw new Error("The Runner budget receipt has changed.");
          return;
        }
        const result = this.sqlite
          .prepare(`
      UPDATE operation_run_admissions
      SET decision_id = COALESCE(decision_id, ?), closed = MAX(closed, ?)
      WHERE operation_id = ? AND runner_authority = ?
        AND (decision_id IS NULL OR ? IS NULL OR decision_id = ?)
    `)
          .run(
            decisionId,
            Number(closed),
            record.id,
            authority,
            decisionId,
            decisionId,
          );
        if (result.changes !== 1)
          throw new Error("The Runner budget receipt has changed.");
      })
      .immediate();
  }

  bindRunDecision(
    record: OperationRecord,
    admissionKey: string,
    decisionId: string,
  ) {
    const result = this.sqlite
      .prepare(`
      UPDATE operation_run_admissions SET decision_id = ?
      WHERE operation_id = ? AND admission_key = ? AND runner_authority IS NULL
        AND (decision_id IS NULL OR decision_id = ?)
    `)
      .run(decisionId, record.id, admissionKey, decisionId);
    if (result.changes !== 1) throw new Error("The run admission has changed.");
  }

  rememberRunQueueTicket(
    record: OperationRecord,
    admissionKey: string,
    ticket: string,
  ) {
    this.sqlite
      .prepare(`
      UPDATE operation_run_admissions SET queue_ticket = ?
      WHERE operation_id = ? AND admission_key = ? AND runner_authority IS NULL
        AND decision_id IS NULL
    `)
      .run(ticket, record.id, admissionKey);
  }

  discardRunAdmission(
    record: OperationRecord,
    admissionKey: string,
    state: "open" | "rejected",
  ) {
    this.sqlite
      .prepare(`
      DELETE FROM operation_run_admissions
      WHERE operation_id = ? AND admission_key = ? AND decision_id IS NULL
        AND rejected = ?
        AND EXISTS (
          SELECT 1 FROM operations WHERE id = operation_id AND cancellation_requested = 0
        )
    `)
      .run(record.id, admissionKey, state === "rejected" ? 1 : 0);
  }

  clearAbandonedRunAdmission(record: OperationRecord, decisionId: string) {
    this.sqlite
      .prepare(`
      DELETE FROM operation_run_admissions
      WHERE operation_id = ? AND decision_id = ? AND closed = 0 AND rejected = 0
        AND runner_authority IS NULL
    `)
      .run(record.id, decisionId);
  }

  rejectRunAdmission(record: OperationRecord) {
    this.sqlite
      .prepare(`
      UPDATE operation_run_admissions SET rejected = 1
      WHERE operation_id = ? AND closed = 0 AND runner_authority IS NULL
    `)
      .run(record.id);
  }

  closeUnreservedRunAdmission(record: OperationRecord, admissionKey: string) {
    const result = this.sqlite
      .prepare(`
      UPDATE operation_run_admissions SET closed = 1
      WHERE operation_id = ? AND admission_key = ? AND decision_id IS NULL
        AND rejected = 1 AND runner_authority IS NULL
    `)
      .run(record.id, admissionKey);
    return result.changes === 1;
  }

  closeRunAdmission(record: OperationRecord, decisionId: string) {
    this.sqlite
      .prepare(`
      UPDATE operation_run_admissions SET closed = 1 WHERE operation_id = ? AND decision_id = ?
    `)
      .run(record.id, decisionId);
  }

  pendingWorkflowBudgets(
    scope: string,
    owner: OwnerRoute,
    after: number,
    limit: number,
    includePendingRunner = false,
  ) {
    return this.sqlite
      .prepare<
        [string, string, string, string, string, number, number, number],
        { cursor: number; key: string; kind: string }
      >(`
      SELECT operation.rowid AS cursor, operation.operation_key AS key, operation.kind
      FROM operations AS operation JOIN operation_run_admissions AS admission
      ON operation.id = admission.operation_id
      WHERE operation.scope = ? AND operation.route = ?
        AND ((operation.kind = 'workflow' AND operation.owner = ?)
          OR (operation.kind = ? AND operation.owner = ?))
        AND operation.rowid > ? AND admission.closed = 0
        AND (admission.decision_id IS NOT NULL OR
          (admission.runner_authority IS NULL AND operation.external_id IS NULL
            AND (admission.rejected = 1 OR operation.cancellation_requested = 1)) OR
          (? = 1 AND admission.runner_authority IS NOT NULL))
      ORDER BY operation.rowid LIMIT ?
    `)
      .all(
        scope,
        owner.route,
        owner.owner,
        runnerIncidentWatchKind,
        runnerIncidentWatchKind,
        after,
        Number(includePendingRunner),
        limit,
      );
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
        | "digest"
        | "parentOperationId"
        | "externalId"
        | "cancellationRequested"
        | "policyDecisionId"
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
