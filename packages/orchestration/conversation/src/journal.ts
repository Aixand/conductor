import { randomUUID } from "node:crypto";
import { resolve } from "node:path";
import type { CodexPermissionMode } from "@conductor/manager-suite";
import {
  type AutomationOrigin,
  automationOriginSchema,
  canonicalDigest,
  combineAutomationOrigins,
  installOperationFeed,
  openPrivateDatabase,
  readOperationFeed,
} from "@conductor/operations";
import type { EstimateSubject } from "@conductor/operations/sentinel";
import type Database from "better-sqlite3";
import {
  and,
  asc,
  eq,
  exists,
  gt,
  inArray,
  isNotNull,
  isNull,
  notExists,
  or,
  sql,
} from "drizzle-orm";
import { drizzle } from "drizzle-orm/better-sqlite3";
import {
  alias,
  integer,
  primaryKey,
  sqliteTable,
  text,
} from "drizzle-orm/sqlite-core";
import type { ResourceWarning } from "./contracts.js";
import {
  ConversationError,
  hash,
  queueAdmissionScope,
  SUPERVISION_OPERATION_PREFIX,
} from "./scope.js";

// A transfer back to the same project restores its client identity, but not
// its previous estimate subjects. Keep the original key for initial enrollments.
function estimateAdmission(admission: string, revision: number) {
  return revision === 1 ? admission : hash([admission, revision]);
}

export type PeerMessageBinding = {
  groupId: string;
  senderAssignmentId: string;
  senderAttemptId: string;
  senderConversationId: string;
  recipientAssignmentId: string;
  recipientAttemptId: string;
  recipientConversationId: string;
  replyToOperationId: string | null;
  textDigest: string;
};

const operations = sqliteTable(
  "conversation_operations",
  {
    scope: text().notNull(),
    operationId: text("operation_id").notNull(),
    kind: text({
      enum: [
        "start",
        "send",
        "command",
        "resume",
        "fork",
        "close",
        "interrupt",
        "steer",
        "answer",
        "queue",
        "queue-dispatch",
        "native-start",
        "native-stop",
        "background-stop",
        "batch",
        "suite-chat",
        "delegate",
        "delegate-cancel",
        "delegation-group",
        "parent-notification",
        "peer-message",
      ],
    }).notNull(),
    digest: text().notNull(),
    automationOrigin: text("automation_origin", {
      mode: "json",
    }).$type<AutomationOrigin>(),
    routeId: text("route_id").notNull(),
    ownerOperationId: text("owner_operation_id").notNull(),
    policyDecisionId: text("policy_decision_id"),
    cancellationControlRevision: text("cancellation_control_revision"),
    replacementControlRevision: text("replacement_control_revision"),
    ownerAttemptId: text("owner_attempt_id"),
    closeSessionId: text("close_session_id"),
    status: text({
      enum: [
        "queued",
        "pending",
        "uncertain",
        "completed",
        "accepted",
        "failed",
        "unsupported",
      ],
    }).notNull(),
    launch: text({ mode: "json" }).$type<{
      terminalTask?: true;
      runtimeResourceBinding?: string;
      lineageAuthority?: string;
      pairedResourceDevice?: string;
      projectResourceSnapshot?: string;
      capturedResourceBinding?: string;
      capturedResourceKind?: "conversation" | "delegation";
      allowResourceDelegation?: boolean;
      inheritedResources?: {
        snapshot: string;
        instructions: boolean;
        skills: string[];
      };
      maxBackgroundAgents?: number;
      maxBackgroundProcesses?: number;
      disableGoals?: true;
      permissionMode?: CodexPermissionMode;
      capturedWorkerMode?: CodexPermissionMode;
      workerRestriction?: "read-only" | "report-only";
      capturedScope?: string;
      provider: string;
      environmentId: string;
      cwd: string;
      model?: string;
    }>(),
    conversationId: text("conversation_id"),
    parentConversationId: text("parent_conversation_id"),
    executionId: text("execution_id"),
    assignmentId: text("assignment_id"),
    assignmentAttemptId: text("assignment_attempt_id"),
    delegationFunded: integer("delegation_funded", { mode: "boolean" }),
    delegationRouteAuthority: text("delegation_route_authority"),
    delegationPolicyAuthority: text("delegation_policy_authority"),
    delegationRouteStarted: integer("delegation_route_started", {
      mode: "boolean",
    })
      .notNull()
      .default(false),
    delegationHandoff: text("delegation_handoff", {
      enum: ["pending", "started"],
    }),
    predecessorOperationId: text("predecessor_operation_id"),
    groupOperationId: text("group_operation_id"),
    groupPolicyAuthority: text("group_policy_authority"),
    groupCapacityState: text("group_capacity_state", {
      enum: ["reserved", "released"],
    }),
    groupStartState: text("group_start_state", {
      enum: ["required", "confirmed"],
    }),
    providerStartUnsubmitted: integer("provider_start_unsubmitted", {
      mode: "boolean",
    })
      .notNull()
      .default(false),
    providerStartReported: integer("provider_start_reported", {
      mode: "boolean",
    })
      .notNull()
      .default(false),
    providerStartAuthority: text("provider_start_authority"),
    withdrawnGrantId: text("withdrawn_grant_id"),
    batchProviderAuthority: text("batch_provider_authority"),
    batchPolicyAuthority: text("batch_policy_authority"),
    suiteAdmission: text("suite_admission", { mode: "json" }).$type<{
      operation: string;
      kind: string;
      source: "suite_chat" | "suite_chat_tool" | "suite_chat_paired";
    }>(),
    queueMeterAuthority: text("queue_meter_authority"),
    notifyParent: integer("notify_parent", { mode: "boolean" }),
    carrierMessageId: integer("carrier_message_id"),
    peerMessage: text("peer_message", {
      mode: "json",
    }).$type<PeerMessageBinding>(),
    resourceSnapshotRef: text("resource_snapshot_ref"),
    resourceWarnings: text("resource_warnings", { mode: "json" }).$type<
      ResourceWarning[]
    >(),
    memberOperationIds: text("member_operation_ids", { mode: "json" }).$type<
      string[]
    >(),
    turnId: text("turn_id"),
    error: text({ mode: "json" }).$type<{
      code: string;
      message: string;
      estimateSubject?: EstimateSubject;
    }>(),
  },
  (table) => [primaryKey({ columns: [table.scope, table.operationId] })],
);

export type JournalEntry = typeof operations.$inferSelect & {
  // Resolved from the nearest fork receipt while walking back to the pinned launch.
  forkDecisionId?: string;
};
type NewEntry = typeof operations.$inferInsert;

type DelegationActionApproval = {
  authority: string;
  requestDigest: string;
  approvalId: string;
};

export type ProjectQueueTarget = {
  leaseKey: string;
  conversationId: string;
  queueOperationId: string;
};

export type QueueReleaseAuthorities = {
  project?: ProjectQueueTarget;
  delegation: boolean;
  supervision: boolean;
  supervisionOnly?: boolean;
  meter?: string;
};

export type QueueRelease = {
  queueOperationId: string;
  conversationId: string;
  dispatchKey: string;
  approvalId: string | null;
  state:
    | "waiting"
    | "review"
    | "checking_receipt"
    | "dispatched"
    | "rejected"
    | "settled";
  detail: string | null;
  estimateSubject?: EstimateSubject;
  estimatePayerRevision?: number | null;
  nextCheckAt: number | null;
  leaseKey: string | null;
};
export type QueueReleaseUpdate = Pick<
  QueueRelease,
  | "state"
  | "detail"
  | "nextCheckAt"
  | "estimateSubject"
  | "estimatePayerRevision"
> &
  Partial<Pick<QueueRelease, "approvalId" | "dispatchKey">>;
type Outcome = Pick<JournalEntry, "status"> &
  Partial<
    Pick<
      JournalEntry,
      | "conversationId"
      | "executionId"
      | "assignmentId"
      | "assignmentAttemptId"
      | "resourceSnapshotRef"
      | "resourceWarnings"
      | "turnId"
      | "ownerAttemptId"
      | "closeSessionId"
      | "providerStartUnsubmitted"
      | "withdrawnGrantId"
      | "providerStartReported"
      | "policyDecisionId"
      | "error"
    >
  >;

export type UnsubmittedDelegationReason =
  | "admission_expired"
  | "automation_project_budget_reached"
  | "event_source_revoked"
  | "verified_run_incident"
  | "authority_revoked";

export class ConversationJournal {
  private readonly sqlite: Database.Database;
  private readonly db;

  constructor(directory: string) {
    this.sqlite = openPrivateDatabase(
      resolve(directory),
      "conversations.sqlite3",
    );
    try {
      this.sqlite.pragma("busy_timeout = 5000");
      this.sqlite.pragma("journal_mode = WAL");
      this.sqlite.pragma("synchronous = FULL");
      this.sqlite
        .transaction(() => {
          const version = this.sqlite.pragma("user_version", { simple: true });
          if (version === 28) return;
          if (
            version !== 0 &&
            version !== 1 &&
            version !== 2 &&
            version !== 3 &&
            version !== 4 &&
            version !== 5 &&
            version !== 6 &&
            version !== 7 &&
            version !== 8 &&
            version !== 9 &&
            version !== 10 &&
            version !== 11 &&
            version !== 12 &&
            version !== 13 &&
            version !== 14 &&
            version !== 15 &&
            version !== 16 &&
            version !== 17 &&
            version !== 18 &&
            version !== 19 &&
            version !== 20 &&
            version !== 21 &&
            version !== 22 &&
            version !== 23 &&
            version !== 24 &&
            version !== 25 &&
            version !== 26 &&
            version !== 27
          )
            throw new Error(
              "Unsupported Conductor conversation database version.",
            );
          if (version === 0)
            this.sqlite.exec(`
          CREATE TABLE conversation_operations (
            scope TEXT NOT NULL,
            operation_id TEXT NOT NULL,
            kind TEXT NOT NULL,
            digest TEXT NOT NULL,
            route_id TEXT NOT NULL,
            owner_operation_id TEXT NOT NULL,
            owner_attempt_id TEXT,
            status TEXT NOT NULL,
            launch TEXT,
            conversation_id TEXT,
            turn_id TEXT,
            error TEXT,
            PRIMARY KEY (scope, operation_id)
          );
          CREATE INDEX conversation_bindings
            ON conversation_operations (scope, route_id, conversation_id, kind, status);
          PRAGMA user_version = 1;
        `);
          if (version < 2)
            this.sqlite.exec(`
            ALTER TABLE conversation_operations ADD COLUMN parent_conversation_id TEXT;
            ALTER TABLE conversation_operations ADD COLUMN execution_id TEXT;
            ALTER TABLE conversation_operations ADD COLUMN resource_snapshot_ref TEXT;
            CREATE INDEX native_bindings
              ON conversation_operations (scope, route_id, execution_id, kind, status);
            PRAGMA user_version = 2;
          `);
          if (version < 3)
            this.sqlite.exec(`
            ALTER TABLE conversation_operations ADD COLUMN member_operation_ids TEXT;
            PRAGMA user_version = 3;
          `);
          if (version < 4)
            this.sqlite.exec(`
            ALTER TABLE conversation_operations ADD COLUMN resource_warnings TEXT;
            PRAGMA user_version = 4;
          `);
          if (version < 5)
            this.sqlite.exec(`
            ALTER TABLE conversation_operations ADD COLUMN assignment_id TEXT;
            ALTER TABLE conversation_operations ADD COLUMN assignment_attempt_id TEXT;
            CREATE INDEX assignment_bindings
              ON conversation_operations (scope, route_id, assignment_id);
            PRAGMA user_version = 5;
          `);
          if (version < 6)
            this.sqlite.exec(`
            ALTER TABLE conversation_operations ADD COLUMN notify_parent INTEGER;
            ALTER TABLE conversation_operations ADD COLUMN carrier_message_id INTEGER;
            PRAGMA user_version = 6;
          `);
          if (version < 7)
            this.sqlite.exec(`
            ALTER TABLE conversation_operations ADD COLUMN peer_message TEXT;
            PRAGMA user_version = 7;
          `);
          if (version < 8)
            this.sqlite.exec(`
            ALTER TABLE conversation_operations ADD COLUMN predecessor_operation_id TEXT;
            CREATE UNIQUE INDEX delegation_replacements
              ON conversation_operations (scope, route_id, predecessor_operation_id)
              WHERE predecessor_operation_id IS NOT NULL;
            PRAGMA user_version = 8;
          `);
          if (version < 9)
            this.sqlite.exec(`
            ALTER TABLE conversation_operations ADD COLUMN policy_decision_id TEXT;
            PRAGMA user_version = 9;
          `);
          if (version < 10)
            this.sqlite.exec(`
            CREATE INDEX guarded_queue_candidates ON conversation_operations (scope, route_id)
              WHERE kind = 'queue' AND status IN ('accepted', 'pending', 'uncertain')
                AND policy_decision_id IS NOT NULL;
            CREATE TABLE conversation_queue_releases (
              scope TEXT NOT NULL,
              route_id TEXT NOT NULL,
              admission_scope TEXT NOT NULL,
              queue_operation_id TEXT NOT NULL,
              dispatch_key TEXT NOT NULL,
              approval_id TEXT,
              state TEXT NOT NULL,
              detail TEXT,
              next_check_at INTEGER,
              lease_key TEXT,
              PRIMARY KEY (scope, route_id, admission_scope, queue_operation_id)
            );
            PRAGMA user_version = 10;
          `);
          if (version < 11)
            this.sqlite.exec(`
            ALTER TABLE conversation_operations ADD COLUMN cancellation_control_revision TEXT;
            PRAGMA user_version = 11;
          `);
          if (version < 12)
            this.sqlite.exec(`
            ALTER TABLE conversation_operations ADD COLUMN replacement_control_revision TEXT;
            PRAGMA user_version = 12;
          `);
          if (version < 13)
            this.sqlite.exec(`
            ALTER TABLE conversation_operations ADD COLUMN group_operation_id TEXT;
            ALTER TABLE conversation_operations ADD COLUMN group_policy_authority TEXT;
            ALTER TABLE conversation_operations ADD COLUMN group_capacity_state TEXT;
            WITH RECURSIVE members(scope, route_id, group_id, member_id) AS (
              SELECT g.scope, g.route_id, g.operation_id, member.value
              FROM conversation_operations AS g, json_each(g.member_operation_ids) AS member
              WHERE g.kind='delegation-group'
              UNION
              SELECT replacement.scope, replacement.route_id, members.group_id, replacement.operation_id
              FROM conversation_operations AS replacement JOIN members
              ON replacement.scope=members.scope AND replacement.route_id=members.route_id
                 AND replacement.predecessor_operation_id=members.member_id
            )
            UPDATE conversation_operations AS operation SET group_operation_id=(
              SELECT group_id FROM members WHERE scope=operation.scope AND route_id=operation.route_id
                AND member_id=operation.operation_id
            ) WHERE operation.kind='delegate';
            CREATE INDEX delegation_capacity_members ON conversation_operations(scope, route_id, group_capacity_state)
              WHERE group_capacity_state='reserved';
            PRAGMA user_version = 13;
          `);
          if (version < 14)
            this.sqlite.exec(`
            ALTER TABLE conversation_operations ADD COLUMN group_start_state TEXT;
            PRAGMA user_version = 14;
          `);
          if (version < 15)
            this.sqlite.exec(`
            CREATE TABLE delegation_provider_proofs (
              scope TEXT NOT NULL,
              operation_id TEXT NOT NULL,
              digest TEXT NOT NULL,
              proof TEXT NOT NULL,
              PRIMARY KEY (scope, operation_id, digest),
              FOREIGN KEY (scope, operation_id)
                REFERENCES conversation_operations(scope, operation_id) ON DELETE CASCADE
            );
            PRAGMA user_version = 15;
          `);
          if (version < 16)
            this.sqlite.exec(`
            ALTER TABLE conversation_operations ADD COLUMN provider_start_unsubmitted INTEGER NOT NULL DEFAULT 0;
            ALTER TABLE conversation_operations ADD COLUMN provider_start_reported INTEGER NOT NULL DEFAULT 0;
            ALTER TABLE conversation_operations ADD COLUMN provider_start_authority TEXT;
            PRAGMA user_version = 16;
          `);
          if (version < 17)
            this.sqlite.exec(`
            ALTER TABLE conversation_operations ADD COLUMN batch_provider_authority TEXT;
            PRAGMA user_version = 17;
          `);
          if (version < 18)
            this.sqlite.exec(`
            ALTER TABLE conversation_operations ADD COLUMN delegation_handoff TEXT;
            PRAGMA user_version = 18;
          `);
          if (version < 19)
            this.sqlite.exec(`
            ALTER TABLE conversation_operations ADD COLUMN automation_origin TEXT;
            PRAGMA user_version = 19;
          `);
          if (version < 20)
            this.sqlite.exec(`
            ALTER TABLE conversation_queue_releases ADD COLUMN estimate_subject TEXT;
            PRAGMA user_version = 20;
          `);
          if (version < 21)
            this.sqlite.exec(`
            ALTER TABLE conversation_operations ADD COLUMN delegation_funded INTEGER;
            ALTER TABLE conversation_operations ADD COLUMN delegation_route_authority TEXT;
            ALTER TABLE conversation_operations ADD COLUMN delegation_route_started INTEGER NOT NULL DEFAULT 0;
            PRAGMA user_version = 21;
          `);
          if (version < 22)
            this.sqlite.exec(`
            ALTER TABLE conversation_operations ADD COLUMN close_session_id TEXT;
            PRAGMA user_version = 22;
          `);
          if (version < 23)
            this.sqlite.exec(`
            ALTER TABLE conversation_operations ADD COLUMN batch_policy_authority TEXT;
            PRAGMA user_version = 23;
          `);
          if (version < 24)
            this.sqlite.exec(`
            ALTER TABLE conversation_operations ADD COLUMN queue_meter_authority TEXT;
            PRAGMA user_version = 24;
          `);
          if (version < 25)
            // Old projections lack a verified revision. The next scan recreates
            // them from the retained dispatch key without changing the queue.
            this.sqlite.exec(`
            ALTER TABLE conversation_queue_releases ADD COLUMN estimate_payer_revision INTEGER;
            UPDATE conversation_queue_releases SET estimate_subject = NULL WHERE estimate_subject IS NOT NULL;
            PRAGMA user_version = 25;
          `);
          if (version < 26)
            this.sqlite.exec(`
            ALTER TABLE conversation_operations ADD COLUMN suite_admission TEXT;
            PRAGMA user_version = 26;
          `);
          if (version < 27)
            this.sqlite.exec(`
            ALTER TABLE conversation_operations ADD COLUMN delegation_policy_authority TEXT;
            PRAGMA user_version = 27;
          `);
          if (version < 28)
            this.sqlite.exec(`
            ALTER TABLE conversation_operations ADD COLUMN withdrawn_grant_id TEXT;
            PRAGMA user_version = 28;
          `);
        })
        .immediate();
      this.sqlite
        .transaction(() => {
          this.sqlite.exec(`
            CREATE INDEX IF NOT EXISTS conversation_turn_origins
              ON conversation_operations(scope, route_id, conversation_id, turn_id)
              WHERE turn_id IS NOT NULL;
            CREATE TABLE IF NOT EXISTS suite_turn_estimates (
              scope TEXT NOT NULL, route_id TEXT NOT NULL, admission_scope TEXT NOT NULL,
              conversation_id TEXT NOT NULL, operation_id TEXT NOT NULL, subject TEXT NOT NULL,
              PRIMARY KEY(scope, operation_id)
            );
            CREATE TRIGGER IF NOT EXISTS suite_turn_estimate_admitted
              AFTER INSERT ON conversation_operations
              BEGIN
                DELETE FROM suite_turn_estimates WHERE scope = NEW.scope AND operation_id = NEW.operation_id;
              END;
            CREATE TABLE IF NOT EXISTS conversation_batch_reviews (
              scope TEXT NOT NULL, batch_id TEXT NOT NULL, member_id TEXT NOT NULL,
              authority TEXT NOT NULL, approval_id TEXT NOT NULL,
              PRIMARY KEY(scope, batch_id, member_id),
              FOREIGN KEY(scope, batch_id) REFERENCES conversation_operations(scope, operation_id)
            );
            CREATE TABLE IF NOT EXISTS conversation_batch_approvals (
              scope TEXT NOT NULL, operation_key TEXT NOT NULL,
              authority TEXT NOT NULL, request_digest TEXT NOT NULL, approval_id TEXT NOT NULL,
              PRIMARY KEY(scope, operation_key)
            );
            CREATE TABLE IF NOT EXISTS supervised_start_approvals (
              scope TEXT NOT NULL, operation_key TEXT NOT NULL,
              authority TEXT NOT NULL, request_digest TEXT NOT NULL, approval_id TEXT NOT NULL,
              PRIMARY KEY(scope, operation_key)
            );
            CREATE TABLE IF NOT EXISTS delegation_action_approvals (
              scope TEXT NOT NULL, operation_id TEXT NOT NULL,
              authority TEXT NOT NULL, request_digest TEXT NOT NULL, approval_id TEXT NOT NULL,
              PRIMARY KEY(scope, operation_id),
              FOREIGN KEY(scope, operation_id) REFERENCES conversation_operations(scope, operation_id)
            );
          `);
          installOperationFeed(this.sqlite, "conversation_operations", {
            scope: "NEW.scope",
            route: "NEW.route_id",
            kind: "NEW.kind",
            key: "NEW.operation_id",
            evidence: `json_object('key', NEW.operation_id, 'kind', NEW.kind, 'status', NEW.status,
          'ownerOperationId', NEW.owner_operation_id, 'ownerAttemptId', NEW.owner_attempt_id,
          'automationOrigin', json(NEW.automation_origin),
          'conversationId', NEW.conversation_id, 'turnId', NEW.turn_id, 'executionId', NEW.execution_id,
          'parentConversationId', NEW.parent_conversation_id, 'assignmentId', NEW.assignment_id,
          'attemptId', NEW.assignment_attempt_id, 'predecessorOperationId', NEW.predecessor_operation_id,
          'memberOperationIds', json(NEW.member_operation_ids), 'detail', json_extract(NEW.error, '$.code'))`,
          });
        })
        .immediate();
      this.db = drizzle(this.sqlite);
    } catch (error) {
      this.sqlite.close();
      throw error;
    }
  }

  get(scope: string, operationId: string) {
    return this.db
      .select()
      .from(operations)
      .where(this.key(scope, operationId))
      .get();
  }

  pairedChatLaunch(
    scope: string,
    routeId: string,
    conversationId: string,
    live: boolean,
  ) {
    const origin = this.get(scope, `connect-create:${conversationId}`);
    if (!origin?.launch?.pairedResourceDevice) return undefined;
    if (
      origin.kind !== "suite-chat" ||
      origin.status !== "completed" ||
      origin.routeId !== routeId ||
      !origin.launch.runtimeResourceBinding ||
      !live
    )
      throw new ConversationError(
        "resource_changed",
        "Restore the paired Chat launch and live resource evidence.",
      );
    return origin;
  }

  suiteChatLaunch(scope: string, routeId: string, conversationId: string) {
    const rows = this.db
      .select()
      .from(operations)
      .where(
        and(
          eq(operations.scope, scope),
          eq(operations.routeId, routeId),
          eq(operations.kind, "suite-chat"),
          eq(operations.status, "completed"),
          eq(operations.ownerAttemptId, conversationId),
          sql`${operations.operationId} GLOB 'suite-create:*'`,
        ),
      )
      .limit(2)
      .all();
    if (rows.length > 1)
      throw new ConversationError(
        "conflict",
        "The saved Chat has multiple startup receipts.",
      );
    return rows[0];
  }

  suiteCapturedLaunch(scope: string, routeId: string, conversationId: string) {
    const seen = new Set<string>();
    let current: string | null = conversationId;
    while (current && !seen.has(current)) {
      seen.add(current);
      const entries: JournalEntry[] = this.db
        .select()
        .from(operations)
        .where(
          and(
            eq(operations.scope, scope),
            eq(operations.routeId, routeId),
            eq(operations.kind, "suite-chat"),
            eq(operations.status, "completed"),
            // A delegated start's attempt is the task, not its conversation.
            or(
              and(
                isNull(operations.resourceSnapshotRef),
                eq(operations.ownerAttemptId, current),
              ),
              and(
                isNotNull(operations.resourceSnapshotRef),
                eq(operations.conversationId, current),
              ),
            ),
            isNotNull(operations.launch),
            sql`${operations.operationId} GLOB 'suite-tool:*'`,
          ),
        )
        .limit(2)
        .all();
      if (entries.length > 1)
        throw new ConversationError(
          "conflict",
          "The captured worker has multiple launch receipts.",
        );
      const entry: JournalEntry | undefined = entries[0];
      if (!entry?.parentConversationId) return entry;
      current = entry.parentConversationId;
    }
    throw new ConversationError(
      "conflict",
      "The captured fork history contains a cycle.",
    );
  }

  suiteSupervisorLaunch(
    route: string,
    chat: string,
    startup: string,
    conversation: string,
  ) {
    if (
      startup !== `suite-create:${chat}` ||
      !route.startsWith("suite-embedded:")
    )
      return;
    const rows = this.db
      .select()
      .from(operations)
      .where(
        and(
          eq(operations.kind, "start"),
          eq(operations.routeId, route),
          eq(operations.status, "completed"),
          eq(operations.conversationId, conversation),
          inArray(operations.ownerOperationId, [chat, startup]),
        ),
      )
      .limit(2)
      .all();
    const row = rows[0];
    if (
      rows.length !== 1 ||
      (!row?.launch?.permissionMode &&
        row?.launch?.maxBackgroundAgents === undefined) ||
      !row.policyDecisionId ||
      !row.operationId.startsWith(SUPERVISION_OPERATION_PREFIX) ||
      !row.scope.startsWith(
        `[${JSON.stringify(`suite-supervision:${route.slice("suite-embedded:".length)}`)},`,
      )
    )
      return;
    return row;
  }

  unresolvedTurnOrigins(
    scope: string,
    routeId: string,
    conversationId: string,
    turnId: string,
  ) {
    return this.db
      .select()
      .from(operations)
      .where(
        and(
          eq(operations.scope, scope),
          eq(operations.routeId, routeId),
          eq(operations.conversationId, conversationId),
          inArray(operations.status, ["pending", "uncertain"]),
          isNotNull(operations.automationOrigin),
          or(
            inArray(operations.kind, ["send", "queue-dispatch", "command"]),
            and(eq(operations.kind, "steer"), eq(operations.turnId, turnId)),
          ),
        ),
      )
      .all();
  }

  turnAutomationOrigin(
    scope: string,
    routeId: string,
    conversationId: string,
    turnId: string,
  ) {
    const rows = this.db
      .select()
      .from(operations)
      .where(
        and(
          eq(operations.scope, scope),
          eq(operations.routeId, routeId),
          eq(operations.conversationId, conversationId),
          eq(operations.turnId, turnId),
          or(
            and(
              inArray(operations.kind, ["send", "queue-dispatch", "command"]),
              eq(operations.status, "accepted"),
            ),
            and(
              eq(operations.kind, "steer"),
              inArray(operations.status, ["accepted", "completed"]),
            ),
          ),
          or(
            isNotNull(operations.automationOrigin),
            eq(operations.kind, "queue-dispatch"),
          ),
        ),
      )
      .orderBy(asc(operations.operationId))
      .all();
    return (
      combineAutomationOrigins(
        ...rows.map(
          (row) => row.automationOrigin ?? this.legacyQueueDispatchOrigin(row),
        ),
      ) ?? undefined
    );
  }

  queueDeliveryOrigin(
    scope: string,
    routeId: string,
    conversationId: string,
    queueId: string,
  ) {
    const entries = this.db
      .select({ origin: operations.automationOrigin })
      .from(operations)
      .where(
        and(
          eq(operations.scope, scope),
          eq(operations.routeId, routeId),
          eq(operations.conversationId, conversationId),
          eq(operations.kind, "queue"),
          eq(operations.ownerAttemptId, queueId),
        ),
      )
      .limit(2)
      .all();
    if (entries.length > 1)
      throw new ConversationError(
        "receipt_mismatch",
        "Several queue operations claim the same delivery.",
      );
    return entries[0]?.origin ?? undefined;
  }

  legacyQueueDispatchOrigin(entry: JournalEntry) {
    if (entry.kind !== "queue-dispatch" || !entry.conversationId) return;
    const candidates = this.db
      .select({
        operationId: operations.operationId,
        origin: operations.automationOrigin,
      })
      .from(operations)
      .where(
        and(
          eq(operations.scope, entry.scope),
          eq(operations.routeId, entry.routeId),
          eq(operations.conversationId, entry.conversationId),
          eq(operations.kind, "queue"),
          isNotNull(operations.automationOrigin),
        ),
      )
      .all();
    // Older dispatch rows stored the exact source queue key only in the intent digest.
    return (
      candidates.find(
        ({ operationId }) =>
          hash(["queue-dispatch", [entry.conversationId, operationId]]) ===
          entry.digest,
      )?.origin ?? undefined
    );
  }

  queueRelease(
    scope: string,
    routeId: string,
    admissionScope: string,
    queueId: string,
  ): QueueRelease | undefined {
    const row = this.sqlite
      .prepare<
        [string, string, string, string],
        QueueRelease & { estimateSubjectJson: string | null }
      >(`
      SELECT q.queue_operation_id AS queueOperationId, o.conversation_id AS conversationId,
             q.dispatch_key AS dispatchKey, q.approval_id AS approvalId, q.state, q.detail,
             q.estimate_subject AS estimateSubjectJson, q.estimate_payer_revision AS estimatePayerRevision,
             q.next_check_at AS nextCheckAt, q.lease_key AS leaseKey
      FROM conversation_queue_releases AS q JOIN conversation_operations AS o
        ON o.scope = q.scope AND o.operation_id = q.queue_operation_id
      WHERE q.scope = ? AND q.route_id = ? AND q.admission_scope = ? AND q.queue_operation_id = ?
    `)
      .get(scope, routeId, admissionScope, queueId);
    if (!row) return undefined;
    const { estimateSubjectJson, ...release } = row;
    return estimateSubjectJson === null
      ? release
      : { ...release, estimateSubject: JSON.parse(estimateSubjectJson) };
  }

  recordSuiteEstimate(
    scope: string,
    route: string,
    authority: string | undefined,
    conversation: string,
    operation: string,
    reason?: string,
    subject?: EstimateSubject,
    payerRevision = 1,
  ) {
    const authorityScope = queueAdmissionScope(authority, scope, route);
    if (!authorityScope) return;
    const admission = estimateAdmission(authorityScope, payerRevision);
    if (
      reason &&
      reason !== "budget_estimate_unverified" &&
      reason !== "budget_estimate_stale"
    ) {
      // A valid estimate can still be followed by a refusal at reservation.
      this.sqlite
        .prepare(`
        DELETE FROM suite_turn_estimates WHERE scope=? AND route_id=? AND admission_scope=?
          AND conversation_id=? AND operation_id=?
      `)
        .run(scope, route, admission, conversation, operation);
      return;
    }
    if (
      !reason ||
      !subject?.intent_digest ||
      !subject.estimate ||
      (subject.operation !== "conversation.send" &&
        subject.operation !== "conversation.steer") ||
      subject.scope !== hash(scope) ||
      subject.owner_route !== route
    )
      return;
    // A concurrent successful retry may already have claimed the operation.
    this.sqlite
      .prepare(`
      INSERT OR REPLACE INTO suite_turn_estimates
      SELECT ?, ?, ?, ?, ?, ? WHERE NOT EXISTS (
        SELECT 1 FROM conversation_operations WHERE scope=? AND operation_id=?
      )
    `)
      .run(
        scope,
        route,
        admission,
        conversation,
        operation,
        JSON.stringify(subject),
        scope,
        operation,
      );
  }

  suiteEstimates(
    scope: string,
    route: string,
    authority: string,
    conversation: string,
    after = "",
    payerRevision = 1,
  ) {
    const admission = queueAdmissionScope(authority, scope, route);
    if (!admission)
      throw new ConversationError(
        "configuration",
        "Restore the Chat authority.",
      );
    const rows = this.sqlite
      .prepare<
        [string, string, string, string, string, string, number],
        { operationId: string; subject: string }
      >(`
      WITH target(scope,route,admission,conversation,cursor,estimate_scope) AS (VALUES(?,?,?,?,?,?))
      SELECT e.operation_id AS operationId, e.subject FROM suite_turn_estimates e, target t
        WHERE e.operation_id>t.cursor AND e.scope=t.scope AND e.route_id=t.route AND e.admission_scope=t.estimate_scope AND e.conversation_id=t.conversation
      UNION ALL
      SELECT q.queue_operation_id, q.estimate_subject FROM conversation_queue_releases q
        JOIN conversation_operations o ON o.scope=q.scope AND o.operation_id=q.queue_operation_id, target t
        WHERE q.queue_operation_id>t.cursor AND q.scope=t.scope AND q.route_id=t.route AND q.admission_scope=t.admission AND o.conversation_id=t.conversation
          AND q.state='waiting' AND q.estimate_subject IS NOT NULL AND q.estimate_payer_revision=?
      ORDER BY operationId LIMIT 101
    `)
      .all(
        scope,
        route,
        admission,
        conversation,
        after,
        estimateAdmission(admission, payerRevision),
        payerRevision,
      );
    const requests = rows.slice(0, 100).map(({ operationId, subject }) => ({
      operationId,
      estimateSubject: JSON.parse(subject) as EstimateSubject,
    }));
    return {
      requests,
      ...(rows.length > requests.length && {
        nextAfter: requests.at(-1)?.operationId,
      }),
    };
  }

  queueReviews(scope: string, routeId: string, admissionScope: string) {
    return this.sqlite
      .prepare<
        [string, string, string],
        {
          queueId: string;
          state: "review" | "rejected";
          approvalId: string | null;
        }
      >(`
        SELECT o.owner_attempt_id AS queueId, q.state, q.approval_id AS approvalId
        FROM conversation_queue_releases AS q JOIN conversation_operations AS o
          ON o.scope = q.scope AND o.operation_id = q.queue_operation_id
        WHERE q.scope = ? AND q.route_id = ? AND q.admission_scope = ?
          AND q.state IN ('review', 'rejected') AND o.owner_attempt_id IS NOT NULL
        ORDER BY q.rowid DESC LIMIT 100
      `)
      .all(scope, routeId, admissionScope);
  }

  // Enroll only new, explicitly selected paired messages. The operation and
  // its release key must survive a crash before the enqueue reply together.
  claimProjectQueue(
    input: NewEntry,
    admissionScope: string,
    dispatchKey: string,
  ) {
    return this.sqlite
      .transaction(() => {
        const result = this.claim(input);
        if (result.created)
          this.sqlite
            .prepare(`
        INSERT INTO conversation_queue_releases
          (scope,route_id,admission_scope,queue_operation_id,dispatch_key,state,next_check_at)
        VALUES (?, ?, ?, ?, ?, 'waiting', 0)
      `)
            .run(
              input.scope,
              input.routeId,
              admissionScope,
              input.operationId,
              dispatchKey,
            );
        return result;
      })
      .immediate();
  }

  nextProjectQueue(
    scope: string,
    routeId: string,
    admissionScope: string,
    now: number,
    meter?: string,
  ) {
    // Claim discovery before Suite resolves the payer. A missing payer or a
    // stopped relay must not pin every later conversation behind this one.
    return this.sqlite
      .transaction(() => {
        const due = this.sqlite
          .prepare<
            [string, string, string, number, string | null],
            Omit<ProjectQueueTarget, "leaseKey">
          >(`
      SELECT o.conversation_id AS conversationId, q.queue_operation_id AS queueOperationId
      FROM conversation_queue_releases q JOIN conversation_operations o
        ON o.scope=q.scope AND o.route_id=q.route_id AND o.operation_id=q.queue_operation_id
      WHERE q.scope=? AND q.route_id=? AND q.admission_scope=? AND q.next_check_at<=?
        AND q.dispatch_key GLOB 'project-release:*' AND o.kind='queue'
        AND o.queue_meter_authority IS ?
        AND o.conversation_id IS NOT NULL AND o.policy_decision_id IS NOT NULL
        AND o.status IN ('accepted','pending','uncertain')
      ORDER BY q.next_check_at, q.rowid LIMIT 1
    `)
          .get(scope, routeId, admissionScope, now, meter ?? null);
        if (!due) return;
        const leaseKey = randomUUID();
        this.sqlite
          .prepare(`
        UPDATE conversation_queue_releases SET lease_key=?,next_check_at=?
          WHERE scope=? AND route_id=? AND admission_scope=? AND queue_operation_id=?
      `)
          .run(
            leaseKey,
            now + 60000,
            scope,
            routeId,
            admissionScope,
            due.queueOperationId,
          );
        return { ...due, leaseKey };
      })
      .immediate();
  }

  private eligibleQueueRelease(
    scope: string,
    routeId: string,
    admissionScope: string,
    authorities: QueueReleaseAuthorities,
    dueBy: number,
  ) {
    return this.sqlite
      .prepare<
        [
          string,
          string,
          string,
          string | null,
          string,
          number,
          number,
          number,
          number,
        ],
        { operation_id: string; check_at: number }
      >(`
        SELECT o.operation_id, coalesce(q.next_check_at, 0) AS check_at
        FROM conversation_operations AS o
        LEFT JOIN conversation_queue_releases AS q ON q.scope = o.scope AND q.route_id = o.route_id
          AND q.queue_operation_id = o.operation_id AND q.admission_scope = ?
        WHERE o.scope = ? AND o.route_id = ?
          AND (o.queue_meter_authority IS NULL OR o.queue_meter_authority = ?)
          AND ((o.kind = 'queue' AND CASE WHEN o.operation_id GLOB ? THEN ? ELSE ? END)
            OR (? AND o.kind IN ('peer-message', 'parent-notification')))
          AND o.status IN ('accepted', 'pending', 'uncertain')
          AND o.conversation_id IS NOT NULL AND o.policy_decision_id IS NOT NULL
          AND (q.queue_operation_id IS NULL OR q.next_check_at <= ?)
        ORDER BY check_at, o.rowid LIMIT 1
      `)
      .get(
        admissionScope,
        scope,
        routeId,
        authorities.meter ?? null,
        `${SUPERVISION_OPERATION_PREFIX}*`,
        Number(authorities.supervision),
        Number(!authorities.supervisionOnly),
        Number(authorities.delegation && !authorities.supervisionOnly),
        dueBy,
      );
  }

  nextQueueCheck(
    scope: string,
    routeId: string,
    admissionScope: string,
    authorities: QueueReleaseAuthorities,
  ) {
    return (
      this.eligibleQueueRelease(
        scope,
        routeId,
        admissionScope,
        authorities,
        Number.MAX_SAFE_INTEGER,
      )?.check_at ?? null
    );
  }

  claimQueueRelease(
    scope: string,
    routeId: string,
    admissionScope: string,
    now: number,
    leaseUntil: number,
    key: string,
    authorities: QueueReleaseAuthorities,
  ) {
    return this.sqlite
      .transaction(() => {
        const project = authorities.project;
        if (project) {
          const meter = this.get(
            scope,
            project.queueOperationId,
          )?.queueMeterAuthority;
          if ((meter ?? undefined) !== authorities.meter) return;
          const due = this.queueRelease(
            scope,
            routeId,
            admissionScope,
            project.queueOperationId,
          );
          if (
            !due ||
            due.leaseKey !== project.leaseKey ||
            !due.nextCheckAt ||
            due.nextCheckAt <= now ||
            due.conversationId !== project.conversationId ||
            !due.dispatchKey.startsWith("project-release:")
          )
            return;
        }
        const candidate = project
          ? { operation_id: project.queueOperationId }
          : this.eligibleQueueRelease(
              scope,
              routeId,
              admissionScope,
              authorities,
              now,
            );
        if (!candidate) return undefined;
        this.sqlite
          .prepare(`
        INSERT INTO conversation_queue_releases
          (scope, route_id, admission_scope, queue_operation_id, dispatch_key, state, next_check_at, lease_key)
        VALUES (?, ?, ?, ?, ?, 'waiting', ?, ?)
        ON CONFLICT (scope, route_id, admission_scope, queue_operation_id)
          DO UPDATE SET next_check_at = excluded.next_check_at, lease_key = excluded.lease_key
      `)
          .run(
            scope,
            routeId,
            admissionScope,
            candidate.operation_id,
            key,
            leaseUntil,
            key,
          );
        return this.queueRelease(
          scope,
          routeId,
          admissionScope,
          candidate.operation_id,
        );
      })
      .immediate();
  }

  finishQueueRelease(
    scope: string,
    routeId: string,
    admissionScope: string,
    release: QueueRelease,
    changes: QueueReleaseUpdate,
  ) {
    this.sqlite
      .prepare(`
      UPDATE conversation_queue_releases
      SET state = ?, detail = ?, next_check_at = ?, approval_id = ?, dispatch_key = ?,
          estimate_subject = ?, estimate_payer_revision = ?, lease_key = NULL
      WHERE scope = ? AND route_id = ? AND admission_scope = ? AND queue_operation_id = ? AND lease_key = ?
    `)
      .run(
        changes.state,
        changes.detail,
        changes.nextCheckAt,
        changes.approvalId === undefined
          ? release.approvalId
          : changes.approvalId,
        changes.dispatchKey ?? release.dispatchKey,
        changes.estimateSubject
          ? JSON.stringify(changes.estimateSubject)
          : null,
        changes.estimatePayerRevision ?? null,
        scope,
        routeId,
        admissionScope,
        release.queueOperationId,
        release.leaseKey,
      );
  }

  changes(
    scope: string,
    route: string,
    kinds: readonly string[],
    after: number,
    limit: number,
  ) {
    return readOperationFeed(
      this.sqlite,
      { scope, id: route, kinds },
      after,
      limit,
    );
  }

  list(scope: string, routeId: string, after: number, limit: number) {
    const cursor = sql<number>`rowid`;
    const rows = this.db
      .select({ cursor, entry: operations })
      .from(operations)
      .where(
        and(
          eq(operations.scope, scope),
          eq(operations.routeId, routeId),
          gt(cursor, after),
        ),
      )
      .orderBy(asc(cursor))
      .limit(limit + 1)
      .all();
    const page = rows.slice(0, limit);
    return {
      records: page,
      nextAfter: rows.length > limit ? (page.at(-1)?.cursor ?? null) : null,
    };
  }

  claim(input: NewEntry) {
    const created =
      this.db.insert(operations).values(input).onConflictDoNothing().run()
        .changes === 1;
    return { created, entry: this.require(input.scope, input.operationId) };
  }

  retainAutomationOrigin(entry: JournalEntry, input: AutomationOrigin) {
    const origin = automationOriginSchema.parse(input);
    const saved =
      this.db
        .update(operations)
        .set({ automationOrigin: origin })
        .where(
          and(
            this.key(entry.scope, entry.operationId),
            eq(operations.routeId, entry.routeId),
            eq(operations.ownerOperationId, entry.ownerOperationId),
            eq(operations.digest, entry.digest),
            isNull(operations.automationOrigin),
          ),
        )
        .returning()
        .get() ?? this.require(entry.scope, entry.operationId);
    if (
      saved.routeId !== entry.routeId ||
      saved.ownerOperationId !== entry.ownerOperationId ||
      saved.digest !== entry.digest ||
      canonicalDigest(saved.automationOrigin) !== canonicalDigest(origin)
    )
      throw new ConversationError(
        "conflict",
        "This operation already has a different automation origin.",
      );
    return saved;
  }

  beginDelegationHandoff(entry: JournalEntry, canDispatch?: () => boolean) {
    return this.sqlite
      .transaction(() => {
        const current = this.require(entry.scope, entry.operationId);
        if (
          canDispatch?.() === false ||
          (current.delegationHandoff !== null && !canDispatch) ||
          current.error?.code === "admission_expired" ||
          current.error?.code === "automation_project_budget_reached" ||
          current.error?.code === "event_source_revoked" ||
          current.error?.code === "verified_run_incident" ||
          current.error?.code === "authority_revoked"
        )
          return false;
        if (current.delegationRouteAuthority && !current.delegationRouteStarted)
          this.db
            .update(operations)
            .set({ delegationRouteStarted: true })
            .where(this.key(entry.scope, entry.operationId))
            .run();
        if (current.delegationHandoff === "pending")
          this.db
            .update(operations)
            .set({ delegationHandoff: "started" })
            .where(this.key(entry.scope, entry.operationId))
            .run();
        return true;
      })
      .immediate();
  }

  requireCancellationHandoff(entry: JournalEntry) {
    return (
      this.db
        .update(operations)
        .set({ delegationHandoff: "pending" })
        .where(
          and(
            this.key(entry.scope, entry.operationId),
            eq(operations.routeId, entry.routeId),
            eq(operations.kind, "delegate-cancel"),
            eq(operations.digest, entry.digest),
            isNull(operations.delegationHandoff),
          ),
        )
        .returning()
        .get() ?? this.require(entry.scope, entry.operationId)
    );
  }

  launchApproval(
    kind: "batch" | "supervised",
    scope: string,
    operationKey: string,
    authority: string | undefined,
    digest: string,
    approvalId?: string,
  ) {
    // Preflight can request review before there is a journaled operation.
    const table =
      kind === "batch"
        ? "conversation_batch_approvals"
        : "supervised_start_approvals";
    if (approvalId && authority)
      this.sqlite
        .prepare(`
        INSERT INTO ${table}(scope, operation_key, authority, request_digest, approval_id)
        VALUES (?, ?, ?, ?, ?) ON CONFLICT(scope, operation_key) DO NOTHING
      `)
        .run(scope, operationKey, authority, digest, approvalId);
    const saved = this.sqlite
      .prepare<[string, string], DelegationActionApproval>(`
      SELECT authority, request_digest AS requestDigest, approval_id AS approvalId
      FROM ${table} WHERE scope = ? AND operation_key = ?
    `)
      .get(scope, operationKey);
    if (
      saved &&
      (saved.authority !== authority ||
        saved.requestDigest !== digest ||
        (approvalId && saved.approvalId !== approvalId))
    )
      throw new ConversationError(
        "authority_changed",
        kind === "batch"
          ? "Recover the original reviewed batch and Sentinel authority."
          : "Recover the original reviewed supervisor operation and Sentinel authority.",
      );
    return saved?.approvalId;
  }

  delegationActionApproval(entry: JournalEntry) {
    return this.sqlite
      .prepare<[string, string], DelegationActionApproval>(`
        SELECT authority, request_digest AS requestDigest, approval_id AS approvalId
        FROM delegation_action_approvals WHERE scope = ? AND operation_id = ?
      `)
      .get(entry.scope, entry.operationId);
  }

  retainDelegationActionApproval(
    entry: JournalEntry,
    approval: DelegationActionApproval,
    approved: boolean,
  ) {
    const saved = this.sqlite
      .prepare(`
      INSERT INTO delegation_action_approvals(scope, operation_id, authority, request_digest, approval_id)
      VALUES (?, ?, ?, ?, ?)
      ON CONFLICT(scope, operation_id) DO UPDATE SET approval_id = excluded.approval_id
      WHERE ? AND authority = excluded.authority AND request_digest = excluded.request_digest
    `)
      .run(
        entry.scope,
        entry.operationId,
        approval.authority,
        approval.requestDigest,
        approval.approvalId,
        Number(approved),
      );
    if (approved && saved.changes !== 1)
      throw new ConversationError(
        "request_changed",
        "The evidence bound to this delegated action's review has changed.",
      );
  }

  confirmUnsubmittedDelegation(
    scope: string,
    route: string,
    operationId: string,
    reason: UnsubmittedDelegationReason = "admission_expired",
  ) {
    return this.sqlite
      .transaction(() => {
        const entry = this.get(scope, operationId);
        if (!entry) return true;
        if (
          entry.routeId !== route ||
          entry.kind !== "delegate" ||
          (entry.delegationHandoff !== "pending" &&
            !(
              reason === "authority_revoked" &&
              entry.delegationRouteAuthority &&
              !entry.delegationRouteStarted
            )) ||
          entry.ownerAttemptId ||
          entry.assignmentId
        )
          return false;
        if (
          reason === "authority_revoked" &&
          entry.status !== "pending" &&
          entry.status !== "uncertain"
        )
          return entry.status === "failed" && entry.error?.code === reason;
        this.finish(entry, {
          status: "failed",
          ...(entry.providerStartAuthority &&
            !entry.groupOperationId && { providerStartUnsubmitted: true }),
          error: {
            code: reason,
            message:
              reason === "admission_expired"
                ? "The Work admission deadline has elapsed."
                : reason === "authority_revoked"
                  ? "Delegation dispatch authority expired before handoff."
                  : "The Work launch lost its automation dispatch authority.",
          },
        });
        return true;
      })
      .immediate();
  }

  supervisedProviderStartReceipts(
    scope: string,
    route: string,
    authority: string,
    after: number,
  ) {
    const cursor = sql<number>`rowid`;
    return this.db
      .select({ cursor, entry: operations })
      .from(operations)
      .where(
        and(
          gt(cursor, after),
          eq(operations.scope, scope),
          eq(operations.routeId, route),
          eq(operations.kind, "start"),
          sql`${operations.operationId} GLOB ${`${SUPERVISION_OPERATION_PREFIX}*`}`,
          eq(operations.providerStartAuthority, authority),
          eq(operations.providerStartReported, false),
          or(
            inArray(operations.status, ["pending", "uncertain", "completed"]),
            eq(operations.providerStartUnsubmitted, true),
          ),
          sql`coalesce(json_extract(${operations.error}, '$.code'), '') <> 'provider_start_waiting'`,
        ),
      )
      .orderBy(asc(cursor))
      .limit(8)
      .all();
  }

  batchReviews(entry: JournalEntry, authority?: string) {
    const reviews = this.sqlite
      .prepare<
        [string, string],
        {
          member: string;
          authority: string;
          approval: string;
        }
      >(`
      SELECT member_id AS member, authority, approval_id AS approval
      FROM conversation_batch_reviews WHERE scope = ? AND batch_id = ?
    `)
      .all(entry.scope, entry.operationId);
    if (
      reviews.some(
        (row) =>
          row.authority !== authority ||
          !entry.memberOperationIds?.includes(row.member),
      )
    )
      throw new ConversationError(
        "authority_changed",
        "Recover the reviewed batch with its original Sentinel authority.",
      );
    return new Map(reviews.map((row) => [row.member, row.approval]));
  }

  retainBatchReview(
    entry: JournalEntry,
    member: string,
    authority: string,
    approval: string,
  ) {
    // Before admission there is no owner operation. Retain the review on the
    // batch, whose digest already binds the ordered launches and concurrency.
    this.sqlite
      .transaction(() => {
        this.sqlite
          .prepare(`
        INSERT INTO conversation_batch_reviews(scope, batch_id, member_id, authority, approval_id)
        VALUES (?, ?, ?, ?, ?) ON CONFLICT(scope, batch_id, member_id) DO NOTHING
      `)
          .run(entry.scope, entry.operationId, member, authority, approval);
        if (this.batchReviews(entry, authority).get(member) !== approval)
          throw new ConversationError(
            "conflict",
            "This batch member already has a different review.",
          );
      })
      .immediate();
  }

  pinBatchProviderAuthority(
    entry: JournalEntry,
    authority: string,
    decision: string,
  ) {
    this.db
      .update(operations)
      .set({ batchProviderAuthority: authority, policyDecisionId: decision })
      .where(
        and(
          eq(operations.scope, entry.scope),
          eq(operations.operationId, entry.operationId),
          eq(operations.kind, "batch"),
          eq(operations.routeId, entry.routeId),
          eq(operations.digest, entry.digest),
          eq(operations.status, "pending"),
          isNull(operations.batchProviderAuthority),
        ),
      )
      .run();
    return this.require(entry.scope, entry.operationId);
  }

  claimProviderStart(input: NewEntry, digest: string, proof: string) {
    return this.sqlite
      .transaction(() => {
        const result = this.claim(input);
        if (result.created)
          this.retainProviderStartProof(result.entry, digest, proof);
        return result;
      })
      .immediate();
  }

  markProviderStartReported(entry: JournalEntry) {
    this.db
      .update(operations)
      .set({ providerStartReported: true })
      .where(
        and(
          this.key(entry.scope, entry.operationId),
          eq(operations.ownerOperationId, entry.ownerOperationId),
        ),
      )
      .run();
    return this.require(entry.scope, entry.operationId);
  }

  recordDispatchDecision(
    entry: JournalEntry,
    decisionId: string,
    providerStart?: { authority: string; digest: string; proof: string },
    delegationLaunch?: NonNullable<JournalEntry["launch"]>,
  ) {
    return this.sqlite
      .transaction(() => {
        const updated = this.db
          .update(operations)
          .set({
            policyDecisionId: decisionId,
            providerStartAuthority: providerStart?.authority,
            ...(entry.kind === "delegate" &&
              delegationLaunch && { launch: delegationLaunch }),
          })
          .where(
            and(
              this.key(entry.scope, entry.operationId),
              inArray(operations.status, ["pending", "uncertain"]),
              or(
                isNull(operations.providerStartAuthority),
                providerStart &&
                  eq(
                    operations.providerStartAuthority,
                    providerStart.authority,
                  ),
              ),
            ),
          )
          .run();
        const current = this.require(entry.scope, entry.operationId);
        if (updated.changes === 1 && providerStart)
          this.retainProviderStartProof(
            current,
            providerStart.digest,
            providerStart.proof,
          );
        return current;
      })
      .immediate();
  }

  recordCancellationRevision(
    entry: JournalEntry,
    revision: string,
    policyDecisionId?: string,
  ) {
    this.db
      .update(operations)
      .set({ cancellationControlRevision: revision, policyDecisionId })
      .where(
        and(
          this.key(entry.scope, entry.operationId),
          eq(operations.kind, "delegate-cancel"),
          inArray(operations.status, ["pending", "uncertain"]),
          or(
            isNull(operations.cancellationControlRevision),
            eq(operations.cancellationControlRevision, revision),
          ),
        ),
      )
      .run();
    return this.require(entry.scope, entry.operationId);
  }

  recordReplacementRevision(entry: JournalEntry, revision: string) {
    this.db
      .update(operations)
      .set({ replacementControlRevision: revision })
      .where(
        and(
          this.key(entry.scope, entry.operationId),
          eq(operations.kind, "delegate"),
          isNotNull(operations.predecessorOperationId),
          isNull(operations.replacementControlRevision),
          inArray(operations.status, ["pending", "uncertain"]),
        ),
      )
      .run();
    return this.require(entry.scope, entry.operationId);
  }

  claimGroup(group: NewEntry, members: NewEntry[]) {
    return this.sqlite
      .transaction(() => {
        const claimed = this.claim(group);
        if (claimed.created)
          this.db
            .insert(operations)
            .values(
              members.map((member) => ({
                ...member,
                groupOperationId: group.operationId,
              })),
            )
            .run();
        return claimed.entry;
      })
      .immediate();
  }

  recordGroupCapacity(
    entry: JournalEntry,
    state: "reserved" | "released",
    startRateRequired = false,
    funded?: boolean,
  ) {
    this.db
      .update(operations)
      .set({
        groupCapacityState: state,
        delegationFunded: funded,
        ...(startRateRequired
          ? {
              groupStartState: sql`coalesce(${operations.groupStartState}, 'required')`,
            }
          : {}),
      })
      .where(
        and(
          this.key(entry.scope, entry.operationId),
          isNotNull(operations.groupOperationId),
          or(
            isNull(operations.groupCapacityState),
            eq(operations.groupCapacityState, "reserved"),
          ),
        ),
      )
      .run();
    return this.require(entry.scope, entry.operationId);
  }

  confirmGroupStart(entry: JournalEntry) {
    this.db
      .update(operations)
      .set({ groupStartState: "confirmed" })
      .where(
        and(
          this.key(entry.scope, entry.operationId),
          eq(operations.ownerOperationId, entry.ownerOperationId),
          eq(operations.groupCapacityState, "reserved"),
          eq(operations.groupStartState, "required"),
        ),
      )
      .run();
    return this.require(entry.scope, entry.operationId);
  }

  retainProviderStartProof(entry: JournalEntry, digest: string, proof: string) {
    this.sqlite
      .prepare(`
      INSERT INTO delegation_provider_proofs(scope, operation_id, digest, proof)
      VALUES (?, ?, ?, ?) ON CONFLICT(scope, operation_id, digest) DO NOTHING
    `)
      .run(entry.scope, entry.operationId, digest, proof);
  }

  providerStartProof(entry: JournalEntry, digest: string) {
    return this.sqlite
      .prepare<[string, string, string], { proof: string }>(`
      SELECT proof FROM delegation_provider_proofs WHERE scope=? AND operation_id=? AND digest=?
    `)
      .get(entry.scope, entry.operationId, digest)?.proof;
  }

  reservedGroupAttempts(scope: string, route: string) {
    return this.db
      .select()
      .from(operations)
      .where(
        and(
          eq(operations.scope, scope),
          eq(operations.routeId, route),
          eq(operations.groupCapacityState, "reserved"),
        ),
      )
      .all();
  }

  pendingDelegationSeals(scope: string, route: string) {
    return this.db
      .select()
      .from(operations)
      .where(
        and(
          eq(operations.scope, scope),
          eq(operations.routeId, route),
          eq(operations.kind, "delegate"),
          eq(operations.status, "failed"),
          or(
            eq(operations.delegationHandoff, "pending"),
            and(
              isNotNull(operations.delegationRouteAuthority),
              eq(operations.delegationRouteStarted, false),
            ),
          ),
          isNotNull(operations.groupOperationId),
          isNotNull(operations.policyDecisionId),
          or(
            isNull(operations.groupCapacityState),
            eq(operations.groupCapacityState, "reserved"),
          ),
          sql`json_extract(${operations.error}, '$.code') = 'authority_revoked'`,
        ),
      )
      .all();
  }

  claimReplacement(input: NewEntry, predecessor: JournalEntry) {
    return this.sqlite
      .transaction(() => {
        const existing =
          this.get(input.scope, input.operationId) ??
          this.replacementOf(predecessor);
        return existing
          ? { created: false, entry: existing }
          : this.claim(input);
      })
      .immediate();
  }

  claimAdoption(input: NewEntry & { assignmentId: string }) {
    return this.sqlite
      .transaction(() => {
        const existing =
          this.get(input.scope, input.operationId) ??
          this.db
            .select()
            .from(operations)
            .where(
              and(
                eq(operations.routeId, input.routeId),
                eq(operations.kind, "delegate"),
                or(
                  eq(operations.assignmentId, input.assignmentId),
                  eq(operations.ownerOperationId, input.ownerOperationId),
                ),
              ),
            )
            .get();
        return existing ?? this.claim(input).entry;
      })
      .immediate();
  }

  replacementOf(entry: JournalEntry) {
    return this.db
      .select()
      .from(operations)
      .where(
        and(
          eq(operations.scope, entry.scope),
          eq(operations.routeId, entry.routeId),
          eq(operations.kind, "delegate"),
          eq(operations.predecessorOperationId, entry.operationId),
        ),
      )
      .get();
  }

  groupMembers(group: JournalEntry) {
    const keys = group.memberOperationIds;
    if (!keys?.length)
      throw new Error("The delegation group has no recorded members.");
    const rows = this.db
      .select()
      .from(operations)
      .where(
        and(
          eq(operations.scope, group.scope),
          eq(operations.routeId, group.routeId),
          eq(operations.kind, "delegate"),
          inArray(operations.operationId, keys),
        ),
      )
      .all();
    const byKey = new Map(rows.map((row) => [row.operationId, row]));
    return keys.map((key) => {
      const member = byKey.get(key);
      if (!member)
        throw new Error("A recorded delegation group member is missing.");
      return member;
    });
  }

  startQueuedAssignments(group: JournalEntry, concurrency: number) {
    return this.sqlite
      .transaction(() => {
        const members = this.groupMembers(group);
        const inFlight = members.filter(
          ({ status }) => status === "pending" || status === "uncertain",
        ).length;
        const available = concurrency - inFlight;
        if (available <= 0) return [];
        const queued = members
          .filter(({ status }) => status === "queued")
          .slice(0, available);
        if (!queued.length) return [];
        this.db
          .update(operations)
          .set({ status: "pending" })
          .where(
            and(
              eq(operations.scope, group.scope),
              inArray(
                operations.operationId,
                queued.map(({ operationId }) => operationId),
              ),
            ),
          )
          .run();
        return queued.map(
          (member): JournalEntry => ({ ...member, status: "pending" }),
        );
      })
      .immediate();
  }

  requeueUnsubmittedAssignment(
    entry: JournalEntry,
    waitingForCapacity = false,
    error: JournalEntry["error"] = null,
  ) {
    this.db
      .update(operations)
      .set({ status: "queued", error })
      .where(
        and(
          this.key(entry.scope, entry.operationId),
          eq(operations.kind, "delegate"),
          inArray(operations.status, ["pending", "uncertain"]),
          isNull(operations.ownerAttemptId),
          waitingForCapacity
            ? isNull(operations.groupCapacityState)
            : isNull(operations.policyDecisionId),
        ),
      )
      .run();
  }

  finish(entry: JournalEntry, outcome: Outcome) {
    const previous: JournalEntry["status"][] = ["pending", "uncertain"];
    if (
      (entry.kind === "parent-notification" ||
        entry.kind === "peer-message" ||
        entry.kind === "delegate-cancel" ||
        entry.kind === "interrupt" ||
        entry.kind === "close") &&
      ["completed", "failed"].includes(outcome.status)
    ) {
      previous.push("accepted");
    }
    this.db
      .update(operations)
      .set(outcome)
      .where(
        and(
          this.key(entry.scope, entry.operationId),
          inArray(operations.status, previous),
          entry.kind === "close" && outcome.status === "completed"
            ? or(
                isNull(operations.closeSessionId),
                eq(operations.closeSessionId, outcome.closeSessionId ?? ""),
              )
            : undefined,
        ),
      )
      .run();
    return this.require(entry.scope, entry.operationId);
  }

  delegatedParent(scope: string, routeId: string, conversationId: string) {
    const entries = this.db
      .select()
      .from(operations)
      .where(
        and(
          eq(operations.scope, scope),
          eq(operations.routeId, routeId),
          eq(operations.kind, "delegate"),
          eq(operations.conversationId, conversationId),
          eq(operations.status, "completed"),
        ),
      )
      .limit(2)
      .all();
    return entries.length === 1 ? entries[0] : undefined;
  }

  fundedWorker(
    scope: string,
    routeId: string,
    conversationId: string,
    authority: string,
  ) {
    const assignments = this.db
      .select()
      .from(operations)
      .where(
        and(
          eq(operations.scope, scope),
          eq(operations.routeId, routeId),
          eq(operations.conversationId, conversationId),
          eq(operations.kind, "delegate"),
          eq(operations.status, "completed"),
          eq(operations.delegationFunded, true),
        ),
      )
      .limit(2)
      .all();
    const [member] = assignments;
    if (
      assignments.length !== 1 ||
      !member?.groupOperationId ||
      !member.assignmentId ||
      !member.assignmentAttemptId ||
      !member.policyDecisionId
    )
      return;
    const group = this.get(scope, member.groupOperationId);
    if (
      group?.kind === "delegation-group" &&
      group.routeId === routeId &&
      group.groupPolicyAuthority === authority &&
      group.policyDecisionId
    )
      return member;
  }

  ownsConversation(scope: string, routeId: string, conversationId: string) {
    return (
      this.db
        .select({ id: operations.operationId })
        .from(operations)
        .where(
          and(
            eq(operations.scope, scope),
            eq(operations.routeId, routeId),
            eq(operations.conversationId, conversationId),
            inArray(operations.kind, ["start", "fork"]),
            eq(operations.status, "completed"),
          ),
        )
        .get() !== undefined
    );
  }

  delegationParentFork(scope: string, routeId: string, conversationId: string) {
    const records = this.db
      .select()
      .from(operations)
      .where(
        and(
          eq(operations.scope, scope),
          eq(operations.routeId, routeId),
          eq(operations.conversationId, conversationId),
          inArray(operations.kind, ["start", "fork"]),
          eq(operations.status, "completed"),
        ),
      )
      .limit(2)
      .all();
    const entry = records[0];
    if (
      records.length !== 1 ||
      entry?.kind !== "fork" ||
      !entry.parentConversationId ||
      entry.parentConversationId === conversationId ||
      !entry.policyDecisionId ||
      !this.ownsConversation(scope, routeId, entry.parentConversationId)
    )
      return undefined;
    return {
      operationId: entry.ownerOperationId,
      conversationId,
      forkParentId: entry.parentConversationId,
    };
  }

  turnLaunch(
    scope: string,
    routeId: string,
    conversationId: string,
    authority?: string,
    suite = false,
    captureScope?: string,
  ) {
    const captured =
      suite && typeof captureScope === "string" ? captureScope : undefined;
    const paired =
      suite && !captured
        ? this.get(scope, `connect-create:${conversationId}`)
        : undefined;
    const origin: JournalEntry | undefined = captured
      ? this.suiteCapturedLaunch(
          `suite-chat:${captured}`,
          routeId,
          conversationId,
        )
      : suite
        ? (this.suiteChatLaunch(scope, routeId, conversationId) ??
          this.suiteCapturedLaunch(scope, routeId, conversationId) ??
          paired)
        : this.delegationParentStart(scope, routeId, conversationId);
    const launch = origin?.launch;
    if (
      !launch ||
      (!launch.permissionMode &&
        !launch.capturedWorkerMode &&
        launch.maxBackgroundAgents === undefined)
    )
      return;
    if (
      !authority ||
      !origin.policyDecisionId ||
      origin.routeId !== routeId ||
      origin.status !== "completed" ||
      launch.provider !== "codex" ||
      (suite && origin.kind !== "suite-chat")
    )
      throw new ConversationError(
        "authority_required",
        "Restore the original enforcing Codex launch before starting another turn.",
      );
    return {
      turn_launch_decision_id: origin.policyDecisionId,
      ...(origin.forkDecisionId && { fork_decision_id: origin.forkDecisionId }),
      ...(captured && {
        capture_launch_scope: captured,
        capture_launch_target: conversationId,
      }),
      provider: launch.provider,
      environment_id: launch.environmentId,
      working_directory: hash(launch.cwd),
      ...(origin === paired && { paired_chat_id: conversationId }),
    };
  }

  delegationParentStart(
    scope: string,
    routeId: string,
    conversationId: string,
    purpose: "access" | "resources" | "quota" | "lineage" = "access",
  ) {
    const forks: Pick<
      JournalEntry,
      "resourceSnapshotRef" | "policyDecisionId"
    >[] = [];
    const seen = new Set<string>();
    let id: string | null = conversationId;
    while (id && !seen.has(id)) {
      seen.add(id);
      const entries: JournalEntry[] = this.db
        .select()
        .from(operations)
        .where(
          and(
            eq(operations.scope, scope),
            eq(operations.routeId, routeId),
            eq(operations.conversationId, id),
            inArray(
              operations.kind,
              purpose === "quota"
                ? ["start", "fork", "delegate"]
                : ["start", "fork"],
            ),
            eq(operations.status, "completed"),
          ),
        )
        .limit(2)
        .all();
      if (entries.length > 1)
        throw new ConversationError(
          "quota_evidence_changed",
          "More than one completed launch claims the same conversation.",
        );
      const entry = entries[0];
      if (!entry) return undefined;
      if (purpose === "quota" && entry.kind !== "fork") return entry;
      if (entry.kind === "start") {
        if (purpose === "lineage") {
          if (!entry.launch?.lineageAuthority) return;
          if (
            !entry.policyDecisionId ||
            forks.some((fork) => !fork.policyDecisionId)
          )
            throw new ConversationError(
              "authority_required",
              "Recover the original launch and fork decisions.",
            );
          return {
            ...entry,
            forkDecisionId: forks[0]?.policyDecisionId ?? undefined,
          };
        }
        const pinned =
          entry.launch?.permissionMode ||
          entry.launch?.maxBackgroundAgents !== undefined;
        if (pinned && forks.some((fork) => !fork.policyDecisionId))
          throw new ConversationError(
            "authority_required",
            "The fork has no retained policy decision.",
          );
        const root =
          pinned && forks[0]?.policyDecisionId
            ? { ...entry, forkDecisionId: forks[0].policyDecisionId }
            : entry;
        if (purpose === "resources") {
          if (
            entry.launch?.runtimeResourceBinding &&
            forks.some(
              (fork) =>
                !fork.policyDecisionId ||
                fork.resourceSnapshotRef !== entry.resourceSnapshotRef,
            )
          )
            throw new ConversationError(
              "resource_changed",
              "The fork did not retain the reviewed launch snapshot.",
            );
          return root;
        }
        return id === conversationId || entry.launch?.disableGoals || pinned
          ? root
          : undefined;
      }
      forks.push(entry);
      id = entry.parentConversationId;
    }
    return undefined;
  }

  conversationStart(scope: string, routeId: string, conversationId: string) {
    return this.db
      .select({ launch: operations.launch })
      .from(operations)
      .where(
        and(
          eq(operations.scope, scope),
          eq(operations.routeId, routeId),
          eq(operations.conversationId, conversationId),
          eq(operations.kind, "start"),
          eq(operations.status, "completed"),
        ),
      )
      .get()?.launch;
  }

  turnOrigin(
    scope: string,
    routeId: string,
    conversationId: string,
    turnId: string,
    ownerAttemptId: string,
  ) {
    const rows = this.db
      .select({
        ownerOperationId: operations.ownerOperationId,
        ownerAttemptId: operations.ownerAttemptId,
      })
      .from(operations)
      .where(
        and(
          eq(operations.scope, scope),
          eq(operations.routeId, routeId),
          eq(operations.conversationId, conversationId),
          eq(operations.turnId, turnId),
          eq(operations.ownerAttemptId, ownerAttemptId),
          or(
            and(
              eq(operations.status, "accepted"),
              inArray(operations.kind, ["send", "queue-dispatch", "command"]),
            ),
            and(
              eq(operations.status, "completed"),
              eq(operations.kind, "suite-chat"),
              isNotNull(operations.policyDecisionId),
            ),
          ),
        ),
      )
      .limit(2)
      .all();
    return rows.length === 1 ? rows[0] : undefined;
  }

  ownsExecution(scope: string, routeId: string, executionId: string) {
    return !!this.db
      .select({ id: operations.operationId })
      .from(operations)
      .where(
        and(
          eq(operations.scope, scope),
          eq(operations.routeId, routeId),
          eq(operations.executionId, executionId),
          eq(operations.kind, "native-start"),
          eq(operations.status, "completed"),
        ),
      )
      .get();
  }

  assignment(scope: string, routeId: string, assignmentId: string) {
    return this.db
      .select()
      .from(operations)
      .where(
        and(
          eq(operations.scope, scope),
          eq(operations.routeId, routeId),
          eq(operations.assignmentId, assignmentId),
          eq(operations.kind, "delegate"),
        ),
      )
      .get();
  }

  cancellationOrigins(assignment: JournalEntry, childOperationId: string) {
    if (
      !assignment.assignmentId ||
      !assignment.assignmentAttemptId ||
      !assignment.conversationId ||
      !assignment.turnId
    )
      return [];
    return this.db
      .select()
      .from(operations)
      .where(
        and(
          eq(operations.scope, assignment.scope),
          eq(operations.routeId, assignment.routeId),
          eq(operations.kind, "delegate-cancel"),
          eq(operations.assignmentId, assignment.assignmentId),
          eq(operations.assignmentAttemptId, assignment.assignmentAttemptId),
          eq(operations.conversationId, assignment.conversationId),
          eq(operations.turnId, assignment.turnId),
          isNotNull(operations.automationOrigin),
          or(
            eq(operations.ownerAttemptId, childOperationId),
            and(
              isNull(operations.ownerAttemptId),
              inArray(operations.status, ["pending", "uncertain", "accepted"]),
            ),
          ),
        ),
      )
      .all();
  }

  parentNotification(
    scope: string,
    routeId: string,
    assignmentId: string,
    attemptId: string,
  ) {
    return this.db
      .select()
      .from(operations)
      .where(
        and(
          eq(operations.scope, scope),
          eq(operations.routeId, routeId),
          eq(operations.assignmentId, assignmentId),
          eq(operations.assignmentAttemptId, attemptId),
          eq(operations.kind, "parent-notification"),
        ),
      )
      .get();
  }

  parentNotificationCandidates(
    scope: string,
    routeId: string,
    after: string,
    limit: number,
    admissionScope?: string,
  ) {
    const notification = alias(operations, "parent_delivery");
    const matches = and(
      eq(notification.scope, operations.scope),
      eq(notification.routeId, operations.routeId),
      eq(notification.assignmentId, operations.assignmentId),
      eq(notification.assignmentAttemptId, operations.assignmentAttemptId),
      eq(notification.kind, "parent-notification"),
    );
    const settled = this.db
      .select({ id: notification.operationId })
      .from(notification)
      .where(
        and(
          matches,
          or(
            inArray(notification.status, [
              "completed",
              "failed",
              "unsupported",
            ]),
            admissionScope
              ? sql`EXISTS (
              SELECT 1 FROM conversation_queue_releases AS release
              WHERE release.scope = ${notification.scope}
                AND release.route_id = ${notification.routeId}
                AND release.queue_operation_id = ${notification.operationId}
                AND release.admission_scope = ${admissionScope}
                AND release.state IN ('rejected', 'settled')
            )`
              : undefined,
          ),
        ),
      );
    const requested = this.db
      .select({ id: notification.operationId })
      .from(notification)
      .where(and(matches, isNotNull(notification.policyDecisionId)));
    return this.db
      .select()
      .from(operations)
      .where(
        and(
          eq(operations.scope, scope),
          eq(operations.routeId, routeId),
          eq(operations.kind, "delegate"),
          or(
            eq(operations.notifyParent, true),
            admissionScope ? exists(requested) : undefined,
          ),
          or(
            isNotNull(operations.assignmentId),
            inArray(operations.status, ["pending", "uncertain"]),
          ),
          gt(operations.operationId, after),
          notExists(settled),
        ),
      )
      .orderBy(operations.operationId)
      .limit(limit)
      .all();
  }

  close() {
    this.sqlite.close();
  }

  private require(scope: string, operationId: string) {
    const entry = this.get(scope, operationId);
    if (!entry)
      throw new Error("The conversation operation journal entry is missing.");
    return entry;
  }

  private key(scope: string, operationId: string) {
    return and(
      eq(operations.scope, scope),
      eq(operations.operationId, operationId),
    );
  }
}
