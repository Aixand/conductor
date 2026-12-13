import {
  closeSync,
  constants,
  fstatSync,
  mkdirSync,
  openSync,
  realpathSync,
  statSync,
} from "node:fs";
import { join } from "node:path";
import { installOperationFeed, readOperationFeed } from "@conductor/operations";
import Database from "better-sqlite3";
import {
  and,
  asc,
  eq,
  gt,
  inArray,
  isNotNull,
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
        "resume",
        "fork",
        "close",
        "interrupt",
        "steer",
        "answer",
        "queue",
        "native-start",
        "native-stop",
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
    routeId: text("route_id").notNull(),
    ownerOperationId: text("owner_operation_id").notNull(),
    ownerAttemptId: text("owner_attempt_id"),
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
      provider: string;
      environmentId: string;
      cwd: string;
    }>(),
    conversationId: text("conversation_id"),
    parentConversationId: text("parent_conversation_id"),
    executionId: text("execution_id"),
    assignmentId: text("assignment_id"),
    assignmentAttemptId: text("assignment_attempt_id"),
    predecessorOperationId: text("predecessor_operation_id"),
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
    error: text({ mode: "json" }).$type<{ code: string; message: string }>(),
  },
  (table) => [primaryKey({ columns: [table.scope, table.operationId] })],
);

export type JournalEntry = typeof operations.$inferSelect;
type NewEntry = typeof operations.$inferInsert;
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
      | "error"
    >
  >;

function privateDatabase(directory: string) {
  mkdirSync(directory, { recursive: true, mode: 0o700 });
  const home = realpathSync(directory);
  const info = statSync(home);
  const uid = process.getuid?.();
  if (
    uid === undefined ||
    !info.isDirectory() ||
    info.uid !== uid ||
    info.mode & 0o077
  ) {
    throw new Error(
      "The Conductor state directory must be private to the current user.",
    );
  }
  const path = join(home, "conversations.sqlite3");
  const file = openSync(
    path,
    constants.O_CREAT |
      constants.O_RDWR |
      constants.O_NOFOLLOW |
      constants.O_NONBLOCK,
    0o600,
  );
  try {
    const info = fstatSync(file);
    if (!info.isFile() || info.uid !== uid || info.mode & 0o077) {
      throw new Error("The Conductor database must be a private regular file.");
    }
  } finally {
    closeSync(file);
  }
  return new Database(path);
}

export class ConversationJournal {
  private readonly sqlite: Database.Database;
  private readonly db;

  constructor(directory: string) {
    this.sqlite = privateDatabase(directory);
    try {
      this.sqlite.pragma("busy_timeout = 5000");
      this.sqlite.pragma("journal_mode = WAL");
      this.sqlite.pragma("synchronous = FULL");
      this.sqlite
        .transaction(() => {
          const version = this.sqlite.pragma("user_version", { simple: true });
          if (version === 8) return;
          if (
            version !== 0 &&
            version !== 1 &&
            version !== 2 &&
            version !== 3 &&
            version !== 4 &&
            version !== 5 &&
            version !== 6 &&
            version !== 7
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
          this.sqlite.exec(`
            ALTER TABLE conversation_operations ADD COLUMN predecessor_operation_id TEXT;
            CREATE UNIQUE INDEX delegation_replacements
              ON conversation_operations (scope, route_id, predecessor_operation_id)
              WHERE predecessor_operation_id IS NOT NULL;
            PRAGMA user_version = 8;
          `);
        })
        .immediate();
      this.sqlite
        .transaction(() =>
          installOperationFeed(this.sqlite, "conversation_operations", {
            scope: "NEW.scope",
            route: "NEW.route_id",
            kind: "NEW.kind",
            key: "NEW.operation_id",
            evidence: `json_object('key', NEW.operation_id, 'kind', NEW.kind, 'status', NEW.status,
          'ownerOperationId', NEW.owner_operation_id, 'ownerAttemptId', NEW.owner_attempt_id,
          'conversationId', NEW.conversation_id, 'turnId', NEW.turn_id, 'executionId', NEW.execution_id,
          'parentConversationId', NEW.parent_conversation_id, 'assignmentId', NEW.assignment_id,
          'attemptId', NEW.assignment_attempt_id, 'predecessorOperationId', NEW.predecessor_operation_id,
          'memberOperationIds', json(NEW.member_operation_ids), 'detail', json_extract(NEW.error, '$.code'))`,
          }),
        )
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

  claimGroup(group: NewEntry, members: NewEntry[]) {
    return this.sqlite
      .transaction(() => {
        const claimed = this.claim(group);
        if (claimed.created) this.db.insert(operations).values(members).run();
        return claimed.entry;
      })
      .immediate();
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

  finish(entry: JournalEntry, outcome: Outcome) {
    const previous: JournalEntry["status"][] = ["pending", "uncertain"];
    if (
      (entry.kind === "parent-notification" ||
        entry.kind === "peer-message" ||
        entry.kind === "delegate-cancel") &&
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
        ),
      )
      .run();
    return this.require(entry.scope, entry.operationId);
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
  ) {
    const notification = alias(operations, "parent_delivery");
    const settled = this.db
      .select({ id: notification.operationId })
      .from(notification)
      .where(
        and(
          eq(notification.scope, operations.scope),
          eq(notification.routeId, operations.routeId),
          eq(notification.assignmentId, operations.assignmentId),
          eq(notification.assignmentAttemptId, operations.assignmentAttemptId),
          eq(notification.kind, "parent-notification"),
          inArray(notification.status, ["completed", "failed", "unsupported"]),
        ),
      );
    return this.db
      .select()
      .from(operations)
      .where(
        and(
          eq(operations.scope, scope),
          eq(operations.routeId, routeId),
          eq(operations.kind, "delegate"),
          eq(operations.notifyParent, true),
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
