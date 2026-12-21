import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { expect, it } from "vitest";
import { ConversationJournal } from "../packages/orchestration/conversation/dist/journal.js";
import {
  hash,
  queueAdmissionScope,
} from "../packages/orchestration/conversation/dist/scope.js";

it("refreshes unversioned queue estimates after a journal upgrade without losing the release", async () => {
  const directory = await mkdtemp(join(tmpdir(), "queue-estimates-"));
  const key = ["scope", "owner", "actor", "chat"] as const;
  const admission = queueAdmissionScope(key[2], key[0], key[1]);
  if (!admission) throw new Error("Expected an admission scope.");
  const releaseKey = [key[0], key[1], admission] as const;
  const subject = {
    operation: "conversation.queue_dispatch" as const,
    source: "plan",
    consumer_actor_id: "actor",
    owner_route: "owner",
    scope: hash(key[0]),
    estimate: { tokens: 40 },
    intent_digest: "a".repeat(64),
  };
  let journal = new ConversationJournal(directory);
  try {
    journal.claimProjectQueue(
      {
        scope: key[0],
        routeId: key[1],
        operationId: "enqueue",
        kind: "queue",
        conversationId: key[3],
        ownerOperationId: "owner-enqueue",
        digest: "original",
        status: "accepted",
        policyDecisionId: "allowed",
        ownerAttemptId: "attempt",
      },
      admission,
      "project-release:retry",
    );
    journal.close();
    const legacy = new DatabaseSync(join(directory, "conversations.sqlite3"));
    try {
      legacy.exec(
        "ALTER TABLE conversation_operations DROP COLUMN withdrawn_grant_id; ALTER TABLE conversation_operations DROP COLUMN delegation_policy_authority; ALTER TABLE conversation_operations DROP COLUMN suite_admission; ALTER TABLE conversation_queue_releases DROP COLUMN estimate_payer_revision; PRAGMA user_version=24;",
      );
      legacy
        .prepare("UPDATE conversation_queue_releases SET estimate_subject=?")
        .run(JSON.stringify(subject));
    } finally {
      legacy.close();
    }
    journal = new ConversationJournal(directory);
    expect(journal.suiteEstimates(...key)).toEqual({ requests: [] });
    expect(journal.queueRelease(...releaseKey, "enqueue")).not.toHaveProperty(
      "estimateSubject",
    );
    const project = journal.nextProjectQueue(...releaseKey, 1);
    if (!project) throw new Error("Missing upgraded queue");
    const lease = journal.claimQueueRelease(...releaseKey, 2, 60002, "fresh", {
      project,
      delegation: false,
      supervision: false,
    });
    if (!lease) throw new Error("Missing upgraded lease");
    expect(lease.dispatchKey).toBe("project-release:retry");
    const update = {
      state: "waiting" as const,
      detail: "budget_estimate_unverified",
      nextCheckAt: 10002,
      estimateSubject: subject,
      estimatePayerRevision: 3,
    };
    journal.finishQueueRelease(...releaseKey, lease, update);
    journal.finishQueueRelease(...releaseKey, lease, {
      ...update,
      estimatePayerRevision: 1,
    });
    expect(journal.suiteEstimates(...key)).toEqual({ requests: [] });
    expect(journal.suiteEstimates(...key, "", 3)).toEqual({
      requests: [{ operationId: "enqueue", estimateSubject: subject }],
    });
  } finally {
    journal.close();
    await rm(directory, { recursive: true, force: true });
  }
});

it("pages outstanding Suite estimates by authority and removes them at admission", async () => {
  const directory = await mkdtemp(join(tmpdir(), "suite-estimates-"));
  const journal = new ConversationJournal(directory);
  try {
    const scope = "suite-chat:workspace";
    const key = [scope, "owner", "actor", "chat"] as const;
    const estimateSubject = {
      operation: "conversation.send" as const,
      source: "plan",
      consumer_actor_id: "actor",
      owner_route: "owner",
      scope: hash(scope),
      estimate: { tokens: 40 },
      intent_digest: "a".repeat(64),
    };
    const reason = "budget_estimate_unverified";
    journal.recordSuiteEstimate(...key, "bad-scope", reason, {
      ...estimateSubject,
      scope: hash("other"),
    });
    journal.recordSuiteEstimate(...key, "bad-owner", reason, {
      ...estimateSubject,
      owner_route: "other",
    });
    journal.recordSuiteEstimate(...key, "no-intent", reason, {
      ...estimateSubject,
      intent_digest: undefined,
    });
    journal.recordSuiteEstimate(
      ...key,
      "other-denial",
      "budget_usage_exhausted",
      estimateSubject,
    );
    for (let i = 0; i <= 100; i++)
      journal.recordSuiteEstimate(
        ...key,
        String(i).padStart(3, "0"),
        i === 100 ? "budget_estimate_stale" : reason,
        estimateSubject,
      );
    for (let i = 0; i < key.length; i++) {
      const other = [...key] as [string, string, string, string];
      other[i] = "unrelated";
      expect(journal.suiteEstimates(...other)).toEqual({ requests: [] });
    }
    const page = journal.suiteEstimates(...key);
    expect(page.nextAfter).toBe("099");
    expect(page.requests).toHaveLength(100);
    expect(journal.suiteEstimates(...key, page.nextAfter)).toEqual({
      requests: [{ operationId: "100", estimateSubject }],
    });
    journal.claim({
      scope,
      routeId: "owner",
      operationId: "100",
      ownerOperationId: "owner-100",
      kind: "send",
      digest: "request",
      status: "pending",
    });
    journal.recordSuiteEstimate(...key, "100", reason, estimateSubject);
    expect(journal.suiteEstimates(...key, page.nextAfter)).toEqual({
      requests: [],
    });
    expect(journal.suiteEstimates(...key).nextAfter).toBeUndefined();

    // A later payer revision can have exactly the same project and client.
    const returned = () => journal.suiteEstimates(...key, "", 3);
    expect(returned()).toEqual({ requests: [] });
    const revised = { ...estimateSubject, intent_digest: "b".repeat(64) };
    journal.recordSuiteEstimate(...key, "000", reason, revised, 3);
    journal.recordSuiteEstimate(...key, "000", "authorized", undefined, 1);
    expect(returned()).toEqual({
      requests: [{ operationId: "000", estimateSubject: revised }],
    });
    expect(journal.suiteEstimates(...key).requests).toHaveLength(99);
    journal.recordSuiteEstimate(...key, "000", "authorized", undefined, 3);
    expect(returned()).toEqual({ requests: [] });
  } finally {
    journal.close();
    await rm(directory, { recursive: true, force: true });
  }
});
