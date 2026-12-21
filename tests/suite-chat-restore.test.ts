import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, test, vi } from "vitest";
import { ConversationJournal } from "../packages/orchestration/conversation/dist/journal.js";
import { coordinateSuiteOperation } from "../packages/orchestration/conversation/dist/suite-operation.js";
import { verifyTerminalParent } from "../packages/orchestration/conversation/dist/suite-terminal-parent.js";

test(
  "Suite Chat continuations cannot omit or substitute local, captured or paired pins",
  async () => {
    const directory = await mkdtemp(join(tmpdir(), "chat-restore-"));
    const chat = randomUUID();
    const conversationId = randomUUID();
    const startupOperation = "suite-create:review";
    const owner = "a".repeat(64);
    const target = {
      provider: "codex",
      environmentId: "managed",
      cwd: directory,
      permissionMode: "read-only" as const,
    };
    const request = vi.fn(async () => {
      throw new Error("Unexpected owner request");
    });
    const transport = { request, receive: request };
    try {
      for (const key of Object.keys(process.env)) {
        if (
          key.startsWith("CONDUCTOR_SENTINEL_") ||
          key.startsWith("CONDUCTOR_SUITE_")
        )
          vi.stubEnv(key, undefined);
      }
      vi.stubEnv("CONDUCTOR_STATE_DIR", directory);
      vi.stubEnv("CONDUCTOR_SUITE_CHAT", chat);
      vi.stubEnv("CONDUCTOR_SUITE_OWNER", owner);
      const worker = randomUUID();
      const fork = randomUUID();
      const paired = randomUUID();
      const journal = new ConversationJournal(directory);
      try {
        journal.claim({
          operationId: startupOperation,
          ownerOperationId: startupOperation,
          scope: `suite-chat:${chat}`,
          routeId: `suite-embedded:${owner}`,
          kind: "suite-chat",
          status: "completed",
          digest: "b".repeat(64),
          ownerAttemptId: conversationId,
          launch: target,
          policyDecisionId: "approved",
        });
        for (const [operationId, ownerAttemptId, parentConversationId] of [
          [`suite-tool:${randomUUID()}`, worker, null],
          [`suite-tool:${randomUUID()}`, fork, worker],
          [`connect-create:${paired}`, randomUUID(), null],
        ] as const) {
          journal.claim({
            operationId,
            ownerOperationId: operationId,
            ownerAttemptId,
            parentConversationId,
            scope: `suite-chat:${chat}`,
            routeId: `suite-embedded:${owner}`,
            kind: "suite-chat",
            status: "completed",
            digest: "d".repeat(64),
            launch: target,
            policyDecisionId: "approved",
          });
        }
        expect(
          journal.suiteCapturedLaunch(
            `suite-chat:${chat}`,
            `suite-embedded:${owner}`,
            fork,
          )?.ownerAttemptId,
        ).toBe(worker);
      } finally {
        journal.close();
      }
      const resume = (changes: Record<string, unknown>) =>
        coordinateSuiteOperation(
          {
            operationId:
              changes.source === "suite_chat_paired"
                ? `suite-resume:${randomUUID()}`
                : "suite:chat-backend-resume:review",
            intent: "c".repeat(64),
            startup: {
              ...target,
              source: "suite_chat",
              kind: "resume",
              conversationId,
              codexAccess: { role: "chat-resume", startupOperation },
              ...changes,
            },
          },
          transport,
        );
      await expect(resume({})).rejects.toMatchObject({
        code: "policy_unavailable",
      });
      await expect(
        resume({ codexAccess: undefined, permissionMode: undefined }),
      ).rejects.toMatchObject({ code: "authority_changed" });
      vi.stubEnv("CONDUCTOR_SENTINEL_URL", "http://127.0.0.1:1");
      vi.stubEnv("CONDUCTOR_SENTINEL_PROJECT", "project");
      vi.stubEnv("CONDUCTOR_SENTINEL_ACTOR", "actor");
      vi.stubEnv("CONDUCTOR_SENTINEL_TOKEN", "fixture");
      vi.stubEnv("CONDUCTOR_SENTINEL_MODE", "observe");
      await expect(resume({})).rejects.toMatchObject({
        code: "policy_unavailable",
      });
      vi.stubEnv("CONDUCTOR_SENTINEL_MODE", "enforce");
      for (const change of [
        { codexAccess: undefined },
        {
          codexAccess: {
            role: "chat-resume",
            startupOperation: "suite-create:other",
          },
        },
        { conversationId: randomUUID() },
        { environmentId: "other" },
        { cwd: join(directory, "other") },
        { permissionMode: "workspace-write" },
        { source: "suite_chat_tool" },
        { source: "suite_chat_tool", codexAccess: undefined },
      ])
        await expect(resume(change)).rejects.toMatchObject({
          code: "authority_changed",
        });
      for (const targetId of [conversationId, worker, fork, paired]) {
        for (const kind of ["resume", "fork"]) {
          for (const source of [
            "suite_chat",
            "suite_chat_tool",
            "suite_chat_paired",
          ]) {
            await expect(
              resume({
                kind,
                source,
                conversationId: targetId,
                permissionMode: undefined,
                codexAccess: undefined,
                ...(source === "suite_chat_paired" && {
                  device: { id: randomUUID(), instance: randomUUID() },
                }),
                ...(source === "suite_chat_tool" && {
                  parentConversationId: conversationId,
                }),
              }),
            ).rejects.toMatchObject({ code: "authority_changed" });
          }
        }
      }
      expect(request).not.toHaveBeenCalled();
    } finally {
      vi.unstubAllEnvs();
      await rm(directory, { recursive: true, force: true });
    }
  },
  // Each of the 35 attempts reopens the journal and verifies Windows ACLs.
  process.platform === "win32" ? 90_000 : 5_000,
);

test("terminal access requires the exact completed full-access launch in the Chat journal", async () => {
  const directory = await mkdtemp(join(tmpdir(), "terminal-parent-"));
  const journal = new ConversationJournal(directory);
  try {
    const grant = { chatScope: randomUUID(), decisionId: randomUUID() };
    const target = {
      operationId: "suite-create:local",
      parent: randomUUID(),
      scope: randomUUID(),
      routeId: `suite-embedded:${"b".repeat(64)}`,
      provider: "codex",
      environmentId: "work",
      cwd: directory,
    };
    const launch = {
      provider: target.provider,
      environmentId: target.environmentId,
      cwd: directory,
      capturedScope: target.scope,
      permissionMode: "full-access" as const,
    };
    const claim = {
      scope: `suite-chat:${grant.chatScope}`,
      routeId: target.routeId,
      ownerAttemptId: target.parent,
      ownerOperationId: target.operationId,
      operationId: target.operationId,
      kind: "suite-chat" as const,
      digest: "d".repeat(64),
      status: "completed" as const,
      policyDecisionId: grant.decisionId,
      launch,
    };
    journal.claim(claim);
    expect(
      verifyTerminalParent(journal, grant, target).codex_access
        .parent_decision_id,
    ).toBe(grant.decisionId);
    for (const field of ["chatScope", "decisionId"]) {
      expect(() =>
        verifyTerminalParent(
          journal,
          { ...grant, [field]: randomUUID() },
          target,
        ),
      ).toThrow(/pinned Chat/);
    }
    for (const field of Object.keys(target)) {
      expect(() =>
        verifyTerminalParent(journal, grant, {
          ...target,
          [field]: randomUUID(),
        }),
      ).toThrow(/pinned Chat/);
    }
    for (const change of [
      { status: "pending" as const },
      { launch: { ...launch, permissionMode: "read-only" as const } },
      { policyDecisionId: null },
    ]) {
      const operationId = `suite-create:${randomUUID()}`;
      journal.claim({
        ...claim,
        ...change,
        operationId,
        ownerOperationId: operationId,
      });
      expect(() =>
        verifyTerminalParent(journal, grant, { ...target, operationId }),
      ).toThrow(/pinned Chat/);
    }
  } finally {
    journal.close();
    await rm(directory, { recursive: true, force: true });
  }
});
