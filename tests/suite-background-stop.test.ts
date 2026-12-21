import { randomUUID } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { afterEach, expect, test, vi } from "vitest";
import { coordinateSuiteOperation } from "../packages/orchestration/conversation/dist/suite-operation.js";

afterEach(() => vi.unstubAllEnvs());

test(
  "only an enforcing and correctly scoped background stop reaches admission",
  async () => {
    const state = mkdtempSync(join(tmpdir(), "suite-stop-"));
    const cwd = process.cwd();
    const execution = randomUUID();
    const startup = {
      kind: "background_stop",
      source: "suite_chat",
      provider: "codex",
      environmentId: "work",
      cwd,
      conversationId: execution,
      parentConversationId: execution,
      backgroundStop: {
        processId: "process-1",
        revision: `sha256:${"a".repeat(64)}`,
        referenceDigest: `sha256:${"b".repeat(64)}`,
        toolFingerprint: "c".repeat(64),
        readerCwd: cwd,
        readerProjectId: null,
      },
    };
    const request = {
      operationId: `suite:background-stop:${randomUUID()}`,
      intent: "d".repeat(64),
      startup,
    };
    const transport = { request: vi.fn(), receive: vi.fn() };
    try {
      vi.stubEnv("CONDUCTOR_SUITE_CHAT", randomUUID());
      vi.stubEnv("CONDUCTOR_SUITE_OWNER", "e".repeat(64));
      vi.stubEnv("CONDUCTOR_STATE_DIR", state);
      vi.stubEnv("CONDUCTOR_WORKSPACE", cwd);
      vi.stubEnv("CONDUCTOR_SENTINEL_URL", "http://127.0.0.1:1");
      vi.stubEnv("CONDUCTOR_SENTINEL_MODE", "observe");
      vi.stubEnv("CONDUCTOR_SENTINEL_PROJECT", "test");
      vi.stubEnv("CONDUCTOR_SENTINEL_ACTOR", "fixture");
      vi.stubEnv("CONDUCTOR_SENTINEL_TOKEN", "fixture-token");
      await expect(
        coordinateSuiteOperation(request, transport),
      ).rejects.toMatchObject({ code: "policy_unavailable" });
      vi.stubEnv("CONDUCTOR_SENTINEL_MODE", "enforce");
      for (const change of [
        { source: "suite_chat_tool" },
        { source: "suite_chat_paired" },
        { parentConversationId: randomUUID() },
        { kind: "conversation" },
        { backgroundStop: undefined },
        { projectId: "other" },
        { model: "unexpected" },
      ]) {
        await expect(
          coordinateSuiteOperation(
            { ...request, startup: { ...startup, ...change } },
            transport,
          ),
        ).rejects.toMatchObject({ code: "validation" });
      }
      const device = { id: randomUUID(), instance: randomUUID() };
      const paired = { ...startup, source: "suite_chat_paired", device };
      for (const change of [
        { source: "suite_chat" },
        { source: "suite_chat_tool" },
        {
          cwd: "relative",
          backgroundStop: { ...startup.backgroundStop, readerCwd: "relative" },
        },
        {
          projectId: "project",
          backgroundStop: {
            ...startup.backgroundStop,
            readerProjectId: "project",
          },
        },
        { parentConversationId: randomUUID() },
      ]) {
        await expect(
          coordinateSuiteOperation(
            { ...request, startup: { ...paired, ...change } },
            transport,
          ),
        ).rejects.toMatchObject({ code: "validation" });
      }
      const captured = {
        ...startup,
        source: "suite_chat_tool",
        parentConversationId: randomUUID(),
      };
      for (const change of [
        { cwd: dirname(cwd) },
        {
          backgroundStop: {
            ...startup.backgroundStop,
            readerCwd: dirname(cwd),
          },
        },
      ]) {
        await expect(
          coordinateSuiteOperation(
            {
              ...request,
              operationId: `suite-tool:${randomUUID()}`,
              startup: { ...captured, ...change },
            },
            transport,
          ),
        ).rejects.toMatchObject({ code: "workspace_scope" });
      }
      for (const change of [
        { revision: "stale" },
        { processId: "../foreign" },
        { command: "private" },
      ]) {
        await expect(
          coordinateSuiteOperation(
            {
              ...request,
              startup: {
                ...startup,
                backgroundStop: { ...startup.backgroundStop, ...change },
              },
            },
            transport,
          ),
        ).rejects.toMatchObject({ name: "ZodError" });
      }
      expect(transport.request).not.toHaveBeenCalled();
      expect(transport.receive).not.toHaveBeenCalled();
    } finally {
      rmSync(state, { recursive: true, force: true });
    }
  },
  process.platform === "win32" ? 30_000 : 5000,
);
