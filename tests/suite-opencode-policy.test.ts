import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, test, vi } from "vitest";
import { suiteChatControl } from "../packages/orchestration/conversation/dist/suite-chat-control.js";
import { coordinateSuiteOperation } from "../packages/orchestration/conversation/dist/suite-operation.js";

test.each(["conversation", "send", "queue", "reconcile"])(
  "paired OpenCode %s requires enforcement and a freshness limit before contacting the companion",
  async (kind) => {
    const directory = await mkdtemp(join(tmpdir(), "suite-quota-"));
    const request = vi.fn(async () => {
      throw new Error("Unexpected companion request");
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
      vi.stubEnv("CONDUCTOR_SUITE_CHAT", randomUUID());
      vi.stubEnv("CONDUCTOR_SUITE_OWNER", "a".repeat(64));
      if (kind === "conversation")
        vi.stubEnv("CONDUCTOR_SUITE_PAIRED_PROVIDER_START", "1");
      const input = {
        operationId:
          kind === "conversation"
            ? `connect-create:${randomUUID()}`
            : randomUUID(),
        intent: "b".repeat(64),
        startup: {
          kind,
          provider: "opencode",
          source: "suite_chat_paired",
          device: { id: randomUUID(), instance: randomUUID() },
          cwd: directory,
          environmentId: "managed",
          ...(kind === "conversation"
            ? { model: "openrouter/openai/gpt-4o" }
            : { conversationId: randomUUID() }),
        },
      };
      const queue = {
        action: "queue",
        mode: "after_turn",
        text: "Follow up",
        conversationId: randomUUID(),
        turnId: randomUUID(),
        operationId: input.operationId,
      };
      vi.stubEnv(
        "CONDUCTOR_SUITE_CHAT_TARGET",
        JSON.stringify({
          provider: "opencode",
          cwd: directory,
          device: input.startup.device,
          environmentId: "managed",
        }),
      );
      const refused = () =>
        expect(
          kind === "queue" || kind === "reconcile"
            ? suiteChatControl(
                kind === "queue" ? queue : { action: "reconcile" },
                transport,
              )
            : coordinateSuiteOperation(input, transport),
        ).rejects.toMatchObject({ code: "policy_unavailable" });
      await refused();
      vi.stubEnv("CONDUCTOR_SENTINEL_URL", "http://127.0.0.1:1");
      vi.stubEnv("CONDUCTOR_SENTINEL_PROJECT", "project");
      vi.stubEnv("CONDUCTOR_SENTINEL_ACTOR", "actor");
      vi.stubEnv("CONDUCTOR_SENTINEL_TOKEN", "fixture");
      vi.stubEnv("CONDUCTOR_SENTINEL_MODE", "enforce");
      await refused();
      vi.stubEnv("CONDUCTOR_SENTINEL_MODE", "observe");
      vi.stubEnv("CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS", "60");
      await refused();
      if (kind === "queue") {
        vi.stubEnv("CONDUCTOR_SENTINEL_MODE", "enforce");
        await expect(
          suiteChatControl(
            { ...queue, mode: "next_tool_completion" },
            transport,
          ),
        ).rejects.toMatchObject({ code: "unsupported" });
      }
      expect(request).not.toHaveBeenCalled();
    } finally {
      vi.unstubAllEnvs();
      await rm(directory, { recursive: true, force: true });
    }
  },
);
