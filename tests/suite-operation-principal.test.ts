import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import { expect, test, vi } from "vitest";
import { ManagerHostError } from "../packages/integrations/manager-suite/dist/index.js";
import { ConversationJournal } from "../packages/orchestration/conversation/dist/journal.js";
import { hash } from "../packages/orchestration/conversation/dist/scope.js";
import { coordinateSuiteOperation } from "../packages/orchestration/conversation/dist/suite-operation.js";
import type { SuiteOperationTransport } from "../packages/orchestration/conversation/dist/suite-operation-stdio.js";
import { sentinelPython, startSentinel } from "./fixtures/sentinel.js";

test.skipIf(!sentinelPython)(
  "Suite verifies the winning caller before a lost-reply lookup, including concurrent claims",
  async () => {
    if (!sentinelPython) throw new Error("Configure Sentinel");
    const root = await mkdtemp(join(tmpdir(), "suite-principal-"));
    const chat = randomUUID();
    const route = hash(randomUUID());
    let host: Awaited<ReturnType<typeof startSentinel>> | undefined;
    try {
      for (const name of Object.keys(process.env))
        if (
          name.startsWith("CONDUCTOR_SUITE_") ||
          name.startsWith("CONDUCTOR_SENTINEL_")
        )
          vi.stubEnv(name, undefined);
      host = await startSentinel(root);
      const { stdout } = await promisify(execFile)(sentinelPython, [
        "-B",
        "-c",
        `from sentinel import Sentinel
import sys
print(Sentinel(sys.argv[1]).issue_credential("fixture-project", "other", "client")["token"])`,
        join(root, "sentinel.sqlite3"),
      ]);
      vi.stubEnv("CONDUCTOR_STATE_DIR", root);
      vi.stubEnv("CONDUCTOR_SUITE_CHAT", chat);
      vi.stubEnv("CONDUCTOR_SUITE_OWNER", route);
      vi.stubEnv("CONDUCTOR_SENTINEL_URL", host.url);
      vi.stubEnv("CONDUCTOR_SENTINEL_PROJECT", "fixture-project");
      vi.stubEnv("CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS", "60");
      const client = host.client;
      const asCaller = (other: boolean) => {
        vi.stubEnv(
          "CONDUCTOR_SENTINEL_ACTOR",
          other ? "other" : "fixture-actor",
        );
        vi.stubEnv("CONDUCTOR_SENTINEL_TOKEN", other ? stdout.trim() : client);
      };
      const operationId = `suite-create:${randomUUID()}`;
      const startup = {
        provider: "codex",
        environmentId: "work",
        cwd: root,
        source: "suite_chat",
      };
      const input = { operationId, intent: hash(randomUUID()), startup };
      const child = randomUUID();
      const result = {
        operation_id: operationId,
        child_operation_id: child,
        conversation_id: child,
        status: "completed",
      };
      const effects: string[] = [];
      let race = true;
      const transport: SuiteOperationTransport = {
        async request(method) {
          if (method === "inspect_conversation_launch_quota") {
            // The second process records its decision while the first is waiting for quota.
            if (race) {
              race = false;
              asCaller(false);
              await expect(
                coordinateSuiteOperation(input, transport),
              ).resolves.toMatchObject({ status: "uncertain" });
              asCaller(true);
            }
            const observation = {
              schema: "agent-manager/budget-1",
              provider: "codex",
              environment_id: "work",
              scope: "provider-account",
              observed_at: Date.now() / 1000,
              cwd: root,
              selected_model: "fixture-model",
              status: "ok",
              ordinary_usage_allowed: true,
              buckets: [
                {
                  id: "codex:primary",
                  kind: "allowance",
                  unit: "percent",
                  status: "available",
                  remaining: 80,
                  remaining_percent: 80,
                  resets_at: null,
                  scope: {},
                },
              ],
            };
            return {
              observation,
              evidence: { fingerprint: hash(observation), max_age_seconds: 60 },
            };
          }
          effects.push(method);
          if (method === "dispatch")
            throw new ManagerHostError("host_unavailable", "Reply lost", true);
          expect(method).toBe("lookup");
          return result;
        },
        async receive(method, id) {
          expect(id).toBe(operationId);
          effects.push(method);
          return result;
        },
      };
      const inspect = () =>
        coordinateSuiteOperation({ operationId }, transport);
      asCaller(true);
      await expect(
        coordinateSuiteOperation(input, transport),
      ).rejects.toMatchObject({ code: "policy_denied" });
      await expect(inspect()).rejects.toMatchObject({ code: "policy_denied" });
      asCaller(false);
      vi.stubEnv("CONDUCTOR_SENTINEL_MODE", "observe");
      await expect(inspect()).rejects.toMatchObject({
        code: "policy_unavailable",
      });
      vi.stubEnv("CONDUCTOR_SENTINEL_MODE", "enforce");
      for (const change of [{ source: "suite_chat_tool" }, { kind: "send" }])
        await expect(
          coordinateSuiteOperation(
            { ...input, startup: { ...startup, ...change } },
            transport,
          ),
        ).rejects.toMatchObject({ code: "conflict" });
      expect(effects).toEqual(["dispatch"]);
      await expect(inspect()).resolves.toMatchObject({
        status: "completed",
        ownerAttemptId: child,
      });
      await expect(
        coordinateSuiteOperation(input, transport),
      ).resolves.toMatchObject({ status: "completed", ownerAttemptId: child });
      const journal = new ConversationJournal(root);
      try {
        const prior = journal.get(`suite-chat:${chat}`, operationId);
        if (!prior) throw new Error("Missing Suite receipt");
        journal.claim({
          ...prior,
          operationId: "legacy",
          suiteAdmission: null,
        });
      } finally {
        journal.close();
      }
      await expect(
        coordinateSuiteOperation({ operationId: "legacy" }, transport),
      ).rejects.toMatchObject({ code: "policy_unavailable" });
      expect(effects).toEqual(["dispatch", "lookup", "lookup"]);
    } finally {
      vi.unstubAllEnvs();
      try {
        await host?.close();
      } finally {
        await rm(root, { recursive: true, force: true, maxRetries: 5 });
      }
    }
  },
  30000,
);
