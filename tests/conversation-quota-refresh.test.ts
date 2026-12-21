import { execFile } from "node:child_process";
import { mkdir, mkdtemp, rename, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { expect, test } from "vitest";
import { SentinelPolicy } from "../packages/core/operations/dist/sentinel.js";
import type { ConversationOwner } from "../packages/integrations/manager-suite/dist/index.js";
import { ConversationService } from "../packages/orchestration/conversation/dist/index.js";
import { sentinelPython, startSentinel } from "./fixtures/sentinel.js";

const managerPython = process.env.CONDUCTOR_AGENT_MANAGER_FIXTURE_PYTHON;
const run = promisify(execFile);

test.skipIf(!managerPython || !sentinelPython)(
  "uses the Manager refresh interval and its cached provider failure at conversation admission",
  async () => {
    if (!managerPython || !sentinelPython)
      throw new Error(
        "Configure the Manager and Sentinel fixture interpreters.",
      );
    const root = await mkdtemp(join(tmpdir(), "manager-quota-refresh-"));
    const workspace = join(root, "workspace");
    await mkdir(workspace);
    const sentinel = await startSentinel(root);
    let service: ConversationService | undefined;
    try {
      const fixture = fileURLToPath(
        new URL("./fixtures/manager-quota-refresh.py", import.meta.url),
      );
      const manager = async (action: string, input = {}) => {
        const { stdout } = await run(managerPython, [
          fixture,
          root,
          action,
          JSON.stringify(input),
        ]);
        return JSON.parse(stdout);
      };
      const selected = await manager("initialize");
      const reset = Math.floor(Date.now() / 1000) + 7200;
      await run(sentinelPython, [
        "-c",
        `import sys
from sentinel import Sentinel
sentinel = Sentinel(sys.argv[1])
rule = dict(id="known-authentication-failure", effect="DENY", reason="Refresh requires provider sign-in",
    guard=dict(field="context.quota_state", op="eq", value="unavailable"),
    when=dict(field="context.quota_error", op="eq", value="authentication"))
wait = dict(id="last-reset", effect="DENY", reason="Wait until all allowance windows have reset",
    guard=dict(field="context.quota_state", op="eq", value="exhausted"),
    when=dict(field="context.quota_retry_at", op="eq", value=int(sys.argv[2])))
draft = sentinel.save_draft(dict(schema_version=1, id="authentication-quota", operation="conversation.start",
    scope={"type": "project", "id": "fixture-project"}, rules=[rule, wait]))
sentinel.publish("authentication-quota", expected_generation=draft["draft_generation"])`,
        join(root, "sentinel.sqlite3"),
        String(reset),
      ]);

      const unavailable = async () => {
        throw new Error("Unexpected fixture owner operation.");
      };
      let replaceWorkspace = false;
      const owner: ConversationOwner = {
        routeId: "manager-refresh-fixture",
        inspectConversationLaunchQuota: (target) => manager("inspect", target),
        async start(target) {
          if (replaceWorkspace) {
            replaceWorkspace = false;
            await rename(workspace, join(root, "previous-workspace"));
            await mkdir(workspace);
          }
          const admission = await manager("admit", target);
          if (!admission.admitted)
            return {
              operation_id: target.operationId,
              child_operation_id: `native-${target.operationId}`,
              status: "failed",
              error: { code: admission.code, message: admission.message },
            };
          return {
            operation_id: target.operationId,
            child_operation_id: `native-${target.operationId}`,
            status: "completed",
            result: { conversation_id: "retained-conversation" },
          };
        },
        listTargets: unavailable,
        send: unavailable,
        lookup: unavailable,
        capabilities: unavailable,
        delivery: unavailable,
        control: unavailable,
        startNative: unavailable,
        inspectNative: unavailable,
        nativeOutput: unavailable,
        stopNative: unavailable,
        inspect: unavailable,
        events: unavailable,
        result: unavailable,
      };
      service = await ConversationService.open({
        workspace,
        owner,
        stateDirectory: join(root, "operations"),
        quotaMaxAge: 60,
        policy: new SentinelPolicy({
          url: sentinel.url,
          token: sentinel.client,
          project: "fixture-project",
          actor: "fixture-actor",
        }),
      });
      const request = {
        provider: "codex",
        environmentId: selected.environmentId,
        cwd: ".",
        model: "ordinary",
      } as const;
      const first = Date.now() / 1000 - 35;
      const failure = await manager("refresh", {
        profile: "work",
        result: "authentication",
        time: first,
      });
      const deferred = await manager("refresh", {
        profile: "short",
        result: "available",
        time: first + 1,
      });
      expect(deferred).toMatchObject({
        cached: true,
        checked_at: failure.checked_at,
        observed_at: null,
        error: { code: "authentication" },
      });
      const blocked = await service
        .start({ ...request, operationId: "blocked-start" })
        .catch((error: unknown) => error);
      expect(blocked).toMatchObject({
        code: "policy_denied",
        decision: { decision_id: expect.any(String) },
      });
      if (!blocked || typeof blocked !== "object" || !("decision" in blocked))
        throw new Error("The owner did not receive a policy denial receipt.");
      const decision = blocked.decision as { decision_id: string };
      const expectRule = async (id: string, rule: string) => {
        const audit = await fetch(`${sentinel.url}/v1/audit?reference=${id}`, {
          headers: { authorization: `Bearer ${sentinel.operator}` },
        });
        expect(audit.status).toBe(200);
        expect(await audit.json()).toContainEqual(
          expect.objectContaining({
            payload: {
              decision: expect.objectContaining({
                matched_rules: expect.arrayContaining([
                  expect.objectContaining({
                    rule_id: rule,
                  }),
                ]),
              }),
              request: expect.any(Object),
            },
          }),
        );
      };
      await expectRule(decision.decision_id, "known-authentication-failure");
      expect(await manager("counts")).toEqual({ probes: 1, launches: 0 });

      await manager("refresh", {
        profile: "short",
        result: "exhausted",
        time: first + 10,
        reset,
      });
      const retry = { ...request, operationId: "denied-until-refresh" };
      const waiting = await service.start(retry).catch((error) => error);
      expect(waiting).toMatchObject({
        code: "policy_denied",
        message: expect.stringContaining(new Date(reset * 1000).toISOString()),
      });
      await expectRule(waiting.decision.decision_id, "last-reset");
      expect(waiting.message).not.toContain(
        new Date((reset - 60) * 1000).toISOString(),
      );
      // A cached reply beyond its reset is stale. Time alone cannot admit work.
      await manager("refresh", {
        profile: "work",
        result: "exhausted",
        time: first + 20,
        reset: Math.floor(first + 25),
      });
      await expect(service.start(retry)).rejects.toMatchObject({
        code: "policy_denied",
        message: expect.not.stringContaining("reset reported"),
      });
      expect(await manager("counts")).toEqual({ probes: 3, launches: 0 });
      const recovered = await manager("refresh", {
        profile: "short",
        result: "available",
        time: first + 30,
      });
      expect(recovered).toMatchObject({
        status: "ok",
        observed_at: first + 30,
      });
      const replaced = {
        ...request,
        operationId: "replace-reviewed-directory",
      };
      replaceWorkspace = true;
      const refusal = await service.start(replaced);
      expect(replaceWorkspace).toBe(false);
      expect(refusal).toMatchObject({
        status: "failed",
        error: { code: "quota_evidence_changed" },
      });
      expect(await service.start(replaced)).toEqual(refusal);
      expect(await manager("counts")).toEqual({ probes: 4, launches: 0 });

      const launch = retry;
      const accepted = await service.start(launch);
      expect(accepted).toMatchObject({
        status: "completed",
        conversationId: "retained-conversation",
      });
      expect(await service.start(launch)).toEqual(accepted);
      expect(await manager("counts")).toEqual({ probes: 4, launches: 1 });
    } finally {
      service?.close();
      await sentinel.close();
      await rm(root, { recursive: true, force: true });
    }
  },
  process.platform === "win32" ? 75_000 : 30_000,
);
