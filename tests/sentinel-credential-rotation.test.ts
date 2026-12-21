import { execFileSync } from "node:child_process";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it, vi } from "vitest";
import { openSentinelPolicy } from "../packages/core/operations/dist/sentinel.js";
import { sentinelPython, startSentinel } from "./fixtures/sentinel.js";

it.skipIf(!sentinelPython)(
  "keeps independent client, owner and meter identities through a scheduled rotation",
  async () => {
    if (!sentinelPython) throw new Error("Configure Sentinel");
    const root = await mkdtemp(join(tmpdir(), "credential-rotation-"));
    const marker = join(root, "advance");
    const before = "2031-04-02T12:00:00.000000+00:00";
    const after = "2031-04-02T12:05:00.000000+00:00";
    const sentinel = await startSentinel(root, undefined, {
      clock: { before, after, marker },
    });
    try {
      const replacements = JSON.parse(
        execFileSync(
          sentinelPython,
          [
            "-c",
            `
import sys, json
from sentinel import Sentinel, storage
storage.credential_now = lambda: sys.argv[2]
s = Sentinel(sys.argv[1])
s.grant_managed_turn_payer_owner("fixture-owner", "fixture-project",
    operator="fixture-reviewer", reason="Check the live enrollment operator")
result = {}
for role, token in json.load(sys.stdin).items():
    source = s.authenticate_credential(token)
    result[role] = s.rotate_credential(source["id"], at=sys.argv[3])["token"]
result["unrelated"] = s.issue_credential("fixture-project", "fixture-meter", "meter")["token"]
print(json.dumps(result))
`,
            join(root, "sentinel.sqlite3"),
            before,
            after,
          ],
          {
            input: JSON.stringify({
              client: sentinel.client,
              operator: sentinel.operator,
              meter: sentinel.meter,
            }),
            encoding: "utf8",
          },
        ),
      );
      const env = {
        CONDUCTOR_SENTINEL_URL: sentinel.url,
        CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
        CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
        CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
        CONDUCTOR_SENTINEL_NEXT_TOKEN: replacements.client,
        CONDUCTOR_SENTINEL_TURN_METER_TOKEN: sentinel.meter,
        CONDUCTOR_SENTINEL_TURN_METER_NEXT_TOKEN: replacements.meter,
        CONDUCTOR_SENTINEL_TURN_PAYER_OPERATOR_TOKEN: sentinel.operator,
        CONDUCTOR_SENTINEL_TURN_PAYER_OPERATOR_NEXT_TOKEN:
          replacements.operator,
      };
      const policy = openSentinelPolicy(env);
      if (!policy) throw new Error("Missing Sentinel client");
      const identity = policy.enforcementIdentity;
      const owner = {
        payer_owner_id: "fixture-owner",
        scope: "workspace:rotation",
        expected_project_id: "fixture-project",
        conversation_id: "session-1",
        native_thread_id: "thread-1",
      };
      const check = async () => {
        expect(
          await policy.checkConversationTurnMeter(
            "fixture-meter",
            sentinel.meter,
          ),
        ).toMatchObject({ actor_id: "fixture-meter" });
        expect(
          await policy.enrollConversationTurnPayer(owner, sentinel.operator),
        ).toEqual({ payer_revision: 1 });
        const { expected_project_id: _, ...target } = owner;
        expect(await policy.inspectConversationTurnPayer(target)).toEqual({
          payer_revision: 1,
        });
      };
      await check();
      await writeFile(marker, "");
      await check();
      await check();
      expect(policy.enforcementIdentity).toBe(identity);
      const unrelated = openSentinelPolicy({
        ...env,
        CONDUCTOR_SENTINEL_TURN_METER_NEXT_TOKEN: replacements.unrelated,
      });
      await expect(
        unrelated?.checkConversationTurnMeter("fixture-meter", sentinel.meter),
      ).rejects.toMatchObject({ code: "policy_unavailable" });
      await expect(
        policy.checkConversationTurnMeter("fixture-meter", sentinel.operator),
      ).rejects.toMatchObject({ code: "policy_unavailable" });
      expect(() =>
        openSentinelPolicy({
          ...env,
          CONDUCTOR_SENTINEL_TURN_METER_NEXT_TOKEN: replacements.client,
        }),
      ).toThrow(/distinct/);
      expect(() =>
        openSentinelPolicy({
          CONDUCTOR_SENTINEL_NEXT_TOKEN: replacements.client,
        }),
      ).toThrow(/Configure/);
    } finally {
      await sentinel.close();
      await rm(root, { recursive: true, force: true });
    }
  },
  30_000,
);

it("uses a replacement only after authentication fails and keeps transport retries on the original token", async () => {
  const client = "a".repeat(43);
  const replacement = "b".repeat(43);
  const env = {
    CONDUCTOR_SENTINEL_URL: "http://127.0.0.1:8000",
    CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
    CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
    CONDUCTOR_SENTINEL_TOKEN: client,
    CONDUCTOR_SENTINEL_GATEWAY_TOKEN: "c".repeat(43),
    CONDUCTOR_SENTINEL_NEXT_TOKEN: replacement,
  };
  const policy = openSentinelPolicy(env);
  if (!policy) throw new Error("Missing Sentinel client");
  const send = vi.spyOn(globalThis, "fetch");
  try {
    send
      .mockRejectedValueOnce(new Error("lost reply"))
      .mockResolvedValueOnce(new Response("", { status: 403 }));
    await expect(
      policy.currentBudgetChange({ target: { kind: "concurrency" } }),
    ).rejects.toMatchObject({ code: "policy_unavailable" });
    expect(send).toHaveBeenCalledTimes(2);
    for (const [, options] of send.mock.calls)
      expect(new Headers(options?.headers).get("authorization")).toBe(
        `Bearer ${client}`,
      );
    for (const [, options] of send.mock.calls)
      expect(new Headers(options?.headers).get("X-Sentinel-Gateway")).toBe(
        `Bearer ${env.CONDUCTOR_SENTINEL_GATEWAY_TOKEN}`,
      );
    expect(send.mock.calls[1][1]?.body).toBe(send.mock.calls[0][1]?.body);
    send.mockResolvedValueOnce(new Response("", { status: 401 }));
    await expect(
      policy.checkConversationTurnMeter("meter", "invalid"),
    ).rejects.toMatchObject({ code: "policy_unavailable" });
    expect(send).toHaveBeenCalledTimes(3);
    expect(
      new Headers(send.mock.calls[2][1]?.headers).has("X-Sentinel-Gateway"),
    ).toBe(false);
    expect(() =>
      openSentinelPolicy({ ...env, CONDUCTOR_SENTINEL_GATEWAY_TOKEN: client }),
    ).toThrow();
  } finally {
    send.mockRestore();
  }
});
