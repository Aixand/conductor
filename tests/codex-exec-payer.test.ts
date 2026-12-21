import { execFile } from "node:child_process";
import {
  mkdir,
  mkdtemp,
  readFile,
  realpath,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { expect, test } from "vitest";
import {
  cleanIntegrationFixture,
  sentinelPython,
  startSentinel,
} from "./fixtures/sentinel.js";

const python = process.env.CONDUCTOR_AGENT_MANAGER_FIXTURE_PYTHON;
const run = promisify(execFile);
const windows = process.platform === "win32";
test.skipIf(
  !python ||
    !sentinelPython ||
    (windows && !process.env.CM_TEST_COMMAND_LAUNCHER),
)(
  "rechecks the live payer and included allowance before a reviewed finite Codex launch",
  async () => {
    if (!python || !sentinelPython)
      throw new Error("Manager and Sentinel interpreters required");
    const root = await mkdtemp(join(await realpath(tmpdir()), "exec-payer-"));
    const workspace = join(root, "workspace");
    const cleanup: (() => void | Promise<void>)[] = [];
    try {
      await mkdir(workspace);
      const sentinel = await startSentinel(root);
      cleanup.push(() => sentinel.close());
      await run(python, [
        fileURLToPath(
          new URL("./fixtures/codex-exec-payer.py", import.meta.url),
        ),
        "initialize",
        root,
      ]);
      await run(sentinelPython, [
        "-c",
        `
from importlib.resources import files
from sentinel import Sentinel
import json, sys
s=Sentinel(sys.argv[1])
policy=json.loads(files("sentinel").joinpath("examples", "codex-exec-included-floor.json").read_text())
policy["scope"]["id"]="fixture-project"
draft=s.save_draft(policy)
s.publish(policy["id"],expected_generation=draft["draft_generation"])
# Replace the fixture host's OpenRouter grant with an independent Codex grant.
grant=dict(schema_version=1,id="native-launch-headroom",scope={"type":"instance"},
    operation="conversation.native_start",rules=[
        dict(id="fixture-grant",effect="ALLOW",reason="Exercise the zero-credit fixture.",
             when=dict(field="context.quota_overflow_credits.remaining.credits",op="eq",value=0))])
draft=s.save_draft(grant,expected_generation=1)
s.publish(grant["id"],expected_generation=draft["draft_generation"])
`,
        join(root, "sentinel.sqlite3"),
      ]);
      const limit = (count: number) =>
        run(sentinelPython, [
          "-c",
          `
from sentinel import Sentinel
import sys
Sentinel(sys.argv[1]).set_delegation_provider_starts("fixture-project",window_seconds=600,
    max_starts=int(sys.argv[2]),reason="Share the verified finite exec allowance.")
`,
          join(root, "sentinel.sqlite3"),
          String(count),
        ]);
      const starts = async () =>
        JSON.parse(
          (
            await run(sentinelPython, [
              "-c",
              `
import sqlite3,sys,json
with sqlite3.connect(sys.argv[1]) as db:
    print(json.dumps(db.execute("select provider_route, state, execution_id from conversation_provider_starts where owner_route='manager-native-cli'").fetchall()))
`,
              join(root, "sentinel.sqlite3"),
            ])
          ).stdout,
        ) as string[][];
      await limit(1);
      const profile = [
        "-m",
        "agent_manager.interfaces.cli.dispatch",
        "--config",
        join(root, "providers.toml"),
        "--home",
        join(root, "manager"),
        "codex",
      ];
      const select = (overrides = {}) =>
        writeFile(
          join(root, "account.json"),
          JSON.stringify({
            payer: "private-original",
            allowed: true,
            route: "openai",
            used: 20,
            ...overrides,
          }),
        );
      const args = ["exec", "--model", "fixture", "--", "offline-task"];
      const launch = (quota = true) =>
        run(python, [...profile, "run", "work", "--", ...args], {
          cwd: workspace,
          env: {
            ...process.env,
            TMPDIR: root,
            TEMP: root,
            TMP: root,
            AGENT_MANAGER_CONDUCTOR_CLI: fileURLToPath(
              new URL(
                "../packages/orchestration/conversation/dist/cli.js",
                import.meta.url,
              ),
            ),
            CONDUCTOR_WORKSPACE: workspace,
            CONDUCTOR_SENTINEL_URL: sentinel.url,
            CONDUCTOR_SENTINEL_MODE: "enforce",
            CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
            CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
            CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
            CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS: quota ? "300" : undefined,
          },
        });
      const record = join(root, "launched.jsonl");
      const launches = async () =>
        readFile(record, "utf8").catch((error) => {
          if (error.code !== "ENOENT") throw error;
          return "";
        });
      const blocked = async () => {
        const before = await launches();
        const denied = await launch().catch((error: unknown) => error);
        expect(denied).toMatchObject({ code: 2, stderr: expect.any(String) });
        expect(await launches()).toBe(before);
        const message = (denied as { stderr: string }).stderr;
        expect(message).not.toContain("private-");
        return message;
      };
      const refresh = () =>
        run(python, [...profile, "budget", "work", "--refresh", "--json"], {
          cwd: workspace,
        });
      const approve = async () => {
        const message = await blocked();
        const id = /Sentinel approval (\S+) is required/.exec(message)?.[1];
        expect(id, message).toBeTruthy();
        const pending = await fetch(`${sentinel.url}/v1/approvals/${id}`, {
          headers: { authorization: `Bearer ${sentinel.operator}` },
        });
        expect(pending.status).toBe(200);
        const details = await pending.json();
        expect(details).toMatchObject({
          request: {
            context: {
              quota_allowance: { remaining: { percent: 80 } },
              quota_evidence_fingerprint:
                expect.stringMatching(/^[0-9a-f]{64}$/u),
              quota_ordinary_usage_allowed: true,
            },
          },
        });
        expect(JSON.stringify(details)).not.toMatch(
          /private-|offline-task|quota_buckets|quota_overflow_credits/u,
        );
        const review = await fetch(
          `${sentinel.url}/v1/approvals/${id}/review`,
          {
            method: "POST",
            headers: {
              authorization: `Bearer ${sentinel.operator}`,
              "content-type": "application/json",
            },
            body: JSON.stringify({ resolution: "approved" }),
          },
        );
        expect(review.status).toBe(200);
        return id;
      };
      await select({ used: 76 });
      await refresh();
      expect(await blocked()).toContain("Sentinel denied");
      await select();
      await refresh();
      const original = await approve();
      for (const changed of [
        { payer: "private-replacement" },
        { allowed: false },
        { used: 90 },
        { route: "other" },
      ]) {
        await select(changed);
        expect(await blocked()).toContain("live Codex");
      }
      expect(await starts()).toEqual([]);
      await select({ payer: "private-replacement" });
      await refresh();
      expect(await approve()).not.toBe(original);
      await launch();
      expect(JSON.parse((await readFile(record, "utf8")).trim())).toEqual([
        "--no-daemon",
        ...args,
      ]);
      const { stdout } = await run(python, [
        "-c",
        `
from agent_manager import Manager
from pathlib import Path
import sys
root = Path(sys.argv[1])
manager = Manager("codex", root/"providers.toml", root/"manager")
target = manager.resolve_profile("work")
print(manager.inspect_conversation_provider_route(target.environment_id,cwd=root/"workspace",
    model="fixture", max_age_seconds=300)["route_key"])
`,
        root,
      ]);
      const route = stdout.trim();
      expect(route).toMatch(/^native-codex:[0-9a-f]{64}$/u);
      const first = await starts();
      expect(first).toEqual([
        [route, "started", expect.stringMatching(/^[0-9a-f]{32}$/u)],
      ]);
      await approve();
      expect(await blocked()).toContain("provider start limit");
      expect(await starts()).toEqual(first);
      await limit(2);
      await launch();
      expect((await launches()).trim().split("\n")).toHaveLength(2);
      const both = await starts();
      expect(both).toHaveLength(2);
      expect(new Set(both.map(([payer]) => payer))).toEqual(new Set([route]));
      expect(new Set(both.map(([, , run]) => run)).size).toBe(2);

      // A broad terminal grant cannot bypass a window by omitting quota checks.
      await run(sentinelPython, [
        "-c",
        `
from sentinel import Sentinel
import sys
s = Sentinel(sys.argv[1])
for name in ("native-launch-headroom", "codex-exec-included-floor"):
    current = s.get_policy(name)
    document = current["draft"]
    document["rules"] = [dict(id="allow-cli",effect="ALLOW",reason="Exercise the independent window.",
                              when=dict(field="context.source",op="eq",value="manager_cli"))]
    draft = s.save_draft(document,expected_generation=current["draft_generation"])
    s.publish(name,expected_generation=draft["draft_generation"])
`,
        join(root, "sentinel.sqlite3"),
      ]);
      await expect(launch(false)).rejects.toMatchObject({
        code: 2,
        stderr: expect.stringContaining("verified finite Codex exec"),
      });
      expect(await starts()).toEqual(both);
      expect((await launches()).trim().split("\n")).toHaveLength(2);
      await run(sentinelPython, [
        "-c",
        `
from sentinel import Sentinel
import sys
Sentinel(sys.argv[1]).remove_delegation_provider_starts("fixture-project",window_seconds=600,
    reason="Check ordinary CLI admission after removing the last limit.")
`,
        join(root, "sentinel.sqlite3"),
      ]);
      await launch();
      expect((await launches()).trim().split("\n")).toHaveLength(3);
      expect(await starts()).toEqual(both);
    } finally {
      await cleanIntegrationFixture(root, cleanup);
    }
  },
  windows ? 180000 : 65000,
);
