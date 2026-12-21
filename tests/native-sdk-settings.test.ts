import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import {
  mkdir,
  mkdtemp,
  readFile,
  realpath,
  utimes,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { expect, test, vi } from "vitest";
import { SentinelPolicy } from "../packages/core/operations/dist/sentinel.js";
import {
  ManagerHost,
  ManagerHostError,
} from "../packages/integrations/manager-suite/dist/index.js";
import { ConversationService } from "../packages/orchestration/conversation/dist/index.js";
import {
  cleanIntegrationFixture,
  sentinelPython,
  startSentinel,
} from "./fixtures/sentinel.js";

const python = process.env.CONDUCTOR_FIXTURE_PYTHON;
const fixture = fileURLToPath(
  new URL("./fixtures/native-sdk-settings.py", import.meta.url),
);

test
  .skipIf(
    !sentinelPython ||
      !python ||
      !process.env.UC_TEST_BIN ||
      (process.platform === "win32" && !process.env.CM_TEST_COMMAND_LAUNCHER),
  )
  .each([
    {
      guarded: true,
      openrouter: true,
      title:
        "shares an OpenRouter key across the SDK, Manager CLI and native batch members",
    },
    {
      guarded: false,
      openrouter: false,
      title:
        "rechecks approved SDK settings in Manager before starting an Undercurrent terminal",
    },
    {
      guarded: true,
      openrouter: false,
      title:
        "reserves a verified SDK payer across approval, refusal, retry and lost replies",
    },
  ])(
  "$title",
  async ({ guarded, openrouter }) => {
    if (!python || !sentinelPython)
      throw new Error("Configure fixture interpreters.");
    const root = await mkdtemp(join(await realpath(tmpdir()), "sdk-review-"));
    const cleanup: (() => void | Promise<void>)[] = [];
    try {
      const workspace = join(root, "workspace");
      await mkdir(workspace);
      const sentinel = await startSentinel(root);
      cleanup.unshift(() => sentinel.close());
      const child = spawn(
        python,
        [
          "-B",
          fixture,
          root,
          openrouter ? "openrouter" : guarded ? "payer" : "settings",
        ],
        {
          stdio: ["pipe", "pipe", "inherit"],
        },
      );
      const closed = once(child, "close");
      const output = createInterface({ input: child.stdout });
      let service: ConversationService | undefined;
      cleanup.unshift(
        () => service?.close(),
        async () => {
          output.close();
          child.stdin.end();
          const [code] = await closed;
          expect(code).toBe(0);
        },
      );
      const ready = await output[Symbol.asyncIterator]().next();
      if (ready.done) throw new Error("The Suite SDK fixture failed to start.");
      const { descriptor, environmentId } = JSON.parse(ready.value);
      await promisify(execFile)(sentinelPython, [
        "-c",
        `
from importlib.resources import files
import json,sys
from sentinel import Sentinel
s=Sentinel(sys.argv[1])
doc=json.loads(files("sentinel").joinpath("examples","native-launch-review.json").read_text())
doc["scope"]["id"]="fixture-project"
doc["rules"][1]["guard"]={"field":"context.source","op":"eq","value":"manager_sdk"}
if sys.argv[2]=="openrouter":
    doc["rules"][1]["when"]={"all":[doc["rules"][1]["when"],{"field":"context.concurrent","op":"eq","value":False}]}
batch=dict(schema_version=1,id="allow-terminal-batch",scope={"type":"instance"},operation="conversation.batch",
           rules=[dict(id="allow-batch",effect="ALLOW",reason="Exercise SDK batch admission.",
                       when={"field":"context.count","op":"eq","value":2})])
draft=s.save_draft(batch)
s.publish(batch["id"],expected_generation=draft["draft_generation"])
base=dict(schema_version=1,id="native-launch-headroom",scope={"type":"instance"},operation="conversation.native_start",
          rules=[dict(id="allow-sdk",effect="ALLOW",reason="Permit reviewed SDK launches.",
                      when={"field":"context.source","op":"in","value":["manager_sdk","manager_cli"]})])
draft=s.save_draft(base,expected_generation=1)
s.publish(base["id"],expected_generation=draft["draft_generation"])
draft=s.save_draft(doc,expected_generation=0)
s.publish(doc["id"],expected_generation=draft["draft_generation"])
for action,tool in (("inspect_native","inspect_terminal_execution"), ("read_native_output","read_terminal_output")):
    rules=[dict(id="selected",effect="ALLOW",reason="Read the selected native tool.",
                when={"all":[{"field":"context.tool","op":"eq","value":tool},
                             {"field":"context.tool_fingerprint","op":"exists"}]})]
    if action=="read_native_output":
        rules.append(dict(id="bounded",effect="DENY",reason="Four bytes per request.",
                          when={"field":"context.max_bytes","op":"gt","value":4}))
    policy=dict(schema_version=1,id="fixture-"+action,scope={"type":"instance"},
                operation="conversation."+action,rules=rules)
    draft=s.save_draft(policy)
    s.publish(policy["id"],expected_generation=draft["draft_generation"])
`,
        join(root, "sentinel.sqlite3"),
        openrouter ? "openrouter" : "codex",
      ]);
      const limit = (maximum: number) =>
        promisify(execFile)(sentinelPython, [
          "-c",
          `
import sys
from sentinel import Sentinel
Sentinel(sys.argv[1]).set_delegation_provider_starts("fixture-project", window_seconds=600,
    max_starts=int(sys.argv[2]), reason="Test standalone SDK payer admission.")
`,
          join(root, "sentinel.sqlite3"),
          String(maximum),
        ]);
      if (guarded) await limit(0);
      const owner = await ManagerHost.connect(descriptor);
      const launch = {
        provider: openrouter ? "opencode" : "codex",
        profile: "work",
        environmentId,
        cwd: workspace,
        args: openrouter
          ? [
              "run",
              "--model",
              "openrouter/openai/fixture",
              "--",
              "offline-task",
            ]
          : guarded
            ? ["exec", "--model", "fixture", "--", "offline-task"]
            : ["--model", "private-fixture-model"],
      };
      const open = async (approval?: {
        operationKey: string;
        approvalId: string;
      }) => {
        service?.close();
        service = await ConversationService.open({
          owner,
          workspace,
          stateDirectory: join(root, "state"),
          policy: new SentinelPolicy({
            url: sentinel.url,
            token: sentinel.client,
            project: "fixture-project",
            actor: "fixture-actor",
            approval,
          }),
          accessPolicy: new SentinelPolicy({
            url: sentinel.url,
            token: sentinel.client,
            project: "fixture-project",
            actor: "fixture-actor",
          }),
          nativeLaunchSettings: !guarded,
          nativeToolInventory: true,
        });
        return service;
      };
      let reviewedLaunch:
        | { operationKey: string; approvalId: string }
        | undefined;
      const approve = async (operationId: string) => {
        const initial = await open();
        const pending = await initial
          .startNative({ ...launch, operationId })
          .catch((error) => error);
        expect(pending, JSON.stringify(pending.decision)).toMatchObject({
          code: "policy_approval_required",
        });
        const id = pending.decision.approval_id;
        const headers = {
          authorization: `Bearer ${sentinel.operator}`,
          "content-type": "application/json",
        };
        const url = `${sentinel.url}/v1/approvals/${id}`;
        const record = await (await fetch(url, { headers })).json();
        expect(JSON.stringify(record)).not.toMatch(
          /private-fixture-model|private-payer|offline-task|native-codex:|native-openrouter:|fixture-key/u,
        );
        if (openrouter)
          expect(record.request.context.quota_spending_cap).toEqual({
            state: "available",
            remaining: { usd: 30 },
          });
        if (guarded && !openrouter)
          expect(record.request.context).toMatchObject({
            quota_ordinary_usage_allowed: true,
          });
        expect(record.request.context).toMatchObject({
          source: "manager_sdk",
          owner_route: owner.routeId,
          native_launch_digest: record.request.parameters.native_launch_digest,
        });
        const reviewed = await fetch(`${url}/review`, {
          method: "POST",
          headers,
          body: JSON.stringify({ resolution: "approved" }),
        });
        expect(reviewed.status).toBe(200);
        reviewedLaunch = { operationKey: operationId, approvalId: id };
        return open(reviewedLaunch);
      };
      if (openrouter) {
        const opened = await approve("openrouter-sdk");
        const request = { ...launch, operationId: "openrouter-sdk" };
        expect(await opened.startNative(request)).toMatchObject({
          status: "pending",
          error: { code: "provider_start_waiting" },
        });
        await limit(1);
        const current = await open(reviewedLaunch);
        const accepted = await current.startNative(request);
        expect(accepted).toMatchObject({
          status: "completed",
          executionId: expect.any(String),
        });
        expect(await current.startNative(request)).toEqual(accepted);
        const member = { ...launch, mode: "native" as const };
        const batchRequest = {
          operationId: "or-batch",
          launches: [member, member],
        };
        const batch = await current.startParallel(batchRequest);
        expect(batch.members.map((row) => row.error?.code)).toEqual([
          "provider_start_waiting",
          "provider_start_waiting",
        ]);
        await promisify(execFile)(sentinelPython, [
          "-c",
          `
import sys
from sentinel import Sentinel
s=Sentinel(sys.argv[1])
policy=dict(schema_version=1,id="refuse-concurrent",scope=dict(type="project",id="fixture-project"),
    operation="conversation.native_start",rules=[dict(id="deny",effect="DENY",
    reason="Stop waiting terminal batches.",guard=dict(field="context.source",op="eq",value="manager_sdk"),
    when=dict(field="context.concurrent",op="eq",value=True))])
draft=s.save_draft(policy)
s.publish(policy["id"],expected_generation=draft["draft_generation"])
`,
          join(root, "sentinel.sqlite3"),
        ]);
        const refused = await current.startParallel(batchRequest);
        expect(refused.batch.status).toBe("completed");
        expect(refused.members).toMatchObject(
          batch.members.map(({ operationId, ownerOperationId }) => ({
            operationId,
            ownerOperationId,
            status: "failed",
            error: { code: "policy_denied" },
            policyDecisionId: expect.any(String),
          })),
        );
        expect(await current.startParallel(batchRequest)).toEqual(refused);
        await expect(
          current.startNative({
            ...launch,
            operationId: "interactive",
            args: ["--model", "openrouter/openai/fixture"],
          }),
        ).rejects.toMatchObject({ code: "provider_route_unavailable" });
        const manager = () =>
          promisify(execFile)(
            python,
            [
              "-m",
              "agent_manager.interfaces.cli.dispatch",
              "--config",
              join(root, "providers.toml"),
              "--home",
              join(root, "manager"),
              "opencode",
              "run",
              "work",
              "--",
              ...launch.args,
            ],
            {
              cwd: workspace,
              env: {
                ...process.env,
                AGENT_MANAGER_CONDUCTOR_CLI: fileURLToPath(
                  new URL(
                    "../packages/orchestration/conversation/dist/cli.js",
                    import.meta.url,
                  ),
                ),
                CONDUCTOR_WORKSPACE: workspace,
                CONDUCTOR_SENTINEL_MODE: "enforce",
                CONDUCTOR_SENTINEL_URL: sentinel.url,
                CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
                CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
                CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
                CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS: "300",
              },
            },
          );
        await expect(manager()).rejects.toMatchObject({
          stderr: expect.stringContaining("provider start limit is occupied"),
        });
        await limit(2);
        await manager();
        await expect(manager()).rejects.toMatchObject({
          stderr: expect.stringContaining("provider start limit is occupied"),
        });
        const records = (await readFile(join(root, "launches.jsonl"), "utf8"))
          .trim()
          .split("\n");
        expect(records).toHaveLength(2);
        return;
      }
      let stale = await approve("stale");
      const log = join(root, "launches");
      if (guarded) {
        expect(
          await stale.startNative({ ...launch, operationId: "stale" }),
        ).toMatchObject({
          status: "pending",
          error: { code: "provider_start_waiting" },
        });
        await expect(readFile(log)).rejects.toMatchObject({ code: "ENOENT" });
        await limit(1);
        stale = await open(reviewedLaunch);
      }
      const start = owner.startNative.bind(owner);
      vi.spyOn(owner, "startNative").mockImplementationOnce(async (input) => {
        if (guarded) {
          expect(input.expectedStartRoute?.route_key).toMatch(
            /^native-codex:[0-9a-f]{64}$/u,
          );
          return start({ ...input, expectedToolFingerprint: "a".repeat(64) });
        }
        const executable =
          process.platform === "win32" ? "provider.exe" : "provider";
        const modified = new Date(Date.now() - 60000);
        await utimes(join(root, executable), modified, modified);
        return start(input);
      });
      const refused = await stale.startNative({
        ...launch,
        operationId: "stale",
      });
      expect(refused).toMatchObject({
        status: "failed",
        error: {
          code: guarded ? "tool_inventory_changed" : "launch_settings_changed",
        },
      });
      expect(
        await stale.startNative({ ...launch, operationId: "stale" }),
      ).toEqual(refused);
      await expect(readFile(log)).rejects.toMatchObject({ code: "ENOENT" });
      if (guarded) {
        const drift = await approve("changed-payer");
        const account = join(root, "account.json");
        const original = await readFile(account, "utf8");
        vi.spyOn(owner, "startNative").mockImplementationOnce(async (input) => {
          await writeFile(
            account,
            original.replace("private-payer", "changed-payer"),
          );
          return start(input);
        });
        expect(
          await drift.startNative({
            ...launch,
            operationId: "changed-payer",
          }),
        ).toMatchObject({
          status: "failed",
          error: { code: "quota_evidence_changed" },
        });
        await writeFile(account, original);
        await expect(readFile(log)).rejects.toMatchObject({ code: "ENOENT" });

        for (const kind of ["program", "home"]) {
          const operationId = `replaced-${kind}-before-worker`;
          const replaced = await approve(operationId);
          const request = { ...launch, operationId };
          await writeFile(join(root, "replace-before-worker"), kind);
          let submitter = replaced;
          if (kind === "program") {
            await writeFile(join(root, "drop-refusal"), "lose");
            const lost = await replaced.startNative(request);
            expect(lost).toMatchObject({ status: "uncertain" });
            await expect(
              readFile(join(root, "drop-refusal")),
            ).rejects.toMatchObject({
              code: "ENOENT",
            });
            submitter = await open(reviewedLaunch);
          }
          const rejected = await submitter.startNative(request);
          expect(rejected).toMatchObject({
            status: "failed",
            error: { code: "launch_settings_changed" },
          });
          const replay = await open(reviewedLaunch);
          expect(await replay.startNative(request)).toEqual(rejected);
          await expect(readFile(log)).rejects.toMatchObject({ code: "ENOENT" });
          await promisify(execFile)(python, [
            "-B",
            "-c",
            `
from pathlib import Path
import sys
from agent_manager import Manager
root = Path(sys.argv[1])
manager = Manager("codex", config=root / "providers.toml", root=root / "agents")
assert not manager.state().get("runs")
assert manager.budget("work", refresh=True, cwd=root / "workspace")["status"] == "ok"
`,
            root,
          ]);
        }
      }
      const current = await approve("fresh");
      const approved = { ...launch, operationId: "fresh" };
      if (guarded) {
        vi.spyOn(owner, "startNative").mockImplementationOnce(async (input) => {
          await start(input);
          throw new ManagerHostError(
            "host_unavailable",
            "Lost the terminal reply.",
            true,
          );
        });
        expect(await current.startNative(approved)).toMatchObject({
          status: "uncertain",
        });
      }
      const launched = await current.startNative(approved);
      expect(launched).toMatchObject({
        status: "completed",
        policyDecisionId: expect.any(String),
      });
      expect(await current.startNative(approved)).toEqual(launched);
      await vi.waitFor(
        async () =>
          expect(
            (await readFile(log, "utf8"))
              .trim()
              .split("\n")
              .map((line) => JSON.parse(line)),
          ).toEqual([["--no-daemon", ...launch.args]]),
        { timeout: 10000 },
      );
      const execution = launched.executionId;
      if (!execution) throw new Error("Expected an owned native execution");
      await expect(current.inspectNative(execution)).resolves.toMatchObject({
        lifecycle: "running",
      });
      if (!guarded) {
        const outputCall = vi.spyOn(owner, "nativeOutput");
        await expect(
          current.nativeOutput(execution, 0, 5),
        ).rejects.toMatchObject({ code: "policy_denied" });
        expect(outputCall).not.toHaveBeenCalled();
        // ConPTY may prepend terminal negotiation sequences to the worker's first bytes.
        const marker = Buffer.from("abcdefgh-terminal");
        let retained = Buffer.alloc(0);
        const deadline =
          Date.now() + (process.platform === "win32" ? 120_000 : 30_000);
        while (
          !retained.includes(marker) &&
          retained.length < 1024 &&
          Date.now() < deadline
        ) {
          const offset = retained.length;
          const page = await current.nativeOutput(execution, offset, 4);
          if (page.gap) throw new Error("Expected retained terminal output");
          const bytes = Buffer.from(page.data.data, "base64");
          expect(bytes.length).toBeLessThanOrEqual(4);
          expect(page.from_offset).toBe(offset);
          expect(page.next_offset).toBe(offset + bytes.length);
          retained = Buffer.concat([retained, bytes]);
          if (!page.has_more && !retained.includes(marker))
            await new Promise((resolve) => setTimeout(resolve, 100));
        }
        expect(retained.includes(marker)).toBe(true);
      } else {
        const usage = await promisify(execFile)(sentinelPython, [
          "-c",
          `
import sys, sqlite3
with sqlite3.connect(sys.argv[1]) as db:
    assert db.execute("SELECT state,execution_id FROM conversation_provider_starts ORDER BY state").fetchall() == [
        ("started",sys.argv[2]), *[("unsubmitted", None)] * 4]
`,
          join(root, "sentinel.sqlite3"),
          execution,
        ]);
        expect(usage.stderr).toBe("");
        const next = await approve("another");
        expect(
          await next.startNative({ ...launch, operationId: "another" }),
        ).toMatchObject({
          status: "pending",
          error: { code: "provider_start_waiting" },
        });
        const member = { ...launch, mode: "native" as const };
        const batch = {
          operationId: "terminal-batch",
          launches: [member, member],
        };
        const held = await next.startParallel(batch);
        expect(held.members.map((m) => m.error?.code)).toEqual([
          "policy_approval_required",
          "policy_approval_required",
        ]);
        const approvals = held.members.map((m) => m.approvalId);
        expect(new Set(approvals).size).toBe(2);
        const pending = await open();
        expect(await pending.startParallel(batch)).toEqual(held);
        for (const approval of approvals) {
          if (!approval) throw new Error("Missing terminal batch approval");
          const review = await fetch(
            `${sentinel.url}/v1/approvals/${approval}/review`,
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
        }
        const waiting = await pending.startParallel(batch);
        expect(waiting.members.map((m) => m.error?.code)).toEqual([
          "provider_start_waiting",
          "provider_start_waiting",
        ]);
        const reopened = await open();
        const again = await reopened.startParallel(batch);
        expect(again.members.map((m) => m.operationId)).toEqual(
          waiting.members.map((m) => m.operationId),
        );
        expect(again.members.map((m) => m.status)).toEqual([
          "pending",
          "pending",
        ]);
        await expect(
          reopened.startNative({
            ...launch,
            args: ["--model", "fixture"],
            operationId: "interactive",
          }),
        ).rejects.toMatchObject({ code: "provider_start_unavailable" });
        expect((await readFile(log, "utf8")).trim().split("\n")).toHaveLength(
          1,
        );
        await limit(3);
        const ready = await open();
        const launchedBatch = await ready.startParallel(batch);
        expect(launchedBatch.members.map((m) => m.status)).toEqual([
          "completed",
          "completed",
        ]);
        expect(launchedBatch.members.map((m) => m.ownerOperationId)).toEqual(
          waiting.members.map((m) => m.ownerOperationId),
        );
        expect(await ready.startParallel(batch)).toEqual(launchedBatch);
        await vi.waitFor(
          async () => {
            expect(
              (await readFile(log, "utf8")).trim().split("\n"),
            ).toHaveLength(3);
          },
          { timeout: 10000 },
        );
      }
    } finally {
      await cleanIntegrationFixture(root, cleanup);
    }
  },
  process.platform === "win32" ? 360_000 : 65_000,
);
