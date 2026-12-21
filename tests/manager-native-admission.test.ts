import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import {
  copyFile,
  mkdir,
  mkdtemp,
  readdir,
  readFile,
  realpath,
  rm,
  writeFile,
} from "node:fs/promises";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { expect, test } from "vitest";
import { sentinelPython, startSentinel } from "./fixtures/sentinel.js";

const python = process.env.CONDUCTOR_FIXTURE_PYTHON;
const cli = fileURLToPath(
  new URL(
    "../packages/orchestration/conversation/dist/cli.js",
    import.meta.url,
  ),
);
const run = promisify(execFile);
const managerFixture = process.env.CONDUCTOR_MANAGER_OPENCODE_FIXTURE_ROOT;

async function publishHistoryClassificationPolicy(
  interpreter: string,
  database: string,
) {
  await run(interpreter, [
    "-c",
    `
import sys
from sentinel import Sentinel
sentinel = Sentinel(sys.argv[1])
def publish(identifier, operation, rules, previous):
    policy = {"schema_version": 1, "id": identifier, "scope": {"type": "instance"},
              "operation": operation, "rules": rules}
    draft = sentinel.save_draft(policy, expected_generation=previous)
    sentinel.publish(identifier, expected_generation=draft["draft_generation"])
publish("fixture-history-classification", "conversation.history_transfer", [
    {"id": "deny-restricted-history", "effect": "DENY",
     "reason": "Restricted workspace history must stay in its source environment.",
     "when": {"field": "context.data_classification", "op": "eq", "value": "restricted"}},
    {"id": "allow-classified-history", "effect": "ALLOW", "reason": "Allow internal history at the approved route.",
     "when": {"all": [{"field": "context.data_classification", "op": "eq", "value": "internal"},
                      {"field": "context.data_classification_source", "op": "eq", "value": "workspace_config"},
                      {"field": "context.data_classification_digest", "op": "exists"}]}},
], 0)
publish("fixture-original-history", "conversation.history_access", [
    {"id": "classified-original", "effect": "ALLOW", "reason": "Allow internal history at its classified destination.",
     "when": {"field": "context.data_classification", "op": "eq", "value": "internal"}},
], 0)
publish("native-launch-headroom", "conversation.native_start", [
    {"id": "allow-native-launch", "effect": "ALLOW", "reason": "Allow the separately governed provider launch.",
     "when": {"field": "context.source", "op": "eq", "value": "manager_cli"}},
], 1)
`,
    database,
  ]);
}

test.skipIf(
  !python ||
    !sentinelPython ||
    !managerFixture ||
    (process.platform === "win32" && !process.env.CM_TEST_COMMAND_LAUNCHER),
)(
  "blocks classified OpenCode history through the real Manager before its import dispatch",
  async () => {
    if (!python || !sentinelPython || !managerFixture)
      throw new Error(
        "Configure the Manager fixture root and both fixture interpreters.",
      );
    const root = await mkdtemp(
      join(tmpdir(), "manager-history-classification-"),
    );
    const sentinel = await startSentinel(root);
    try {
      await publishHistoryClassificationPolicy(
        sentinelPython,
        join(root, "sentinel.sqlite3"),
      );
      await run(
        python,
        [
          fileURLToPath(
            new URL(
              "./fixtures/manager-opencode-classification.py",
              import.meta.url,
            ),
          ),
        ],
        {
          env: {
            ...process.env,
            PYTHONPATH: managerFixture,
            AGENT_MANAGER_CONDUCTOR_CLI: cli,
            CONDUCTOR_SENTINEL_MODE: "enforce",
            CONDUCTOR_SENTINEL_URL: sentinel.url,
            CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
            CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
            CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
          },
          timeout: process.platform === "win32" ? 75_000 : 20_000,
        },
      );
    } finally {
      await sentinel.close();
      await rm(root, { recursive: true, force: true });
    }
  },
  process.platform === "win32" ? 90_000 : 30_000,
);

test.skipIf(!sentinelPython).each([
  { provider: "opencode", historyMode: undefined },
  { provider: "codex", historyMode: "codex-linux-history" },
  { provider: "claude", historyMode: "claude-transcript-path" },
  { provider: "copilot", historyMode: "copilot-session-link" },
])(
  "rejects a changed $provider history classification after Sentinel admitted the exact destination",
  async ({ provider, historyMode }) => {
    if (!sentinelPython)
      throw new Error("Configure the Sentinel fixture interpreter.");
    const root = await mkdtemp(
      join(tmpdir(), "history-classification-policy-"),
    );
    const workspace = await realpath(root);
    const config = join(workspace, "classification.json");
    const sentinel = await startSentinel(root);
    const writeClassification = (classification: string) =>
      writeFile(
        config,
        JSON.stringify({
          workspace,
          sources: [{ provider, environmentId: "source-env", classification }],
          destinations: [
            {
              provider,
              environmentId: "target-env",
              profile: "target",
              classifications: ["internal", "restricted"],
            },
          ],
        }),
      );
    const request = {
      action: historyMode ? "history_access" : "history_transfer",
      provider,
      profile: "target",
      environmentId: "target-env",
      sourceEnvironmentId: "source-env",
      cwd: workspace,
      processCwd: workspace,
      runtime: "direct",
      runId: null,
      sessionId: "session-id",
      historyRevision: `sha256:${"a".repeat(64)}`,
      intent: "b".repeat(64),
      ...(historyMode ? { historyMode } : { transferId: "c".repeat(64) }),
    };
    let observed: unknown;
    let authorization: unknown;
    const proxy = createServer((incoming, outgoing) => {
      void (async () => {
        const chunks: Buffer[] = [];
        for await (const chunk of incoming) chunks.push(Buffer.from(chunk));
        const body = Buffer.concat(chunks).toString();
        const response = await fetch(
          new URL(incoming.url ?? "/", sentinel.url),
          {
            method: incoming.method,
            headers: {
              authorization: String(incoming.headers.authorization),
              "content-type": "application/json",
            },
            ...(body ? { body } : {}),
          },
        );
        const result = await response.text();
        if (incoming.url === "/v1/evaluate" && response.ok) {
          observed = JSON.parse(body).request;
          authorization = JSON.parse(result).effect;
          await writeClassification("restricted");
        }
        outgoing
          .writeHead(response.status, { "content-type": "application/json" })
          .end(result);
      })().catch(() => outgoing.destroy());
    });
    try {
      await publishHistoryClassificationPolicy(
        sentinelPython,
        join(root, "sentinel.sqlite3"),
      );
      await writeClassification("internal");
      const listening = once(proxy, "listening");
      proxy.listen(0, "127.0.0.1");
      await listening;
      const child = spawn(process.execPath, [cli, "manager-native-admission"], {
        env: {
          ...process.env,
          CONDUCTOR_WORKSPACE: workspace,
          CONDUCTOR_SENTINEL_NATIVE_HISTORY_CLASSIFICATION_FILE: config,
          CONDUCTOR_SENTINEL_MODE: "enforce",
          CONDUCTOR_SENTINEL_URL: `http://127.0.0.1:${(proxy.address() as AddressInfo).port}`,
          CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
          CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
          CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
        },
        stdio: ["pipe", "pipe", "pipe"],
      });
      const error: Buffer[] = [];
      child.stderr.on("data", (chunk: Buffer) => error.push(chunk));
      child.stdin.end(JSON.stringify(request));
      expect(await once(child, "close")).toEqual([1, null]);
      expect(authorization).toBe("ALLOW");
      expect(observed).toMatchObject({
        operation: historyMode
          ? "conversation.history_access"
          : "conversation.history_transfer",
        context: {
          provider,
          data_classification: "internal",
          data_classification_source: "workspace_config",
          source_environment_id: "source-env",
          environment_id: "target-env",
          profile: "target",
        },
      });
      expect(JSON.parse(Buffer.concat(error).toString())).toMatchObject({
        code: "data_classification_changed",
      });
    } finally {
      if (proxy.listening) {
        const closed = once(proxy, "close");
        proxy.close();
        await closed;
      }
      await sentinel.close();
      await rm(root, { recursive: true, force: true });
    }
  },
  15_000,
);

test.skipIf(
  !python ||
    !sentinelPython ||
    (process.platform === "win32" && !process.env.CM_TEST_COMMAND_LAUNCHER),
)(
  "governs the real Manager native CLI through Conductor and rejects quota changes before launch",
  async () => {
    if (!python || !sentinelPython)
      throw new Error(
        "Configure the Manager and Sentinel fixture interpreters.",
      );
    const root = await mkdtemp(join(tmpdir(), "manager-native-policy-"));
    await mkdir(join(root, "workspace"));
    const workspace = await realpath(join(root, "workspace"));
    const sentinel = await startSentinel(root);
    try {
      const windows = process.platform === "win32";
      const runtime = join(root, windows ? "codex.exe" : "fixture-codex");
      const script = windows ? join(root, "provider.py") : runtime;
      if (windows) {
        const launcher = process.env.CM_TEST_COMMAND_LAUNCHER;
        if (!launcher)
          throw new Error("Configure the Windows command launcher.");
        await copyFile(launcher, runtime);
        await writeFile(
          join(root, "codex.aixand-command.json"),
          JSON.stringify({
            root,
            commands: { codex: { program: python, args: ["-B", script] } },
          }),
        );
      }
      const observed = join(root, "launched.json");
      await writeFile(
        script,
        `#!${python}
import json, os, sys
from pathlib import Path
Path(${JSON.stringify(observed)}).write_text(json.dumps({
 "args": sys.argv[1:], "cwd": os.getcwd(),
 "credentials": [name for name in os.environ if name.startswith("CONDUCTOR_SENTINEL_")]
}))
`,
        { mode: 0o700 },
      );
      const config = join(root, "providers.toml");
      await writeFile(
        config,
        ["codex", "claude"]
          .map(
            (provider) =>
              `[providers.${provider}]\nexecutable = ${JSON.stringify(runtime)}\n`,
          )
          .join(""),
      );
      const home = join(root, "manager");
      const seedScript = `
from pathlib import Path
import json, sys, time
from agent_manager import Manager
from agent_manager.budgets.models import bucket
from agent_manager.budgets.service import _revision
from agent_manager.storage.files import atomic
manager = Manager("codex", Path(sys.argv[1]), Path(sys.argv[2]))
if "work" not in manager.state()["profiles"]:
    manager.new_profile("work")
target = manager.resolve_profile("work")
now = time.time()
atomic(manager.root / "budgets" / (target.environment_id + ".json"), json.dumps({
    "revision": _revision(manager, target, manager.home(target)),
    "observed_at": now, "checked_at": now, "failure_code": None,
    "buckets": [bucket("daily", "Daily", remaining_percent=int(sys.argv[3]))],
}).encode())
`;
      const seed = (quota: number) =>
        run(python, ["-c", seedScript, config, home, String(quota)], {
          cwd: workspace,
        });
      await run(python, [
        "-c",
        "from pathlib import Path; import sys; from agent_manager import Manager; Manager('claude', Path(sys.argv[1]), Path(sys.argv[2])).new_profile('work')",
        config,
        home,
      ]);
      await run(sentinelPython, [
        "-c",
        `
import sys
from sentinel import Sentinel
sentinel = Sentinel(sys.argv[1])
policy = {"schema_version":1,"id":"native-launch-headroom","scope":{"type":"instance"},
    "operation":"conversation.native_start","rules":[
        {"id":"unverified-codex","effect":"DENY","reason":"Codex allowance was not verified.",
         "when":{"all":[{"field":"context.provider","op":"eq","value":"codex"},
                        {"not":{"field":"context.quota_state","op":"eq","value":"available"}}]}},
        {"id":"budget-floor","effect":"DENY","reason":"Native allowance below the floor.",
         "guard":{"field":"context.quota_state","op":"eq","value":"available"},
         "when":{"field":"context.quota_allowance.remaining.percent","op":"lt","value":25}},
        {"id":"review-native","effect":"REQUIRE_APPROVAL","independent_reviewer":True,"reason":"Review this native CLI launch.",
         "when":{"field":"context.source","op":"eq","value":"manager_cli"}}
    ]}
draft = sentinel.save_draft(policy, expected_generation=1)
sentinel.publish(policy["id"], expected_generation=draft["draft_generation"])
`,
        join(root, "sentinel.sqlite3"),
      ]);
      let changeQuota = false;
      let lastContext: unknown;
      const admitted: string[] = [];
      const requestedReviews = new Map<string, unknown>();
      const proxy = createServer((incoming, outgoing) => {
        void (async () => {
          const chunks: Buffer[] = [];
          for await (const chunk of incoming) chunks.push(Buffer.from(chunk));
          const body = Buffer.concat(chunks).toString();
          const upstream = await fetch(
            new URL(incoming.url ?? "/", sentinel.url),
            {
              method: incoming.method,
              headers: {
                authorization: String(incoming.headers.authorization),
                "content-type": "application/json",
              },
              ...(body ? { body } : {}),
            },
          );
          const response = await upstream.text();
          if (incoming.url === "/v1/evaluate" && upstream.ok) {
            const decision = JSON.parse(response);
            lastContext = JSON.parse(body).request.context;
            if (decision.effect === "REQUIRE_APPROVAL") {
              requestedReviews.set(decision.approval_id, lastContext);
            }
            if (decision.effect === "ALLOW") {
              admitted.push(decision.decision_id);
              if (changeQuota) {
                changeQuota = false;
                await seed(20);
              }
            }
          }
          outgoing
            .writeHead(upstream.status, { "content-type": "application/json" })
            .end(response);
        })().catch(() => outgoing.destroy());
      });
      const listening = once(proxy, "listening");
      proxy.listen(0, "127.0.0.1");
      await listening;
      try {
        const env = {
          ...process.env,
          CONDUCTOR_SENTINEL_MODE: "enforce",
          CONDUCTOR_SENTINEL_URL: `http://127.0.0.1:${(proxy.address() as AddressInfo).port}`,
          CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
          CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
          CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
          CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS: "120",
          CONDUCTOR_WORKSPACE: workspace,
          AGENT_MANAGER_CONDUCTOR_CLI: cli,
        };
        const baseArgs = [
          "-m",
          "agent_manager.interfaces.cli.dispatch",
          "--config",
          config,
          "--home",
          home,
        ];
        const invoke = (
          cwd = workspace,
          model = "gpt-fixture",
          options: string[] = [],
          provider = "codex",
        ) =>
          run(
            python,
            [
              ...baseArgs,
              provider,
              "run",
              "work",
              "--model",
              model,
              ...options,
            ],
            { cwd, env, timeout: windows ? 30_000 : 10_000 },
          );
        const blocked = async (...args: Parameters<typeof invoke>) => {
          try {
            await invoke(...args);
          } catch (error) {
            expect(error).toMatchObject({ code: 2 });
            return (error as { stderr: string }).stderr;
          }
          throw new Error("Native launch unexpectedly succeeded.");
        };
        const approval = (message: string) => {
          const id = /Sentinel approval (\S+) is required/.exec(message)?.[1];
          expect(id).toEqual(expect.any(String));
          return String(id);
        };
        const operator = {
          authorization: `Bearer ${sentinel.operator}`,
          "content-type": "application/json",
        };
        const review = async (
          id: string,
          provider = "codex",
          model: string | null = "gpt-fixture",
        ) => {
          const record = await fetch(`${sentinel.url}/v1/approvals/${id}`, {
            headers: operator,
          });
          expect(await record.json()).toMatchObject({
            request: {
              operation: "conversation.native_start",
            },
          });
          expect(requestedReviews.get(id)).toMatchObject({
            source: "manager_cli",
            provider,
            model,
            runtime: "direct",
            launch_type: "new",
          });
          const reviewed = await fetch(
            `${sentinel.url}/v1/approvals/${id}/review`,
            {
              method: "POST",
              headers: operator,
              body: JSON.stringify({ resolution: "approved" }),
            },
          );
          expect(reviewed.status).toBe(200);
        };

        await seed(20);
        expect(await blocked()).toContain("Sentinel denied");
        await expect(readFile(observed)).rejects.toMatchObject({
          code: "ENOENT",
        });
        expect(await blocked(root)).toContain(
          "outside the authorized workspace",
        );
        expect(
          await blocked(workspace, "gpt-fixture", ["--", "--cd", root]),
        ).toContain("outside the authorized workspace");
        await seed(75);
        expect(
          await blocked(workspace, "gpt-fixture", [
            "--",
            "-c",
            'model="other"',
          ]),
        ).toContain("Sentinel denied");
        expect(lastContext).toMatchObject({
          model: null,
          quota_state: "unknown",
        });
        const first = approval(await blocked());
        expect(approval(await blocked())).toBe(first);
        await review(first);
        expect(approval(await blocked(workspace, "different-model"))).not.toBe(
          first,
        );
        changeQuota = true;
        expect(await blocked()).toContain("quota changed");
        await expect(readFile(observed)).rejects.toMatchObject({
          code: "ENOENT",
        });
        await expect(
          readdir(join(home, "codex", "sdk-runs")),
        ).rejects.toMatchObject({ code: "ENOENT" });

        await seed(82);
        const second = approval(await blocked());
        expect(second).not.toBe(first);
        await review(second);
        await invoke();
        expect(JSON.parse(await readFile(observed, "utf8"))).toMatchObject({
          args: expect.arrayContaining(["--model", "gpt-fixture"]),
          credentials: [],
          cwd: workspace,
        });
        const directory = join(home, "codex", "sdk-runs");
        const receipts = (await readdir(directory)).filter((name) =>
          name.endsWith(".json"),
        );
        expect(receipts).toHaveLength(1);
        expect(
          JSON.parse(await readFile(join(directory, receipts[0]), "utf8")),
        ).toMatchObject({
          status: "finished",
          policy_decision_id: admitted[1],
        });
        expect(approval(await blocked())).not.toBe(second);
        expect(
          (await readdir(directory)).filter((name) => name.endsWith(".json")),
        ).toEqual(receipts);

        const claude: Parameters<typeof invoke> = [
          workspace,
          "claude-fixture",
          [],
          "claude",
        ];
        const claudeApproval = approval(await blocked(...claude));
        expect(approval(await blocked(...claude))).toBe(claudeApproval);
        await review(claudeApproval, "claude", null);
        await invoke(...claude);
        expect(JSON.parse(await readFile(observed, "utf8"))).toMatchObject({
          args: expect.arrayContaining([
            "--model",
            "claude-fixture",
            "--session-id",
            expect.any(String),
          ]),
          credentials: [],
          cwd: workspace,
        });
      } finally {
        const closed = once(proxy, "close");
        proxy.close();
        proxy.closeAllConnections();
        await closed;
      }
    } finally {
      await sentinel.close();
      await rm(root, { recursive: true, force: true });
    }
  },
  process.platform === "win32" ? 160_000 : 35_000,
);

test.skipIf(
  !python ||
    !sentinelPython ||
    (process.platform === "win32" && !process.env.CM_TEST_COMMAND_LAUNCHER),
)(
  "reviews Manager native settings without sending arguments or environment values to Sentinel",
  async () => {
    if (!python || !sentinelPython)
      throw new Error("Configure the fixture interpreters.");
    const root = await mkdtemp(
      join(await realpath(tmpdir()), "native-settings-"),
    );
    const workspace = join(root, "workspace");
    await mkdir(workspace);
    const sentinel = await startSentinel(root);
    try {
      await run(python, [
        fileURLToPath(
          new URL("./fixtures/opencode-spending-cap.py", import.meta.url),
        ),
        "initialize",
        root,
      ]);
      const database = join(root, "sentinel.sqlite3");
      const publish = async (accepted = "") =>
        run(sentinelPython, [
          "-c",
          `
from importlib.resources import files
import json,sys
from sentinel import Sentinel
s=Sentinel(sys.argv[1])
if not sys.argv[2]:
    base=dict(schema_version=1,id="native-launch-headroom",scope={"type":"instance"},operation="conversation.native_start",
              rules=[dict(id="allow-owner",effect="ALLOW",reason="Allow native Manager commands.",
                          when={"field":"context.source","op":"eq","value":"manager_cli"})])
    draft=s.save_draft(base,expected_generation=1)
    s.publish(base["id"],expected_generation=draft["draft_generation"])
doc=json.loads(files("sentinel").joinpath("examples","native-launch-review.json").read_text())
doc["scope"]["id"]="fixture-project"
if sys.argv[2]:
    doc["rules"][1]["when"]["not"]["value"]=[sys.argv[2]]
draft=s.save_draft(doc,expected_generation=int(bool(sys.argv[2])))
s.publish(doc["id"],expected_generation=draft["draft_generation"])
`,
          database,
          accepted,
        ]);
      await publish();
      const secret = "fixture-env-value-6841";
      const prompt = "fixture-argument-value-8391";
      const invoke = (message = prompt, variable = secret) =>
        run(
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
            "--prompt",
            message,
          ],
          {
            cwd: workspace,
            env: {
              ...process.env,
              AGENT_MANAGER_CONDUCTOR_CLI: cli,
              CONDUCTOR_WORKSPACE: workspace,
              CONDUCTOR_SENTINEL_MODE: "enforce",
              CONDUCTOR_SENTINEL_URL: sentinel.url,
              CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
              CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
              CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
              PRIVATE_FIXTURE_VALUE: variable,
              CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS: undefined,
            },
            timeout: 30000,
          },
        );
      const headers = {
        authorization: `Bearer ${sentinel.operator}`,
        "content-type": "application/json",
      };
      const pending = async (message = prompt, variable = secret) => {
        const result = await invoke(message, variable).catch(
          (error: unknown) => error,
        );
        expect(result).toMatchObject({ code: 2 });
        const reason = (result as { stderr: string }).stderr;
        const id = /Sentinel approval (\S+) is required/.exec(reason)?.[1];
        expect(id, reason).toEqual(expect.any(String));
        const response = await fetch(`${sentinel.url}/v1/approvals/${id}`, {
          headers,
        });
        expect(response.status).toBe(200);
        const body = await response.text();
        expect(body).not.toContain(variable);
        expect(body).not.toContain(message);
        expect(body).not.toContain("PRIVATE_FIXTURE_VALUE");
        const record = JSON.parse(body);
        const context = record.request.context;
        expect(context).toEqual({
          source: "manager_cli",
          owner_route: "manager-native-cli",
          native_launch_digest: record.request.parameters.operation_key,
          native_environment_digest: expect.stringMatching(/^[0-9a-f]{64}$/),
          native_arguments_digest: expect.stringMatching(/^[0-9a-f]{64}$/),
        });
        return { id, ...context };
      };
      const original = await pending();
      expect(await pending()).toEqual(original);
      const reviewed = await fetch(
        `${sentinel.url}/v1/approvals/${original.id}/review`,
        {
          method: "POST",
          headers,
          body: JSON.stringify({ resolution: "approved" }),
        },
      );
      expect(reviewed.status).toBe(200);
      const changedArgs = await pending(`${prompt}-changed`);
      expect(changedArgs.id).not.toBe(original.id);
      expect(changedArgs.native_arguments_digest).not.toBe(
        original.native_arguments_digest,
      );
      expect(changedArgs.native_environment_digest).toBe(
        original.native_environment_digest,
      );
      const changedEnv = await pending(prompt, `${secret}-changed`);
      expect(changedEnv.id).not.toBe(original.id);
      expect(changedEnv.native_environment_digest).not.toBe(
        original.native_environment_digest,
      );
      expect(changedEnv.native_arguments_digest).toBe(
        original.native_arguments_digest,
      );
      const log = join(root, "launches.jsonl");
      await expect(readFile(log)).rejects.toMatchObject({ code: "ENOENT" });
      await invoke();
      await publish(original.native_launch_digest);
      await invoke();
      await invoke();
      await pending(prompt, `${secret}-other`);
      const launches = (await readFile(log, "utf8"))
        .trim()
        .split("\n")
        .map((line) => JSON.parse(line));
      expect(launches).toHaveLength(3);
      for (const launch of launches)
        expect(launch.args).toEqual(["--standalone", "--prompt", prompt]);
    } finally {
      await sentinel.close();
      await rm(root, { recursive: true, force: true });
    }
  },
  process.platform === "win32" ? 180_000 : 75_000,
);
