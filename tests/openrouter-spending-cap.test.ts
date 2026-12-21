import { execFile } from "node:child_process";
import {
  mkdir,
  mkdtemp,
  readFile,
  realpath,
  rm,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { expect, test } from "vitest";
import { sentinelPython, startSentinel } from "./fixtures/sentinel.js";

const python = process.env.CONDUCTOR_FIXTURE_PYTHON;
const windows = process.platform === "win32";
const launcher = process.env.CM_TEST_COMMAND_LAUNCHER;
const run = promisify(execFile);
const cli = fileURLToPath(
  new URL(
    "../packages/orchestration/conversation/dist/cli.js",
    import.meta.url,
  ),
);
const fixture = fileURLToPath(
  new URL("./fixtures/opencode-spending-cap.py", import.meta.url),
);

test
  .skipIf(!python || !sentinelPython || (windows && !launcher))
  .each(["key", "free requests", "purchased credits"])(
  "reviews the exact OpenRouter %s cap and rechecks it before a native Manager launch",
  async (scenario) => {
    const free = scenario === "free requests";
    const credits = scenario === "purchased credits";
    if (!python || !sentinelPython)
      throw new Error("Configure the Manager and Sentinel interpreters.");
    const root = await mkdtemp(join(await realpath(tmpdir()), "or-cap-"));
    const workspace = join(root, "workspace");
    await mkdir(workspace);
    const sentinel = await startSentinel(root);
    try {
      await run(python, [
        fixture,
        "initialize",
        root,
        ...(credits ? ["credits"] : []),
      ]);
      await run(sentinelPython, [
        "-c",
        `import sys
from sentinel import Sentinel
sentinel = Sentinel(sys.argv[1])
source = dict(field="context.quota_spending_cap_source", op="eq", value="openrouter_current_key")
headroom = dict(all=[source,
    dict(field="context.quota_spending_cap.state", op="eq", value="available"),
    dict(field="context.quota_spending_cap.remaining.usd", op="gte", value=10)])
rules = [dict(id="require-cap", effect="DENY", reason="A verified key cap needs at least ten dollars of headroom",
    when={"not": headroom}),
    dict(id="review-paid-key", effect="REQUIRE_APPROVAL", independent_reviewer=True,
    reason="Review spend on the selected OpenRouter key", when=headroom)]
draft = sentinel.save_draft(dict(schema_version=1, id="native-launch-headroom", operation="conversation.native_start",
    scope={"type": "instance"}, rules=rules), expected_generation=1)
sentinel.publish("native-launch-headroom", expected_generation=draft["draft_generation"])
if sys.argv[2] in ("free", "credits"):
    import json
    from importlib.resources import files
    name = "openrouter-purchased-floor" if sys.argv[2] == "credits" else "openrouter-free-model-floor"
    policy = json.loads(files("sentinel").joinpath("examples", name + ".json").read_text())
    policy["scope"]["id"] = "fixture-project"
    current = sentinel.save_draft(policy)
    sentinel.publish(policy["id"], expected_generation=current["draft_generation"])`,
        join(root, "sentinel.sqlite3"),
        free ? "free" : credits ? "credits" : "paid",
      ]);
      const model = free
        ? "openrouter/openai/fixture:free"
        : "openrouter/openai/fixture";
      const base = [
        "-m",
        "agent_manager.interfaces.cli.dispatch",
        "--config",
        join(root, "providers.toml"),
        "--home",
        join(root, "manager"),
        "opencode",
      ];
      const provider = (
        remaining: number,
        connection = "fixture-key",
        reset?: number,
      ) =>
        writeFile(
          join(root, "provider.json"),
          JSON.stringify({ remaining, connection, reset }),
        );
      const refresh = async () => {
        const { stdout } = await run(
          python,
          [
            ...base,
            "budget",
            "work",
            "--cwd",
            workspace,
            "--model",
            model,
            "--refresh",
            "--json",
          ],
          { cwd: workspace },
        );
        return JSON.parse(stdout);
      };
      const invoke = (selectModel = true) =>
        run(
          python,
          [...base, "run", "work", ...(selectModel ? ["--model", model] : [])],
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
              CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS: "300",
            },
          },
        );
      const refused = async (selectModel = true) => {
        const rejected = await invoke(selectModel).catch(
          (error: unknown) => error,
        );
        expect(rejected).toMatchObject({ code: 2, stderr: expect.any(String) });
        await expect(
          readFile(join(root, "launches.jsonl")),
        ).rejects.toMatchObject({ code: "ENOENT" });
        return (rejected as { stderr: string }).stderr;
      };
      const requestReview = async () => {
        const message = await refused();
        const match = /Sentinel approval (\S+) is required/.exec(message);
        expect(match?.[1], message).toEqual(expect.any(String));
        return match?.[1] as string;
      };
      const approve = async (id: string) => {
        const response = await fetch(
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
        expect(response.status).toBe(200);
      };
      if (credits) {
        const balance = (purchased: number) =>
          writeFile(
            join(root, "provider.json"),
            JSON.stringify({
              connection: "fixture-key",
              remaining: 30,
              purchased,
            }),
          );
        for (const micros of [0, 4_999_999]) {
          await balance(micros);
          await refresh();
          expect(await refused()).toContain("Sentinel denied");
        }
        await balance(6_000_000);
        await refresh();
        const review = await requestReview();
        await approve(review);
        await balance(4_999_999);
        expect(await refused()).toContain(
          "live OpenRouter connection or spending cap changed",
        );
        await balance(5_000_000);
        await refresh();
        const revised = await requestReview();
        expect(revised).not.toBe(review);
        await approve(revised);
        await invoke();
        expect(
          JSON.parse(
            (await readFile(join(root, "launches.jsonl"), "utf8")).trim(),
          ),
        ).toEqual({
          args: ["--standalone"],
          cwd: workspace,
          model,
        });
        return;
      }
      if (free) {
        const window = (requests?: number) =>
          writeFile(
            join(root, "provider.json"),
            JSON.stringify({
              connection: "fixture-key",
              remaining: 30,
              model: "openai/fixture:free",
              requests,
            }),
          );
        await window();
        await refresh();
        expect(await refused()).toContain("Sentinel denied");
        await window(0);
        await refresh();
        expect(await refused()).toContain(
          "OpenRouter free requests reset reported for",
        );
        await window(1);
        await refresh();
        expect(await refused()).toContain("Sentinel denied");
        await window(3);
        const report = await refresh();
        expect(report.buckets).toContainEqual(
          expect.objectContaining({
            id: "openrouter:free-daily",
            unit: "requests",
            remaining: 3,
            scope: { model, surface: "openrouter-free" },
          }),
        );
        const review = await requestReview();
        await approve(review);
        await window(0);
        expect(await refused()).toContain(
          "live OpenRouter connection or spending cap changed",
        );
        await window(2);
        await refresh();
        const revised = await requestReview();
        expect(revised).not.toBe(review);
        await approve(revised);
        await invoke();
        expect(
          JSON.parse(
            (await readFile(join(root, "launches.jsonl"), "utf8")).trim(),
          ),
        ).toEqual({
          args: ["--standalone"],
          cwd: workspace,
          model,
        });
        return;
      }
      const reset = Math.floor(Date.now() / 1000) + 3600;
      await provider(0, "fixture-key", reset);
      await refresh();
      expect(await refused()).toContain(
        `OpenRouter spending cap reset reported for ${new Date(reset * 1000).toISOString()}`,
      );
      await provider(0);
      await refresh();
      expect(await refused()).not.toContain("reset reported");
      await provider(4);
      expect(await refresh()).toMatchObject({
        buckets: [
          { id: "openrouter:key", kind: "spending-cap", remaining: 4 },
          {
            id: "openrouter:account-balance",
            kind: "allowance",
            status: "unknown",
          },
        ],
      });
      expect(await refused()).toContain("Sentinel denied");

      await provider(30);
      await refresh();
      expect(await refused(false)).toContain("Sentinel denied");
      const first = await requestReview();
      await approve(first);
      await provider(5);
      expect(await refused()).toContain(
        "live OpenRouter connection or spending cap changed",
      );

      await provider(25);
      await refresh();
      const second = await requestReview();
      expect(second).not.toBe(first);
      await approve(second);
      await provider(25, "replacement-key");
      expect(await refused()).toContain(
        "live OpenRouter connection or spending cap changed",
      );

      await refresh();
      const third = await requestReview();
      expect(third).not.toBe(second);
      await approve(third);
      await writeFile(join(root, "key-version"), "replacement-with-same-id");
      expect(await refused()).toContain(
        "live OpenRouter connection or spending cap changed",
      );
      await refresh();
      const fourth = await requestReview();
      expect(fourth).not.toBe(third);
      await approve(fourth);
      await invoke();
      const launches = (await readFile(join(root, "launches.jsonl"), "utf8"))
        .trim()
        .split("\n")
        .map((line) => JSON.parse(line));
      expect(launches).toEqual([
        { args: ["--standalone"], cwd: workspace, model },
      ]);
      const probes = (await readFile(join(root, "probes.jsonl"), "utf8"))
        .trim()
        .split("\n")
        .map((line) => JSON.parse(line));
      expect(probes).toEqual([
        { remaining: 0, connection: "fixture-key", reset },
        { remaining: 0, connection: "fixture-key" },
        { remaining: 4, connection: "fixture-key" },
        { remaining: 30, connection: "fixture-key" },
        { remaining: 5, connection: "fixture-key" },
        { remaining: 25, connection: "fixture-key" },
        { remaining: 25, connection: "replacement-key" },
        { remaining: 25, connection: "replacement-key" },
        { remaining: 25, connection: "replacement-key" },
        { remaining: 25, connection: "replacement-key" },
        { remaining: 25, connection: "replacement-key" },
      ]);
    } finally {
      await sentinel.close();
      await rm(root, {
        recursive: true,
        force: true,
        maxRetries: 5,
        retryDelay: 200,
      });
    }
  },
  windows ? 120_000 : 60_000,
);
