import { execFile, spawn } from "node:child_process";
import { createHash } from "node:crypto";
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
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { expect, test } from "vitest";
import { sentinelPython, startSentinel } from "./fixtures/sentinel.js";

const python = process.env.CONDUCTOR_FIXTURE_PYTHON;
const carrierPython = process.env.CONDUCTOR_CARRIER_FIXTURE_PYTHON ?? python;
const suite = process.env.CONDUCTOR_SUITE_ROOT;
const windows = process.platform === "win32";
const launcher = process.env.CM_TEST_COMMAND_LAUNCHER;
const nativeUc = process.env.CONDUCTOR_NATIVE_TASK_TEST_UC;
const run = promisify(execFile);
const cli = fileURLToPath(
  new URL(
    "../packages/orchestration/conversation/dist/cli.js",
    import.meta.url,
  ),
);
const fixture = (name: string) =>
  fileURLToPath(new URL(`./fixtures/${name}.py`, import.meta.url));

test
  .skipIf(
    !python ||
      !carrierPython ||
      !suite ||
      !sentinelPython ||
      (windows && !launcher),
  )
  .each([false, true])(
  "binds reviewed OpenRouter spending caps to a Suite terminal task through Carrier settlement (lost reply %s)",
  async (loseReply) => {
    if (!python || !carrierPython || !suite || !sentinelPython)
      throw new Error("Configure the Suite, Carrier, and Sentinel fixtures.");
    const root = await mkdtemp(join(await realpath(tmpdir()), "or-task-"));
    const workspace = join(root, "workspace");
    await mkdir(workspace);
    const runtimeEnvironment = {
      ...process.env,
      UNDERCURRENT_HOME: join(root, "runtime"),
    };
    const sentinel = await startSentinel(root);
    const carrier = spawn(
      carrierPython,
      [fixture("carrier-incident-host"), root],
      {
        env: {
          ...process.env,
          ...(process.env.CONDUCTOR_CARRIER_FIXTURE_SOURCE
            ? { PYTHONPATH: process.env.CONDUCTOR_CARRIER_FIXTURE_SOURCE }
            : {}),
        },
        stdio: ["pipe", "pipe", "inherit"],
      },
    );
    const closed = new Promise((resolve, reject) => {
      carrier.once("close", resolve);
      carrier.once("error", reject);
    });
    const lines = createInterface({ input: carrier.stdout });
    try {
      const initial = await lines[Symbol.asyncIterator]().next();
      if (initial.done) throw new Error("Carrier did not start.");
      if (nativeUc)
        await run(nativeUc, ["daemon", "start"], { env: runtimeEnvironment });
      await run(python, [fixture("opencode-spending-cap"), "initialize", root]);
      await run(sentinelPython, [
        "-c",
        `from importlib.resources import files
import json, sys
from sentinel import Sentinel
sentinel = Sentinel(sys.argv[1])
available = dict(all=[dict(field="context.execution_mode", op="eq", value="terminal"),
    dict(field="context.quota_spending_cap_source", op="eq", value="openrouter_current_key"),
    dict(field="context.quota_spending_cap.state", op="eq", value="available"),
    dict(field="context.quota_spending_cap.remaining.usd", op="gte", value=10)])
rules = [dict(id="need-cap", effect="DENY", reason="Require a verified paid terminal cap", when={"not": available}),
    dict(id="funded-terminal", effect="ALLOW", reason="Sufficient paid terminal cap", when=available)]
draft = sentinel.save_draft(dict(schema_version=1, id="terminal-task-spend", operation="delegation.assign",
    scope=dict(type="project", id="fixture-project"), rules=rules))
sentinel.publish("terminal-task-spend", expected_generation=draft["draft_generation"])
base = dict(schema_version=1, id="native-launch-headroom", scope={"type":"instance"},
    operation="conversation.native_start", rules=rules)
draft = sentinel.save_draft(base, expected_generation=1)
sentinel.publish(base["id"], expected_generation=draft["draft_generation"])
for operation in ("delegation.assign", "conversation.native_start"):
    doc = json.loads(files("sentinel").joinpath("examples", "delegation-parent-target.json").read_text())
    doc.update(operation=operation, id="parent-" + operation.split(".")[0])
    doc["scope"]["id"] = "fixture-project"
    draft = sentinel.save_draft(doc)
    sentinel.publish(doc["id"], expected_generation=draft["draft_generation"])
for name in ("native-launch-review", "native-terminal-task-review"):
    doc = json.loads(files("sentinel").joinpath("examples", name + ".json").read_text())
    doc["scope"]["id"] = "fixture-project"
    draft = sentinel.save_draft(doc)
    sentinel.publish(name, expected_generation=draft["draft_generation"])`,
        join(root, "sentinel.sqlite3"),
      ]);
      const model = "openrouter/openai/fixture";
      const provider = (remaining: number) =>
        writeFile(
          join(root, "provider.json"),
          JSON.stringify({ remaining, connection: "fixture-key" }),
        );
      const refresh = () =>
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
      const invoke = async (request: object) => {
        const processCall = run(
          python,
          [fixture("openrouter-terminal-delegation"), root, suite],
          {
            env: {
              ...process.env,
              CARRIER_URL: initial.value,
              CARRIER_DATABASE: join(root, "carrier.sqlite3"),
              SUITE_CONDUCTOR_CLI: cli,
              SUITE_CONDUCTOR_NODE: process.execPath,
              CONDUCTOR_WORKSPACE: workspace,
              CONDUCTOR_STATE_DIR: join(root, "conductor"),
              CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS: "300",
              CONDUCTOR_SENTINEL_MODE: "enforce",
              CONDUCTOR_SENTINEL_NATIVE_LAUNCH_SETTINGS: "1",
              CONDUCTOR_SENTINEL_URL: sentinel.url,
              CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
              CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
              CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
            },
          },
        );
        processCall.child.stdin?.end(JSON.stringify(request));
        return JSON.parse((await processCall).stdout);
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
      const noLaunch = async () => {
        await expect(
          readFile(join(root, "launches.jsonl")),
        ).rejects.toMatchObject({ code: "ENOENT" });
      };
      const reviewedArguments = new Map<string, string>();
      const review = async (request: {
        operationId: string;
        instruction: string;
        direct?: boolean;
        classified?: boolean;
        approval?: unknown;
      }) => {
        const result = await invoke(request);
        expect(result).toMatchObject({
          error: {
            code: "policy_approval_required",
            recovery: {
              sentinel: {
                approval: {
                  id: expect.any(String),
                  intent: expect.any(String),
                },
              },
            },
          },
        });
        await noLaunch();
        const approval = result.error.recovery.sentinel.approval;
        const response = await fetch(
          `${sentinel.url}/v1/approvals/${approval.id}`,
          {
            headers: { authorization: `Bearer ${sentinel.operator}` },
          },
        );
        expect(response.status).toBe(200);
        const record = await response.json();
        const digest = expect.stringMatching(/^[0-9a-f]{64}$/);
        expect(record.request.operation).toBe(
          request.direct ? "conversation.native_start" : "delegation.assign",
        );
        const directory = createHash("sha256")
          .update(JSON.stringify(workspace))
          .digest("hex");
        expect(record.request.context).toEqual({
          ...(request.classified && {
            conversation_data: {
              classification: "internal",
              runtime: "local",
              sources: { parent: directory, predecessor: null },
              destination_digest: digest,
            },
            environment_id: expect.any(String),
            working_directory: directory,
          }),
          source: "suite_chat_tool",
          owner_route: expect.stringMatching(/^suite-embedded:[0-9a-f]{64}$/),
          parent_conversation_id: expect.stringMatching(/^[0-9a-f-]{36}$/),
          parent_target: {
            verified: true,
            same_provider: true,
            same_environment: true,
            within_directory: true,
          },
          permission_mode: "full-access",
          execution_mode: "terminal",
          provider: "opencode",
          quota_scope: "provider-connection",
          quota_service_id: "openrouter",
          quota_spending_cap_source: "openrouter_current_key",
          quota_evidence_fingerprint: digest,
          quota_spending_cap: {
            state: "available",
            remaining: { usd: expect.any(Number) },
          },
          native_arguments_digest: digest,
          native_environment_digest: digest,
          native_launch_digest: digest,
        });
        expect(record.request.parameters.native_launch_digest).toBe(
          record.request.context.native_launch_digest,
        );
        expect(JSON.stringify(record)).not.toContain(request.instruction);
        expect(JSON.stringify(record)).not.toContain("submit.json");
        expect(JSON.stringify(record)).not.toMatch(
          /native-openrouter:|fixture-key|replacement-with-same-id/u,
        );
        expect(JSON.stringify(record)).not.toContain("private-parent-session");
        expect(record.request.context).not.toHaveProperty(
          "suite_delegation_access",
        );
        reviewedArguments.set(
          approval.id,
          record.request.context.native_arguments_digest,
        );
        return approval;
      };

      const refused = {
        operationId: "review-paid-task",
        instruction:
          "Summarize the fixture. Include the literal text --session=example.",
      };
      await provider(4);
      await refresh();
      expect(await invoke(refused)).toMatchObject({
        error: { code: "policy_denied" },
      });
      await provider(25);
      await refresh();
      for (const direct of [false, true]) {
        for (const parent of ["missing", "provider", "environment"]) {
          const operationId = `parent-${parent}-${direct}`;
          expect(
            await invoke({ ...refused, direct, parent, operationId }),
          ).toMatchObject({
            error: { code: "policy_denied" },
          });
          await noLaunch();
        }
      }
      const approval = await review(refused);
      await approve(approval.id);
      const different = await review({
        ...refused,
        instruction: "A different instruction",
        approval,
      });
      expect(different.id).not.toBe(approval.id);
      expect(reviewedArguments.get(different.id)).not.toBe(
        reviewedArguments.get(approval.id),
      );
      await provider(5);
      const failed = await invoke({ ...refused, approval });
      expect(failed, JSON.stringify(failed)).toMatchObject({
        operation: {
          status: "failed",
          error: { code: "quota_evidence_changed" },
        },
      });
      await noLaunch();

      await provider(28);
      await refresh();
      const rotated = { ...refused, operationId: "reviewed-before-key-change" };
      const previous = await review(rotated);
      await approve(previous.id);
      await writeFile(join(root, "key-version"), "replacement-with-same-id");
      expect(await invoke({ ...rotated, approval: previous })).toMatchObject({
        operation: {
          status: "failed",
          error: { code: "quota_evidence_changed" },
        },
      });
      await noLaunch();
      await refresh();
      const rerouted = { ...refused, operationId: "model-route-override" };
      const beforeOverride = await review(rerouted);
      await approve(beforeOverride.id);
      await writeFile(join(root, "unreviewed-model"), "custom endpoint");
      expect(
        await invoke({ ...rerouted, approval: beforeOverride }),
      ).toMatchObject({
        operation: {
          status: "failed",
          error: { code: "quota_evidence_changed" },
        },
      });
      await noLaunch();
      await rm(join(root, "unreviewed-model"));
      await refresh();
      for (const direct of [false, true]) {
        const request = {
          ...refused,
          direct,
          operationId: direct ? "native-drift" : "task-drift",
        };
        const pending = await review(request);
        await approve(pending.id);
        const blocked = await invoke({
          ...request,
          approval: pending,
          drift: true,
        });
        expect(blocked, JSON.stringify(blocked)).toMatchObject({
          operation: {
            status: "failed",
            error: { code: "launch_settings_changed" },
          },
        });
        await noLaunch();
      }
      const limit = (count: number) =>
        run(sentinelPython, [
          "-c",
          `from sentinel import Sentinel
import sys
Sentinel(sys.argv[1]).set_delegation_provider_starts("fixture-project",
    window_seconds=600, max_starts=int(sys.argv[2]), reason="Share verified OpenRouter terminal capacity.")`,
          join(root, "sentinel.sqlite3"),
          String(count),
        ]);
      await limit(1);
      const switched = { ...refused, operationId: "changed-at-worker-handoff" };
      const preflight = await review(switched);
      await approve(preflight.id);
      const declined = await invoke({
        ...switched,
        approval: preflight,
        switchAtHandoff: true,
      });
      expect(declined, JSON.stringify(declined)).toMatchObject({
        operation: {
          status: "failed",
          error: { code: "quota_evidence_changed" },
        },
      });
      await noLaunch();
      await writeFile(join(root, "key-version"), "replacement-with-same-id");
      await limit(0);
      const native = {
        ...refused,
        direct: true,
        operationId: "approved-direct",
        classified: true,
      };
      const directApproval = await review(native);
      await approve(directApproval.id);
      const task = {
        ...refused,
        classified: true,
        operationId: "approved-current-cap",
      };
      const current = await review(task);
      await approve(current.id);
      const held = await invoke({ ...task, approval: current });
      expect(held, JSON.stringify(held)).toMatchObject({
        error: { code: "provider_start_waiting" },
      });
      await noLaunch();
      await limit(1);
      const revoked = await invoke({
        ...task,
        approval: current,
        revoked: true,
      });
      expect(revoked, JSON.stringify(revoked)).toMatchObject({
        error: { code: "data_classification_denied" },
      });
      await noLaunch();
      // Each invoke starts a new Suite owner. Recover from Manager's journal
      // after the first owner lost its reply, even when the worker has exited.
      const submitStart = async (request: object) => {
        if (!loseReply) return invoke(request);
        const lost = await invoke({ ...request, loseSpawnReply: true });
        expect(lost, JSON.stringify(lost)).toMatchObject({
          operation: { status: "uncertain" },
          acceptedRunId: expect.stringMatching(/^[a-f0-9]{32}$/),
        });
        const recovered = await invoke(request);
        expect(
          recovered.operation?.result?.execution_id?.replaceAll("-", ""),
          JSON.stringify(recovered),
        ).toBe(lost.acceptedRunId);
        return recovered;
      };
      const accepted = await submitStart({ ...task, approval: current });
      expect(accepted, JSON.stringify(accepted)).toMatchObject({
        operation: {
          status: "completed",
          result: {
            mode: "terminal",
            task_id: expect.any(String),
            execution_id: expect.any(String),
          },
        },
      });
      expect(await invoke({ ...task, approval: current })).toEqual(accepted);
      const readLaunches = async () =>
        (await readFile(join(root, "launches.jsonl"), "utf8"))
          .trim()
          .split("\n")
          .map((line) => JSON.parse(line));
      await expect
        .poll(async () => (await readLaunches().catch(() => [])).length, {
          timeout: 10000,
        })
        .toBe(1);
      expect(await readLaunches()).toEqual([
        {
          cwd: workspace,
          model: null,
          args: [
            "run",
            "--standalone",
            "--model",
            model,
            "--",
            expect.stringContaining(task.instruction),
          ],
        },
      ]);
      const result = await invoke({
        reportTask: accepted.operation.result.task_id,
      });
      expect(result).toMatchObject({
        published: { status: "published" },
        task: {
          status: "completed",
          carrier_receipt: { acknowledged: true },
        },
      });
      const start = { ...native, approval: directApproval };
      const occupied = await invoke(start);
      expect(occupied, JSON.stringify(occupied)).toMatchObject({
        error: { code: "provider_start_waiting" },
      });
      expect(await readLaunches()).toHaveLength(1);
      await limit(2);
      const launched = await submitStart(start);
      expect(launched, JSON.stringify(launched)).toMatchObject({
        operation: { status: "completed" },
      });
      expect(await invoke(start)).toEqual(launched);
      await expect
        .poll(async () => (await readLaunches()).length, { timeout: 10000 })
        .toBe(2);
      expect((await readLaunches())[1]).toEqual({
        cwd: workspace,
        model: null,
        args: [
          "run",
          "--standalone",
          "--model",
          model,
          "--",
          native.instruction,
        ],
      });
      // A captured terminal cannot satisfy a managed report-only assignment.
      await run(sentinelPython, [
        "-c",
        `import json, sys
from importlib.resources import files
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
policy = json.loads(files("sentinel").joinpath("examples", "opencode-worker-tools.json").read_text())
policy["scope"]["id"] = "fixture-project"
draft = s.save_draft(policy)
s.publish(policy["id"], expected_generation=draft["draft_generation"])`,
        join(root, "sentinel.sqlite3"),
      ]);
      await expect(
        invoke({ ...task, operationId: "managed-workers-only" }),
      ).resolves.toMatchObject({ error: { code: "policy_denied" } });
      expect(await readLaunches()).toHaveLength(2);
    } finally {
      lines.close();
      carrier.stdin.end();
      await closed;
      await sentinel.close();
      if (nativeUc) {
        await run(nativeUc, ["daemon", "stop"], {
          env: runtimeEnvironment,
        }).catch((error: unknown) => {
          const output = error as { stdout?: string; stderr?: string };
          if (
            !`${output.stdout ?? ""}\n${output.stderr ?? ""}`.includes(
              "configured daemon is not running",
            )
          )
            throw error;
        });
      }
      await rm(root, {
        recursive: true,
        force: true,
        maxRetries: 5,
        retryDelay: 200,
      });
    }
  },
  windows ? 300_000 : 120_000,
);
