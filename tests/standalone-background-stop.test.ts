import { execFile, spawn } from "node:child_process";
import {
  mkdtemp,
  readFile,
  realpath,
  rename,
  rm,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { Client } from "@modelcontextprotocol/client";
import { StdioClientTransport } from "@modelcontextprotocol/client/stdio";
import { expect, it, vi } from "vitest";
import { SentinelPolicy } from "../packages/core/operations/dist/sentinel.js";
import { ManagerHost } from "../packages/integrations/manager-suite/dist/index.js";
import { ConversationService } from "../packages/orchestration/conversation/dist/index.js";
import { sentinelPython, startSentinel } from "./fixtures/sentinel.js";

const execute = promisify(execFile);
const python = process.env.CONDUCTOR_FIXTURE_PYTHON;
const suite = process.env.CONDUCTOR_SUITE_ROOT;
const codex = process.env.CONDUCTOR_MANAGED_CODEX_FIXTURE;
const windows = process.platform === "win32";

const opencode = process.env.CONDUCTOR_NATIVE_OPENCODE_BINARY;

const nativeCodex = process.env.CONDUCTOR_NATIVE_CODEX_BINARY;

it.for(["codex", "opencode", "native Codex"] as const)(
  "reviews a standalone %s process through MCP and replays the CLI receipt",
  async (scenario, context) => {
    const realCodex = scenario === "native Codex";
    const provider = realCodex ? "codex" : scenario;
    const executable = realCodex
      ? nativeCodex
      : provider === "codex"
        ? codex
        : opencode;
    if (
      !python ||
      !suite ||
      !sentinelPython ||
      !executable ||
      (scenario === "codex" && windows && !process.env.CM_TEST_COMMAND_LAUNCHER)
    )
      return context.skip();
    const root = await mkdtemp(join(await realpath(tmpdir()), "bs-"));
    const sentinel = await startSentinel(root);
    const fixture = spawn(
      python,
      [
        fileURLToPath(
          new URL(
            provider === "codex"
              ? "./fixtures/turn-spend-owner.py"
              : "./fixtures/opencode-background-owner.py",
            import.meta.url,
          ),
        ),
        root,
        suite,
        executable,
        ...(realCodex
          ? ["--native-codex-binary", "--background-terminal"]
          : []),
      ],
      { stdio: ["pipe", "pipe", "inherit"] },
    );
    const exited = new Promise<number | null>((resolve) =>
      fixture.once("close", resolve),
    );
    const lines = createInterface({ input: fixture.stdout });
    const mcp = new Client({ name: "stop-fixture", version: "1" });
    let service: ConversationService | undefined;
    try {
      const first = await lines[Symbol.asyncIterator]().next();
      if (first.done) throw new Error("Native owner stopped during startup.");
      const { descriptor, environmentId, native, workspace } = JSON.parse(
        first.value,
      );
      const owner = await ManagerHost.connect(descriptor);
      const stateDirectory = join(root, "state");
      const startup = await ConversationService.open({
        owner,
        workspace,
        stateDirectory,
      });
      let conversationId: string;
      try {
        const started = await startup.start({
          operationId: "start",
          provider,
          environmentId,
          cwd: workspace,
          ...(provider === "codex" && {
            model: realCodex ? "gpt-5.4" : "fixture-model",
          }),
        });
        if (!started.conversationId)
          throw new Error(
            `Native startup failed with ${JSON.stringify(started.error)}`,
          );
        conversationId = started.conversationId;
      } finally {
        startup.close();
      }
      const {
        CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS: _quotaAge,
        ...baseEnv
      } = process.env;
      const env = {
        ...baseEnv,
        CONDUCTOR_MANAGER_DESCRIPTOR: descriptor,
        CONDUCTOR_WORKSPACE: workspace,
        CONDUCTOR_STATE_DIR: stateDirectory,
        CONDUCTOR_AUTHORITY: "standalone",
        CONDUCTOR_CONNECT_FD: "",
        CONDUCTOR_SENTINEL_URL: sentinel.url,
        CONDUCTOR_SENTINEL_MODE: "enforce",
        CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
        CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
        CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
      };
      await execute(sentinelPython, [
        "-c",
        `import json, sys
from importlib.resources import files
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
policy = json.loads(files("sentinel").joinpath("examples/manager-background-stop.json").read_text())
policy["scope"]["id"] = "fixture-project"
draft = s.save_draft(policy)
s.publish(policy["id"], expected_generation=draft["draft_generation"])`,
        join(root, "sentinel.sqlite3"),
      ]);
      const replace = async (item: string) => {
        const path = join(native, "background-fixture.json");
        await writeFile(`${path}.tmp`, JSON.stringify({ item }));
        await rename(`${path}.tmp`, path);
      };
      let processId: string;
      if (realCodex) {
        const sent = await owner.send({
          conversationId,
          operationId: "start-terminal",
          text: "Start a disposable background terminal.",
        });
        const turnId = (sent.result as { result?: { turn_id?: string } })
          ?.result?.turn_id;
        if (!turnId) throw new Error("Missing terminal turn ID");
        if (windows) {
          // The disposable Windows profile requests native consent before
          // starting PowerShell. Only accept this specific sleeper once.
          const state = await vi.waitFor(
            async () => {
              const current = (await owner.inspect(conversationId)) as {
                requests: { request_id: string }[];
              };
              expect(current.requests).toHaveLength(1);
              return current;
            },
            { timeout: 15000 },
          );
          const shell = join(
            process.env.SystemRoot as string,
            "System32",
            "WindowsPowerShell",
            "v1.0",
            "powershell.exe",
          ).replaceAll("\\", "\\\\");
          expect(state.requests[0]).toMatchObject({
            turn_id: turnId,
            state: "pending",
            kind: "permission",
            native: {
              method: "item/commandExecution/requestApproval",
              params: {
                cwd: workspace,
                environmentId: "local",
                kind: "command",
                command: `"${shell}" -Command 'Start-Sleep -Seconds 90'`,
                commandActions: [{ command: "Start-Sleep -Seconds 90" }],
                availableDecisions: expect.arrayContaining(["accept"]),
              },
            },
          });
          await owner.control(conversationId, "allow-sleeper", {
            action: "answer",
            requestId: state.requests[0].request_id,
            response: { native_result: { decision: "accept" } },
          });
        }
        const turn = await vi.waitFor(
          () => owner.result(conversationId, turnId),
          { timeout: 15000 },
        );
        expect(turn).toMatchObject({ status: "completed" });
        const inventory = (await owner.inspectBackground(conversationId)) as {
          processes: { id: string }[];
        };
        expect(inventory.processes).toEqual([
          expect.objectContaining({
            command: expect.stringMatching(/sleep(?: -Seconds)? 90/iu),
            canStop: true,
          }),
        ]);
        processId = inventory.processes[0].id;
      } else if (provider === "codex") {
        await replace("first");
        processId = "process-1";
      } else {
        processId = await readFile(join(root, "terminal"), "utf8");
      }
      const tool = "stop_conversation_background_process";
      const request = {
        conversationId,
        processId,
        operationId: "stop-once",
      };
      const cli = (approvalId: string) => {
        const command = execute(
          process.execPath,
          [
            fileURLToPath(
              new URL(
                "../packages/orchestration/conversation/dist/cli.js",
                import.meta.url,
              ),
            ),
            "background-stop",
          ],
          {
            env: {
              ...env,
              CONDUCTOR_SENTINEL_APPROVAL_ID: approvalId,
              CONDUCTOR_SENTINEL_APPROVAL_OPERATION: request.operationId,
            },
          },
        );
        command.child.stdin?.end(JSON.stringify(request));
        return command;
      };
      const review = async (id: string) => {
        const url = `${sentinel.url}/v1/approvals/${id}`;
        const headers = {
          authorization: `Bearer ${sentinel.operator}`,
          "content-type": "application/json",
        };
        const saved = await (await fetch(url, { headers })).json();
        expect(saved.request).toMatchObject({
          resource_id: conversationId,
          operation: "conversation.background_stop",
          context: {
            source: "manager_sdk",
            tool,
            process_id: processId,
            provider,
            environment_id: environmentId,
            process_revision: expect.stringMatching(/^sha256:[a-f0-9]{64}$/u),
            quota_state: "not_required",
          },
        });
        expect(JSON.stringify(saved)).not.toContain("private-command");
        expect(JSON.stringify(saved)).not.toMatch(/sleep(?: -Seconds)? 90/iu);
        expect(JSON.stringify(saved)).not.toContain(workspace);
        const result = await fetch(`${url}/review`, {
          method: "POST",
          headers,
          body: JSON.stringify({ resolution: "approved" }),
        });
        expect(result.status).toBe(200);
        return saved.request.context.process_revision;
      };
      await mcp.connect(
        new StdioClientTransport({
          command: process.execPath,
          args: [
            fileURLToPath(
              new URL("../packages/mcps/dist/index.js", import.meta.url),
            ),
          ],
          env,
        }),
      );
      const pending = async (operationId: string) => {
        const result = await mcp.callTool({
          name: tool,
          arguments: { ...request, operationId },
        });
        expect(result).toMatchObject({
          isError: true,
          structuredContent: { code: "policy_approval_required" },
        });
        return (result.structuredContent as { approvalId: string }).approvalId;
      };
      if (scenario !== "codex") {
        const approved = await pending(request.operationId);
        const revision = await review(approved);
        expect(
          await owner.inspectBackgroundStopTarget(conversationId, processId),
        ).toMatchObject({ process_revision: revision });
        const result = JSON.parse((await cli(approved)).stdout);
        expect(result).toMatchObject({ status: "completed", conversationId });
        expect(JSON.parse((await cli(approved)).stdout)).toEqual(result);
        await expect(
          owner.inspectBackgroundStopTarget(conversationId, processId),
        ).rejects.toMatchObject({ code: "conflict" });
        expect(
          await mcp.callTool({ name: tool, arguments: request }),
        ).toMatchObject({ structuredContent: result });
        return;
      }
      const stops = join(native, "background-stops");
      const firstReview = await pending(request.operationId);
      const original = await review(firstReview);
      await replace("second");
      await expect(cli(firstReview)).rejects.toMatchObject({
        stderr: expect.stringMatching(
          /policy_denied|policy_approval_required/u,
        ),
      });
      await expect(readFile(stops)).rejects.toMatchObject({ code: "ENOENT" });

      const raceId = await pending("race");
      const second = await review(raceId);
      expect(second).not.toEqual(original);
      service = await ConversationService.open({
        owner,
        workspace,
        stateDirectory,
        policy: new SentinelPolicy({
          url: sentinel.url,
          token: sentinel.client,
          project: "fixture-project",
          actor: "fixture-actor",
          approval: { operationKey: "race", approvalId: raceId },
        }),
      });
      const dispatch = owner.stopBackgroundProcess.bind(owner);
      const guarded = vi
        .spyOn(owner, "stopBackgroundProcess")
        .mockImplementationOnce(async (...args) => {
          expect(args[3].process_revision).toBe(second);
          await replace("third");
          return dispatch(...args);
        });
      await expect(
        service.stopBackgroundProcess({ ...request, operationId: "race" }),
      ).resolves.toMatchObject({
        status: "failed",
        error: { code: "conflict" },
      });
      expect(guarded).toHaveBeenCalledOnce();
      guarded.mockRestore();
      await expect(readFile(stops)).rejects.toMatchObject({ code: "ENOENT" });
      const approved = await pending(request.operationId);
      expect(await review(approved)).not.toEqual(second);
      const result = JSON.parse((await cli(approved)).stdout);
      expect(result).toMatchObject({ status: "completed", conversationId });
      expect(JSON.parse((await cli(approved)).stdout)).toEqual(result);
      expect(
        await mcp.callTool({ name: tool, arguments: request }),
      ).toMatchObject({ structuredContent: result });
      expect((await readFile(stops, "utf8")).trim().split(/\r?\n/u)).toEqual([
        "third",
      ]);
    } finally {
      service?.close();
      await mcp.close();
      lines.close();
      fixture.stdin.end();
      const code = await exited;
      await sentinel.close();
      await rm(root, { recursive: true, force: true });
      expect(code).toBe(0);
    }
  },
  windows ? 120_000 : 45_000,
);
