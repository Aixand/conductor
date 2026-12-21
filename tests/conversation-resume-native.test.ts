import { execFile, spawn } from "node:child_process";
import { mkdtemp, readFile, realpath, rm } from "node:fs/promises";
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

it(
  "reviews an exact native attachment and refuses to replace a worker that stops before dispatch",
  async (context) => {
    if (
      !python ||
      !suite ||
      !codex ||
      !sentinelPython ||
      (windows && !process.env.CM_TEST_COMMAND_LAUNCHER)
    )
      return context.skip();
    const root = await mkdtemp(join(await realpath(tmpdir()), "cr-"));
    const sentinel = await startSentinel(root);
    const fixture = spawn(
      python,
      [
        fileURLToPath(
          new URL("./fixtures/turn-spend-owner.py", import.meta.url),
        ),
        root,
        suite,
        codex,
      ],
      { stdio: ["pipe", "pipe", "inherit"] },
    );
    const exited = new Promise<number | null>((resolve) =>
      fixture.once("close", resolve),
    );
    const lines = createInterface({ input: fixture.stdout });
    const mcp = new Client({ name: "resume-fixture", version: "1" });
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
          provider: "codex",
          environmentId,
          cwd: workspace,
          model: "fixture-model",
        });
        if (!started.conversationId)
          throw new Error("Native conversation startup was unconfirmed.");
        conversationId = started.conversationId;
        const ungoverned = vi.spyOn(owner, "control");
        try {
          expect(
            await startup.control({
              conversationId,
              operationId: "attach-without-policy",
              action: "resume",
              resumeMode: "attach",
            }),
          ).toMatchObject({ status: "completed", conversationId });
          expect(ungoverned).toHaveBeenCalledWith(
            conversationId,
            expect.any(String),
            {
              action: "resume",
              expectedResume: {
                fingerprint: expect.any(String),
                max_age_seconds: 60,
              },
            },
          );
        } finally {
          ungoverned.mockRestore();
        }
      } finally {
        startup.close();
      }
      const original = (await owner.inspect(conversationId)) as {
        session_ref: object;
      };
      const launches = join(native, "launches.jsonl");
      const originalLaunches = await readFile(launches, "utf8");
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
      const request = {
        conversationId,
        operationId: "reattach",
        resumeMode: "attach" as const,
      };
      const cli = (approvalId: string, input = request) => {
        const command = execute(
          process.execPath,
          [
            fileURLToPath(
              new URL(
                "../packages/orchestration/conversation/dist/cli.js",
                import.meta.url,
              ),
            ),
            "resume",
          ],
          {
            env: {
              ...env,
              CONDUCTOR_SENTINEL_APPROVAL_ID: approvalId,
              CONDUCTOR_SENTINEL_APPROVAL_OPERATION: request.operationId,
            },
          },
        );
        command.child.stdin?.end(JSON.stringify(input));
        return command;
      };
      await execute(sentinelPython, [
        "-c",
        `import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
draft = s.save_draft(dict(schema_version=1, id="resume-exact", operation="conversation.resume",
    scope=dict(type="project", id="fixture-project"), rules=[dict(id="verify-attachment",
    effect="REQUIRE_APPROVAL", independent_reviewer=True, reason="Review the exact live attachment.",
    when=dict(all=[dict(field="context.resume_mode", op="eq", value="attach"),
                   dict(field="context.quota_state", op="eq", value="not_required"),
                   dict(field="context.resume_evidence_fingerprint", op="exists")]))]), expected_generation=0)
s.publish("resume-exact", expected_generation=draft["draft_generation"])`,
        join(root, "sentinel.sqlite3"),
      ]);
      const review = async (approvalId: string) => {
        const result = await fetch(
          `${sentinel.url}/v1/approvals/${approvalId}/review`,
          {
            method: "POST",
            headers: {
              authorization: `Bearer ${sentinel.operator}`,
              "content-type": "application/json",
            },
            body: JSON.stringify({ resolution: "approved" }),
          },
        );
        expect(result.status).toBe(200);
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
      const pending = await mcp.callTool({
        name: "resume_conversation",
        arguments: request,
      });
      expect(pending).toMatchObject({
        isError: true,
        structuredContent: { code: "policy_approval_required" },
      });
      const approvalId = (pending.structuredContent as { approvalId: string })
        .approvalId;
      await review(approvalId);
      const accepted = JSON.parse((await cli(approvalId)).stdout);
      expect(accepted).toMatchObject({ status: "completed", conversationId });
      expect(await owner.inspect(conversationId)).toMatchObject({
        session_ref: original.session_ref,
      });

      const race = {
        ...request,
        action: "resume" as const,
        operationId: "race",
      };
      service = await ConversationService.open({
        owner,
        workspace,
        stateDirectory,
        policy: new SentinelPolicy({
          url: sentinel.url,
          token: sentinel.client,
          project: "fixture-project",
          actor: "fixture-actor",
        }),
      });
      const pendingRace = await service.control(race).catch((error) => error);
      expect(pendingRace).toMatchObject({ code: "policy_approval_required" });
      await review(pendingRace.decision.approval_id);
      const dispatch = owner.control.bind(owner);
      const guarded = vi
        .spyOn(owner, "control")
        .mockImplementationOnce(async (...args) => {
          expect(args[2]).toMatchObject({
            action: "resume",
            expectedResume: { max_age_seconds: 60 },
          });
          await execute(python, [
            "-c",
            `import asyncio, json, sys
from conversation_manager import StandaloneLauncher
ref = json.loads(sys.argv[2])["recovery"]["connection_ref"]["runtime_ref"]
asyncio.run(StandaloneLauncher(sys.argv[1]).terminate(ref, operation_id="stop-before-attach"))`,
            join(root, "orchestration", "conversations"),
            JSON.stringify(original.session_ref),
          ]);
          return dispatch(...args);
        });
      expect(
        await service.control(race, {
          recoverApproval: {
            approvalId: pendingRace.decision.approval_id,
            revalidate: true,
          },
        }),
      ).toMatchObject({
        status: "failed",
        error: { code: "quota_evidence_changed" },
      });
      expect(guarded).toHaveBeenCalledTimes(1);
      guarded.mockRestore();
      await expect(
        service.control({ ...race, operationId: "stopped" }),
      ).rejects.toMatchObject({ code: "resume_attachment_unavailable" });
      await expect(
        service.control({
          action: "resume",
          conversationId,
          operationId: request.operationId,
        }),
      ).rejects.toMatchObject({ code: "conflict" });
      expect(JSON.parse((await cli(approvalId)).stdout)).toEqual(accepted);
      expect(await readFile(launches, "utf8")).toBe(originalLaunches);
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
  windows ? 60_000 : 30_000,
);
