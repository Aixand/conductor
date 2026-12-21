import { execFile, spawn } from "node:child_process";
import { mkdtemp, readFile, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { expect, it } from "vitest";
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
  "confirms a reviewed standalone Codex close after a delayed unload and Conductor restart",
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
      } finally {
        startup.close();
      }
      await execute(sentinelPython, [
        "-c",
        `import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
draft = s.save_draft(dict(schema_version=1, id="close-idle", operation="conversation.close",
    scope=dict(type="project", id="fixture-project"), rules=[dict(id="verify-close",
    effect="REQUIRE_APPROVAL", independent_reviewer=True, reason="Review the idle conversation.",
    when=dict(field="actor_id", op="eq", value="fixture-actor"))]), expected_generation=0)
s.publish("close-idle", expected_generation=draft["draft_generation"])`,
        join(root, "sentinel.sqlite3"),
      ]);
      const open = () =>
        ConversationService.open({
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
      service = await open();
      const request = {
        action: "close" as const,
        conversationId,
        operationId: "close-idle",
      };
      const pending = await service.control(request).catch((error) => error);
      expect(pending).toMatchObject({ code: "policy_approval_required" });
      const approvalId = pending.decision.approval_id;
      const events = join(native, "unsubscribed.jsonl");
      await expect(readFile(events)).rejects.toMatchObject({ code: "ENOENT" });
      const review = await fetch(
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
      expect(review.status).toBe(200);
      const hold = join(native, "hold-unload");
      await writeFile(hold, "");
      try {
        const started = await service.control(request, {
          recoverApproval: { approvalId, revalidate: true },
        });
        expect(started).toMatchObject({ status: "accepted", conversationId });
        service.close();
        service = await open();
        expect(await service.inspectOperation(request.operationId)).toEqual(
          started,
        );
        const waiting = await service.waitOperation(request.operationId, 100);
        expect(waiting.timedOut).toBe(true);
        // A short deadline can expire before even the first owner read returns.
        if (waiting.observation !== null)
          expect(waiting.observation).toEqual(started);
        expect(await service.inspectOperation(request.operationId)).toEqual(
          started,
        );
      } finally {
        await rm(hold, { force: true });
      }
      const settled = await service.waitOperation(request.operationId, 5000);
      expect(settled).toMatchObject({
        timedOut: false,
        observation: { status: "completed", conversationId },
      });
      expect(await service.control(request)).toEqual(settled.observation);
      expect((await readFile(events, "utf8")).trim().split("\n")).toHaveLength(
        1,
      );
    } finally {
      service?.close();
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
