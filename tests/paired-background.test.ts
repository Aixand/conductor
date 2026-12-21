import { execFile, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdtemp, readFile, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { expect, it } from "vitest";
import { sentinelPython, startSentinel } from "./fixtures/sentinel.js";

const execute = promisify(execFile);
const path = (name: string) => fileURLToPath(new URL(name, import.meta.url));
it("reviews paired background views and stops and recovers a lost companion reply", async (context) => {
  const python = process.env.CONDUCTOR_FIXTURE_PYTHON;
  const suite = process.env.CONDUCTOR_SUITE_ROOT;
  const provider = process.env.CONDUCTOR_MANAGED_CODEX_FIXTURE;
  if (
    !python ||
    !suite ||
    !provider ||
    !sentinelPython ||
    (process.platform === "win32" && !process.env.CM_TEST_COMMAND_LAUNCHER)
  )
    return context.skip();
  const root = await mkdtemp(join(await realpath(tmpdir()), "pb-"));
  const sentinel = await startSentinel(root);
  const fixture = spawn(
    python,
    [path("./fixtures/turn-spend-owner.py"), root, suite, provider],
    { stdio: ["pipe", "pipe", "inherit"] },
  );
  const exited = new Promise((resolve) => fixture.once("close", resolve));
  const lines = createInterface({ input: fixture.stdout });
  const chatId = randomUUID();
  const chat = async (
    op: string,
    args: object = {},
    changed = false,
    drop = false,
  ) => {
    const { stdout } = await execute(
      python,
      [
        path("./fixtures/suite-embedded-chat-owner.py"),
        root,
        suite,
        op,
        JSON.stringify(args),
      ],
      {
        env: {
          ...process.env,
          SUITE_CONDUCTOR_CHAT_ROUTE: "1",
          SUITE_CONDUCTOR_PAIRED_CHAT_ROUTE: "1",
          CONDUCTOR_SENTINEL_CONVERSATION_ACCESS: "1",
          CONDUCTOR_FIXTURE_QUEUE_SWEEPS: "manual",
          SUITE_CONDUCTOR_NODE: process.execPath,
          SUITE_CONDUCTOR_CLI: path(
            "../packages/orchestration/conversation/dist/cli.js",
          ),
          CONDUCTOR_STATE_DIR: join(root, "conductor"),
          CONDUCTOR_SENTINEL_URL: sentinel.url,
          CONDUCTOR_SENTINEL_MODE: "enforce",
          CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
          CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
          CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
          CONDUCTOR_FIXTURE_DROP_CHAT_COMPANION_REPLY: drop ? "1" : "0",
          CONDUCTOR_FIXTURE_CHANGED_BACKGROUND: changed ? "1" : "0",
        },
      },
    );
    return JSON.parse(stdout);
  };
  try {
    const first = await lines[Symbol.asyncIterator]().next();
    if (first.done) throw new Error("Fixture startup failed");
    const { workspace, native } = JSON.parse(first.value);
    await execute(sentinelPython, [
      "-c",
      `import json,sys
from importlib.resources import files
from sentinel import Sentinel
s=Sentinel(sys.argv[1])
startup=s.get_policy("conversation-quota")
draft=s.save_draft(dict(schema_version=1,id="conversation-quota",operation="conversation.start",
    scope=dict(type="project",id="fixture-project"),rules=[dict(id="paired",effect="ALLOW",
    reason="Admit the paired fixture Chat.",when=dict(field="context.source",op="eq",value="suite_chat_paired"))]),
    expected_generation=startup["draft_generation"])
s.publish("conversation-quota",expected_generation=draft["draft_generation"])
for name in ("inventory", "agent", "process", "stop"):
    policy=json.loads(files("sentinel").joinpath(f"examples/suite-background-{name}.json").read_text())
    policy["scope"]["id"]="fixture-project"
    draft=s.save_draft(policy)
    s.publish(policy["id"],expected_generation=draft["draft_generation"])`,
      join(root, "sentinel.sqlite3"),
    ]);
    const created = await chat("paired-create", {
      key: chatId,
      mode: "chat",
      remoteProfile: "work",
      model: "fixture-model",
      cwd: workspace,
      permissionMode: "read-only",
    });
    expect(created).toMatchObject({ response: { sessionConfirmed: true } });
    const change = async (output: string) =>
      writeFile(
        join(native, "background-fixture.json"),
        JSON.stringify({
          root: created.nativeSessionId,
          reply: "private-reply",
          output,
        }),
      );
    await change("private-output");
    let device: string | undefined;
    const approve = async (op: string, args: object, action: string) => {
      const blocked = await chat(op, { chatId, ...args });
      expect(blocked).toMatchObject({
        error: { code: "policy_approval_required" },
      });
      expect(JSON.stringify(blocked)).not.toContain("private-");
      const id = /Approval ID ([a-f0-9-]+)/u.exec(blocked.error.message)?.[1];
      expect(id).toBeTruthy();
      const url = `${sentinel.url}/v1/approvals/${id}`;
      const headers = {
        authorization: `Bearer ${sentinel.operator}`,
        "content-type": "application/json",
      };
      const saved = await (await fetch(url, { headers })).json();
      expect(saved.request).toMatchObject({
        resource_id: chatId,
        operation: `conversation.${action}`,
        context: {
          source: "suite_chat_paired",
          ...(action === "background_stop"
            ? {
                process_id: "process-1",
                process_revision: expect.stringMatching(
                  /^sha256:[a-f0-9]{64}$/u,
                ),
              }
            : {
                relationship: "self",
                response_mac: expect.stringMatching(/^[a-f0-9]{64}$/u),
                read_phase: "release",
              }),
          device_id: device ?? expect.any(String),
          device_instance_id: expect.any(String),
          parent_conversation_id: chatId,
        },
      });
      device = saved.request.context.device_id;
      expect(JSON.stringify(saved)).not.toContain("private-");
      expect(JSON.stringify(saved)).not.toContain(workspace);
      expect(
        (
          await fetch(`${url}/review`, {
            headers,
            method: "POST",
            body: JSON.stringify({ resolution: "approved" }),
          })
        ).status,
      ).toBe(200);
      return id;
    };
    await approve("chat-background", {}, "inspect_background");
    expect(await chat("chat-background", { chatId })).toMatchObject({
      view: {
        agents: [{ id: "child" }],
        processes: [{ id: "process-1", canStop: true }],
      },
    });
    const agent = { agentId: "child" };
    await approve("chat-background-agent", agent, "read_background_agent");
    expect(
      JSON.stringify(await chat("chat-background-agent", { chatId, ...agent })),
    ).toContain("private-reply");
    expect(
      await chat("chat-background-agent", { chatId, agentId: "foreign" }),
    ).toMatchObject({ error: { code: "unavailable" } });
    const processTarget = { processId: "process-1" };
    const old = await approve(
      "chat-background-process",
      processTarget,
      "read_background_process",
    );
    await change("private-replacement");
    expect(
      await approve(
        "chat-background-process",
        processTarget,
        "read_background_process",
      ),
    ).not.toBe(old);
    expect(
      await chat("chat-background-process", { chatId, ...processTarget }, true),
    ).toMatchObject({ error: { code: "conflict" } });
    expect(
      await chat("chat-background-process", { chatId, ...processTarget }),
    ).toMatchObject({ view: { text: "private-replacement" } });
    const stops = join(native, "background-stops");
    const stop = "chat-background-stop";
    const race = { ...processTarget, key: randomUUID() };
    await approve(stop, race, "background_stop");
    expect(await chat(stop, { chatId, ...race }, true)).toMatchObject({
      error: { code: "conflict" },
    });
    await expect(readFile(stops)).rejects.toMatchObject({ code: "ENOENT" });
    const fresh = { ...processTarget, key: randomUUID() };
    const firstStop = await approve(stop, fresh, "background_stop");
    await change("private-output");
    expect(await approve(stop, fresh, "background_stop")).not.toBe(firstStop);
    await expect(readFile(stops)).rejects.toMatchObject({ code: "ENOENT" });
    const lost = await chat(stop, { chatId, ...fresh }, false, true);
    expect(lost).toMatchObject({ error: { uncertain: true } });
    for (let i = 0; i < 2; i++) {
      expect(await chat(stop, { chatId, ...fresh })).toEqual({
        view: { terminated: true },
      });
    }
    expect(
      await chat(stop, { chatId, ...fresh, processId: "other" }),
    ).toMatchObject({ error: { code: "conflict" } });
    expect((await readFile(stops, "utf8")).trim().split(/\r?\n/u)).toEqual([
      "command",
    ]);
  } finally {
    try {
      await chat("paired-cleanup");
    } finally {
      lines.close();
      fixture.stdin.end();
      await exited;
      await sentinel.close();
      await rm(root, { recursive: true, force: true });
    }
  }
}, 240000);
