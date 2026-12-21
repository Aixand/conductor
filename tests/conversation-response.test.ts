import { execFile, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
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
import {
  type JsonValue,
  ManagerHost,
} from "../packages/integrations/manager-suite/dist/index.js";
import { ConversationService } from "../packages/orchestration/conversation/dist/index.js";
import { verifiedResponse } from "../packages/orchestration/conversation/dist/response-admission.js";
import { sentinelPython, startSentinel } from "./fixtures/sentinel.js";

const execute = promisify(execFile);
const python = process.env.CONDUCTOR_FIXTURE_PYTHON;
const suite = process.env.CONDUCTOR_SUITE_ROOT;
const codex = process.env.CONDUCTOR_MANAGED_CODEX_FIXTURE;
const windows = process.platform === "win32";

it("binds permission replies to a complete opaque process observation", () => {
  const observation = {
    state: "verified",
    running: 1,
    revision: `sha256:${"a".repeat(64)}`,
  };
  const proof = {
    effect: "answer",
    request_kind: "permission",
    request_id: "command",
    request_revision: `sha256:${"b".repeat(64)}`,
    proof: `sha256:${"c".repeat(64)}`,
    request_created_at_ms: 1000,
    permission_decision: "accept",
    command_processes: observation,
  };
  expect(verifiedResponse(proof, "command", true)).toMatchObject(proof);
  const tree = { threads: 2, running: 2, revision: observation.revision };
  const scoped = { ...proof, command_processes: { ...observation, tree } };
  expect(verifiedResponse(scoped, "command", true)).toMatchObject(scoped);
  for (const invalid of [
    { ...tree, threads: 1 },
    { ...tree, running: 0 },
    { ...tree, threads: 202 },
    { ...tree, revision: "bad" },
    { ...tree, command: "private" },
  ])
    expect(() =>
      verifiedResponse(
        { ...proof, command_processes: { ...observation, tree: invalid } },
        "command",
        true,
      ),
    ).toThrow();
  for (const change of [
    { permission_decision: "decline" },
    { request_kind: "user_input", permission_decision: undefined },
    { command_processes: { ...observation, running: -1 } },
    { command_processes: { ...observation, revision: undefined } },
    { command_processes: { ...observation, command: "private" } },
    { command_processes: { state: "unavailable", running: 0 } },
  ])
    expect(() =>
      verifiedResponse({ ...proof, ...change }, "command", true),
    ).toThrow();
});

it("rejects partial worker evidence and invalid response lifetimes", () => {
  const proof = {
    effect: "answer",
    request_kind: "user_input",
    request_id: "original",
    request_revision: `sha256:${"1".repeat(64)}`,
    proof: `sha256:${"2".repeat(64)}`,
    request_created_at_ms: 1000,
  };
  try {
    vi.stubEnv("CONDUCTOR_SENTINEL_RESPONSE_MAX_AGE_SECONDS", undefined);
    expect(verifiedResponse(proof, "original", true)).toEqual(proof);
    const guarded = { ...proof, cancel_unanswered_seconds: 5 };
    expect(verifiedResponse(guarded, "original", true)).toMatchObject({
      response_timeout_seconds: 5,
      wait_expires_at: 6000,
    });
    expect(() => verifiedResponse(guarded, "original", false)).toThrow();
    vi.stubEnv("CONDUCTOR_SENTINEL_RESPONSE_MAX_AGE_SECONDS", "2");
    expect(verifiedResponse(guarded, "original", true)).toMatchObject({
      response_timeout_seconds: 2,
      wait_expires_at: 3000,
    });
    for (const change of [
      { agent_id: "child" },
      { permission_decision: "cancel" },
      { request_kind: "permission" },
      { request_id: "different" },
      { wait_expires_at: 1234 },
      { request_revision: undefined },
    ]) {
      expect(() =>
        verifiedResponse({ ...proof, ...change }, "original", true),
      ).toThrow();
    }
    for (const age of ["0", "-1", "001", "1.0", "604801", ""]) {
      vi.stubEnv("CONDUCTOR_SENTINEL_RESPONSE_MAX_AGE_SECONDS", age);
      expect(() => verifiedResponse(proof, "original", true)).toThrow(
        /deadline/u,
      );
    }
    vi.stubEnv("CONDUCTOR_SENTINEL_RESPONSE_MAX_AGE_SECONDS", "1");
    expect(() => verifiedResponse(proof, "original", false)).toThrow(
      /deadline/u,
    );
    expect(verifiedResponse(proof, "original", true)).toMatchObject({
      wait_expires_at: 2000,
    });
  } finally {
    vi.unstubAllEnvs();
  }
});

async function revokeLaunch(root: string, launch: string | undefined) {
  if (!sentinelPython || !launch) throw new Error("Missing reviewed launch.");
  await execute(sentinelPython, [
    "-m",
    "sentinel.cli",
    "--db",
    join(root, "sentinel.sqlite3"),
    "decision-grant",
    "revoke",
    "fixture-project",
    launch,
    "--operator",
    "fixture-admin",
    "--reason",
    "Withdraw the launch before the reviewed operation.",
  ]);
}

it.for([
  "child fixture",
  "permission revoked",
  "permission fixture",
  "permission processes",
  "native Codex",
  "native timeout",
  "permission timeout",
  "command timeout",
  "queue timeout",
  "child timeout",
])(
  "checks the pending question owner and reviewed reply with %s",
  { timeout: windows ? 120000 : 45000 },
  async (scenario, context) => {
    const real = scenario.startsWith("native");
    const permission = scenario.startsWith("permission");
    const processes = scenario === "permission processes";
    const revoke = scenario === "permission revoked";
    const timeout = scenario.endsWith("timeout");
    const child = scenario.startsWith("child");
    const queued = scenario === "queue timeout";
    const binary = real ? process.env.CONDUCTOR_NATIVE_CODEX_BINARY : codex;
    if (
      !python ||
      !suite ||
      !sentinelPython ||
      !binary ||
      (!real && windows && !process.env.CM_TEST_COMMAND_LAUNCHER)
    )
      return context.skip();
    const provider = "codex";

    const root = await mkdtemp(join(await realpath(tmpdir()), "bs-"));
    const sentinel = await startSentinel(
      root,
      undefined,
      queued ? { conversationQueue: { limit: 3, timeout: 120 } } : undefined,
    );
    const fixture = spawn(
      python,
      [
        fileURLToPath(
          new URL("./fixtures/turn-spend-owner.py", import.meta.url),
        ),
        root,
        suite,
        binary,
        ...(real ? ["--native-codex-binary", "--child-question"] : []),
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
      if (revoke)
        await execute(sentinelPython, [
          "-c",
          `import sys
from sentinel import Sentinel
s=Sentinel(sys.argv[1])
startup=s.get_policy("conversation-quota")
policy=startup["draft"]
policy["rules"]=[dict(id="pin",effect="ALLOW",reason="Admit the bounded response fixture.",
    when=dict(field="context.max_background_agents",op="eq",value=1))]
draft=s.save_draft(policy,expected_generation=startup["draft_generation"])
s.publish(policy["id"],expected_generation=draft["draft_generation"])`,
          join(root, "sentinel.sqlite3"),
        ]);
      const startup = await ConversationService.open({
        owner,
        workspace,
        stateDirectory,
        ...(revoke && {
          policy: new SentinelPolicy({
            url: sentinel.url,
            token: sentinel.client,
            actor: "fixture-actor",
            project: "fixture-project",
          }),
        }),
      });
      let conversationId: string;
      try {
        const started = await startup.start({
          operationId: "start",
          provider,
          environmentId,
          cwd: workspace,
          model: real ? "gpt-5.4" : "fixture-model",
          ...(revoke && { maxBackgroundAgents: 1 }),
        });
        if (!started.conversationId)
          throw new Error(
            `Native startup failed with ${JSON.stringify(started.error)}`,
          );
        conversationId = started.conversationId;
      } finally {
        startup.close();
      }
      await execute(sentinelPython, [
        "-c",
        `import json, sys
from importlib.resources import files
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
policy = json.loads(files("sentinel").joinpath("examples/conversation-response.json").read_text())
policy["scope"]["id"] = "fixture-project"
next(rule for rule in policy["rules"] if rule["id"]=="require-authorized-responder")["when"]["not"]["value"]="fixture-actor"
if sys.argv[2]=="permission processes":
    limit=json.loads(files("sentinel").joinpath("examples/conversation-command-tree.json").read_text())
    limit["scope"]["id"]="fixture-project"
    draft=s.save_draft(limit)
    s.publish(limit["id"],expected_generation=draft["draft_generation"])
if sys.argv[2].endswith("timeout"):
    limit=json.loads(files("sentinel").joinpath("examples/conversation-request-wait.json").read_text())
    limit["scope"]["id"]="fixture-project"
    draft=s.save_draft(limit)
    s.publish(limit["id"],expected_generation=draft["draft_generation"])
    if sys.argv[2]=="queue timeout":
        limit=json.loads(files("sentinel").joinpath("examples/conversation-queue-request-wait.json").read_text())
        limit["scope"]["id"]="fixture-project"
        draft=s.save_draft(limit)
        s.publish(limit["id"],expected_generation=draft["draft_generation"])
    if sys.argv[2]=="native timeout":
        send=s.get_policy("conversation-send-model")
        send["draft"]["rules"][0]["when"]["value"]="gpt-5.4"
        draft=s.save_draft(send["draft"],expected_generation=send["draft_generation"])
        s.publish("conversation-send-model",expected_generation=draft["draft_generation"])
if sys.argv[2]=="native Codex":
    rule=next(rule for rule in policy["rules"] if rule["id"]=="allow-direct-question")
    rule.update(effect="REQUIRE_APPROVAL",independent_reviewer=True,reason="Review the root question.")
draft = s.save_draft(policy)
s.publish(policy["id"], expected_generation=draft["draft_generation"])`,
        join(root, "sentinel.sqlite3"),
        scenario,
      ]);

      vi.stubEnv("CONDUCTOR_SENTINEL_RESPONSE_MAX_AGE_SECONDS", "300");
      const path = join(native, "background-fixture.json");
      const changeParent = async (parent?: string) => {
        await writeFile(`${path}.tmp`, JSON.stringify({ parent }));
        await rename(`${path}.tmp`, path);
      };
      if (child) await changeParent();
      if (processes) await writeFile(join(native, "command-tree"), "");
      const prompt = {
        conversationId,
        operationId: "ask",
        text: permission ? "permission-question" : "background-question",
      };
      let timeoutTurn: string | undefined;
      if (timeout) {
        service = await ConversationService.open({
          owner,
          workspace,
          stateDirectory,
          policy: new SentinelPolicy({
            url: sentinel.url,
            token: sentinel.client,
            actor: "fixture-actor",
            project: "fixture-project",
          }),
        });
        vi.stubEnv("CONDUCTOR_SENTINEL_CANCEL_UNANSWERED_SECONDS", "301");
        await expect(
          service.send({ ...prompt, operationId: "too-long" }),
        ).rejects.toMatchObject({ code: "policy_denied" });
        vi.stubEnv("CONDUCTOR_SENTINEL_CANCEL_UNANSWERED_SECONDS", "2");
        const send = async (active: ConversationService) => {
          if (scenario === "command timeout") {
            await writeFile(join(native, "next-permission"), "");
            return active.control({
              conversationId,
              operationId: "recap",
              action: "command",
              commandName: "recap",
            });
          }
          if (queued) {
            const prior = await active.send({
              ...prompt,
              operationId: "prior",
              text: "wait-for-queue",
            });
            if (!prior.turnId) throw new Error("Missing prior turn");
            const retained = await active.control({
              conversationId,
              operationId: "queue",
              action: "queue",
              turnId: prior.turnId,
              mode: "after_turn",
              text: "permission-question",
            });
            const queueId = retained.queueId;
            if (!queueId)
              throw new Error(
                `Missing queue receipt ${JSON.stringify(retained)}`,
              );
            await writeFile(join(native, "release-turn"), "");
            await vi.waitFor(
              async () =>
                expect(
                  await owner.inspectQueueAdmission(conversationId, queueId),
                ).toMatchObject({ ready: true }),
              { timeout: 10000 },
            );
            return active.dispatchQueue({
              conversationId,
              operationId: "release",
              queueOperationId: "queue",
            });
          }
          return active.send(prompt);
        };
        const sent = await send(service);
        expect(sent).toMatchObject({
          status: "accepted",
          turnId: expect.any(String),
        });
        if (scenario === "permission timeout" && sent.turnId) {
          const refused = await service.control({
            conversationId,
            operationId: "unsafe",
            turnId: sent.turnId,
            action: "queue",
            mode: "after_turn",
            text: "unprotected",
          });
          expect(refused).toMatchObject({ error: { code: "unsupported" } });
        }
        if (!sent.turnId) throw new Error("Missing pending turn.");
        timeoutTurn = sent.turnId;
        service.close();
        service = undefined;
      } else if (revoke) {
        service = await ConversationService.open({
          owner,
          workspace,
          stateDirectory,
          policy: new SentinelPolicy({
            url: sentinel.url,
            token: sentinel.client,
            actor: "fixture-actor",
            project: "fixture-project",
          }),
        });
        expect(await service.send(prompt)).toMatchObject({
          status: "accepted",
        });
      } else await owner.send(prompt);
      const requestId = await vi.waitFor(
        async () => {
          const state = (await owner.inspect(conversationId)) as {
            requests: { request_id: string }[];
          };
          expect(state.requests).toHaveLength(1);
          if (timeout)
            expect(state.requests[0]).toMatchObject({
              request_wait: { seconds: 2, decision_id: expect.any(String) },
            });
          return state.requests[0].request_id;
        },
        { timeout: 15000 },
      );
      if (timeoutTurn) {
        const turnId = timeoutTurn;
        await vi.waitFor(
          async () => {
            expect(await owner.inspect(conversationId)).toMatchObject({
              requests: [],
              active_turn: null,
            });
            expect(await owner.result(conversationId, turnId)).toMatchObject({
              status: "cancelled",
              request_expiry: {
                request_id: requestId,
                turn_id: turnId,
                seconds: 2,
                cancel_operation_id: `request-timeout:${requestId}`,
              },
            });
          },
          { timeout: 15000 },
        );
        await expect(
          readFile(join(native, "question-replies")),
        ).rejects.toMatchObject({ code: "ENOENT" });
        return;
      }
      const response = (value: string): Record<string, JsonValue> => ({
        native_result: permission
          ? {
              decision:
                (value === "altered") !== processes ? "accept" : "decline",
            }
          : { answers: { choice: { answers: [value] } } },
      });
      const open = async (operationKey: string, approvalId?: string) => {
        service?.close();
        service = await ConversationService.open({
          owner,
          workspace,
          stateDirectory,
          policy: new SentinelPolicy({
            url: sentinel.url,
            token: sentinel.client,
            actor: "fixture-actor",
            project: "fixture-project",
            ...(approvalId && { approval: { operationKey, approvalId } }),
          }),
        });
        return service;
      };
      const input = {
        conversationId,
        requestId,
        action: "answer" as const,
        response: response("private-reply"),
      };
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
        CONDUCTOR_SENTINEL_RESPONSE_MAX_AGE_SECONDS: "300",
        CONDUCTOR_SENTINEL_MODE: "enforce",
        CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
        CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
        CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
      };
      const { action: _action, ...argumentsForTool } = input;
      const mcpReview = async (operationId: string) => {
        const mcp = new Client({ name: "reply-fixture", version: "1" });
        try {
          await mcp.connect(
            new StdioClientTransport({
              command: process.execPath,
              args: [pathToFixture("../packages/mcps/dist/index.js")],
              env,
            }),
          );
          const held = await mcp.callTool({
            name: "answer_conversation_request",
            arguments: { ...argumentsForTool, operationId },
          });
          expect(held).toMatchObject({
            isError: true,
            structuredContent: { code: "policy_approval_required" },
          });
          return (held.structuredContent as { approvalId: string }).approvalId;
        } finally {
          await mcp.close();
        }
      };
      let approvedId: string | undefined;
      let launchId: string | undefined;
      const review = async (operationId: string) => {
        let id: string;
        if (permission) id = await mcpReview(operationId);
        else {
          const pending = await (await open(operationId))
            .control({ ...input, operationId })
            .catch((e) => e);
          expect(pending).toMatchObject({ code: "policy_approval_required" });
          id = pending.decision.approval_id;
        }
        approvedId = id;
        const url = `${sentinel.url}/v1/approvals/${id}`;
        const headers = {
          authorization: `Bearer ${sentinel.operator}`,
          "content-type": "application/json",
        };
        const saved = await (await fetch(url, { headers })).json();
        launchId = saved.request.context.turn_launch_decision_id;
        expect(saved.request).toMatchObject({
          operation: "conversation.answer",
          resource_id: conversationId,
          context: {
            request_id: requestId,
            request_kind: permission ? "permission" : "user_input",
            ...(permission && {
              permission_decision: processes ? "accept" : "decline",
            }),
            ...(processes && {
              command_processes: {
                state: "verified",
                running: 0,
                tree: {
                  threads: 2,
                  running: 0,
                  revision: expect.stringMatching(/^sha256:[0-9a-f]{64}$/u),
                },
                revision: expect.stringMatching(/^sha256:[0-9a-f]{64}$/u),
              },
            }),
            response_effect: "answer",
            response_timeout_seconds: 300,
            ...(child && {
              agent_id: "child",
              agent_lineage_digest: expect.stringMatching(
                /^sha256:[a-f0-9]{64}$/u,
              ),
            }),
            request_revision: expect.stringMatching(/^sha256:[a-f0-9]{64}$/u),
            response_proof: expect.stringMatching(/^sha256:[a-f0-9]{64}$/u),
          },
        });
        if (!child) {
          expect(saved.request.context).not.toHaveProperty("agent_id");
          expect(saved.request.context).not.toHaveProperty(
            "agent_lineage_digest",
          );
        }
        expect(
          saved.request.context.wait_expires_at -
            saved.request.context.request_created_at_ms,
        ).toBe(300000);
        expect(JSON.stringify(saved)).not.toMatch(
          /private-(command|question|reply|preview)/u,
        );
        expect(
          (
            await fetch(`${url}/review`, {
              method: "POST",
              headers,
              body: JSON.stringify({ resolution: "approved" }),
            })
          ).status,
        ).toBe(200);
        return open(operationId, id);
      };
      const log = join(native, "question-replies");
      if (processes) {
        const busy = join(native, "child-busy");
        await writeFile(busy, "");
        const blocked = await open("busy-command");
        await expect(
          blocked.control({ ...input, operationId: "busy-command" }),
        ).rejects.toMatchObject({
          code: "policy_denied",
          decision: { reason: "deny_rule_matched" },
        });
        await rm(busy);
        const approved = await review("changed-roster");
        const dispatch = owner.control.bind(owner);
        const spy = vi
          .spyOn(owner, "control")
          .mockImplementationOnce(async (...args) => {
            await writeFile(busy, "");
            return dispatch(...args);
          });
        expect(
          await approved.control({ ...input, operationId: "changed-roster" }),
        ).toMatchObject({
          status: "failed",
          error: { code: "response_effect_changed" },
        });
        spy.mockRestore();
        await expect(readFile(log)).rejects.toMatchObject({ code: "ENOENT" });
        await rm(busy);
      }
      if (child) {
        const race = await review("race");
        const dispatch = owner.control.bind(owner);
        const spy = vi
          .spyOn(owner, "control")
          .mockImplementationOnce(async (...args) => {
            expect(args[2]).toMatchObject({
              expectedResponse: {
                agent_id: "child",
                response_timeout_seconds: 300,
              },
            });
            await changeParent("middle");
            return dispatch(...args);
          });
        expect(
          await race.control({ ...input, operationId: "race" }),
        ).toMatchObject({ status: "failed", error: { code: "conflict" } });
        expect(spy).toHaveBeenCalledOnce();
        spy.mockRestore();
        await expect(readFile(log)).rejects.toMatchObject({ code: "ENOENT" });
        await changeParent();
      }
      if (real)
        await vi.waitFor(
          async () =>
            expect(
              await readFile(
                join(native, "child-question-unsupported"),
                "utf8",
              ),
            ).toBe(""),
          { timeout: 10000 },
        );
      const approved = await review("original");
      await expect(
        approved.control({
          ...input,
          operationId: "original",
          response: response("altered"),
        }),
      ).rejects.toMatchObject({
        code: expect.stringMatching(
          /policy_denied|policy_approval_required|conflict/u,
        ),
      });
      await expect(readFile(log)).rejects.toMatchObject({ code: "ENOENT" });
      const request = { ...input, operationId: "original" };
      if (revoke) {
        await revokeLaunch(root, launchId);
        const dispatch = vi.spyOn(owner, "control");
        await expect(approved.control(request)).rejects.toMatchObject({
          code: "policy_denied",
          decision: { reason: "worker_grant_inactive" },
        });
        expect(dispatch).not.toHaveBeenCalled();
        await expect(readFile(log)).rejects.toMatchObject({ code: "ENOENT" });
        return;
      }
      const cliAnswer = async () => {
        const command = execute(
          process.execPath,
          [
            pathToFixture("../packages/orchestration/conversation/dist/cli.js"),
            "answer",
          ],
          {
            env: {
              ...env,
              CONDUCTOR_SENTINEL_APPROVAL_OPERATION: "original",
              CONDUCTOR_SENTINEL_APPROVAL_ID: approvedId,
            },
          },
        );
        command.child.stdin?.end(
          JSON.stringify({ ...argumentsForTool, operationId: "original" }),
        );
        return JSON.parse((await command).stdout);
      };
      if (processes) await writeFile(join(native, "expect-command-accept"), "");
      const receipt = permission
        ? await cliAnswer()
        : await approved.control(request);
      expect(receipt).toMatchObject({ status: "completed" });
      expect(await approved.control(request)).toEqual(receipt);
      await vi.waitFor(
        async () =>
          expect((await readFile(log, "utf8")).trim()).toBe("answered"),
        { timeout: 10000 },
      );
    } finally {
      vi.unstubAllEnvs();
      vi.restoreAllMocks();
      service?.close();
      lines.close();
      fixture.stdin.end();
      const code = await exited;
      await sentinel.close();
      await rm(root, { recursive: true, force: true });
      expect(code).toBe(0);
    }
  },
);

const pathToFixture = (name: string) =>
  fileURLToPath(new URL(name, import.meta.url));
it.for([
  "local",
  "paired",
  "paired project",
  "pinned local",
  "pinned paired",
  "pinned paired project",
  "revoked local",
  "revoked paired",
  "revoked paired project",
  "settings local",
  "settings paired",
  "native settings local",
  "native settings paired",
])(
  "checks %s Suite Chat authority across bridge restarts",
  { timeout: 240000 },
  async (scenario, context) => {
    const revoke = scenario.startsWith("revoked ");
    const settings = scenario.includes("settings");
    const real = scenario.startsWith("native ");
    const pinned = settings || revoke || scenario.startsWith("pinned ");
    const route = scenario.replace(
      /^(revoked|pinned|(?:native )?settings) /u,
      "",
    );
    const project = route === "paired project";
    const paired = route !== "local";
    const python = process.env.CONDUCTOR_FIXTURE_PYTHON;
    const suite = process.env.CONDUCTOR_SUITE_ROOT;
    const provider = real
      ? process.env.CONDUCTOR_NATIVE_CODEX_BINARY
      : process.env.CONDUCTOR_MANAGED_CODEX_FIXTURE;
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
      [
        pathToFixture("./fixtures/turn-spend-owner.py"),
        root,
        suite,
        provider,
        ...(real ? ["--native-codex-binary"] : []),
      ],
      { stdio: ["pipe", "pipe", "inherit"] },
    );
    const exited = new Promise((resolve) => fixture.once("close", resolve));
    const lines = createInterface({ input: fixture.stdout });
    const chatId = randomUUID();
    let waitSeconds = "180";
    const chat = async (op: string, args: object = {}) => {
      const { stdout } = await execute(
        python,
        [
          pathToFixture("./fixtures/suite-embedded-chat-owner.py"),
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
            SUITE_CONDUCTOR_PIN_CODEX_ACCESS: pinned && !paired ? "1" : "0",
            SUITE_CONDUCTOR_PIN_PAIRED_CODEX_ACCESS:
              pinned && paired && !project ? "1" : "0",
            SUITE_CONDUCTOR_PIN_PROJECT_CODEX_ACCESS:
              pinned && project ? "1" : "0",
            CONDUCTOR_SENTINEL_CONVERSATION_ACCESS: project ? "0" : "1",
            CONDUCTOR_FIXTURE_QUEUE_SWEEPS: "manual",
            SUITE_CONDUCTOR_NODE: process.execPath,
            SUITE_CONDUCTOR_CLI: pathToFixture(
              "../packages/orchestration/conversation/dist/cli.js",
            ),
            CONDUCTOR_STATE_DIR: join(root, "conductor"),
            CONDUCTOR_SENTINEL_URL: sentinel.url,
            CONDUCTOR_SENTINEL_MODE: "enforce",
            CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
            CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
            CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
            CONDUCTOR_SENTINEL_RESPONSE_MAX_AGE_SECONDS: "300",
            CONDUCTOR_SENTINEL_CANCEL_UNANSWERED_SECONDS: waitSeconds,
          },
        },
      );
      return JSON.parse(stdout);
    };
    try {
      const first = await lines[Symbol.asyncIterator]().next();
      if (first.done) throw new Error("Fixture startup failed");
      const { workspace, native, environmentId } = JSON.parse(first.value);
      await execute(sentinelPython, [
        "-c",
        `import json,sys
from importlib.resources import files
from sentinel import Sentinel
s=Sentinel(sys.argv[1])
limit=json.loads(files("sentinel").joinpath("examples/conversation-request-wait.json").read_text())
limit["scope"]["id"]="fixture-project"
draft=s.save_draft(limit)
s.publish(limit["id"],expected_generation=draft["draft_generation"])
startup=s.get_policy("conversation-quota")
draft=s.save_draft(dict(schema_version=1,id="conversation-quota",operation="conversation.start",
    scope=dict(type="project",id="fixture-project"),rules=[dict(id="paired",effect="ALLOW",
    reason="Admit the paired fixture Chat.",when=dict(field="context.source",op="eq",value=sys.argv[2]))]),
    expected_generation=startup["draft_generation"])
s.publish("conversation-quota",expected_generation=draft["draft_generation"])
if sys.argv[3]=="settings":
    settings=json.loads(files("sentinel").joinpath("examples/codex-settings-review.json").read_text())
    settings["scope"]["id"]="fixture-project"
    draft=s.save_draft(settings)
    s.publish(settings["id"],expected_generation=draft["draft_generation"])
if sys.argv[2]=="suite_connect_project":
    send=s.get_policy("conversation-send-model")
    policy=send["draft"]
    policy["rules"]=[dict(id="project",effect="ALLOW",reason="Test the reviewed project reply.",
        when=dict(field="context.source",op="eq",value=sys.argv[2]))]
    draft=s.save_draft(policy,expected_generation=send["draft_generation"])
    s.publish(policy["id"],expected_generation=draft["draft_generation"])
policy=json.loads(files("sentinel").joinpath("examples/conversation-response.json").read_text())
policy["scope"]["id"]="fixture-project"
next(rule for rule in policy["rules"] if rule["id"]=="require-authorized-responder")["when"]["not"]["value"]="fixture-actor"
draft=s.save_draft(policy)
s.publish(policy["id"],expected_generation=draft["draft_generation"])`,
        join(root, "sentinel.sqlite3"),
        project
          ? "suite_connect_project"
          : paired
            ? "suite_chat_paired"
            : "suite_chat",
        settings ? "settings" : "reply",
      ]);
      const createChat = async () => {
        const created = await chat(paired ? "paired-create" : "chat-create", {
          key: chatId,
          ...(paired
            ? { mode: "chat", remoteProfile: "work" }
            : { provider: "codex", profile: "work" }),
          model: real ? "gpt-5.5" : "fixture-model",
          cwd: workspace,
          permissionMode: "read-only",
        });
        expect(created, JSON.stringify(created)).toMatchObject({
          response: { sessionConfirmed: true },
        });
        return created;
      };
      if (settings) {
        if (!real) await writeFile(join(native, "fixture-model-settings"), "");
        await createChat();
        const name = real ? "effort" : "model";
        const firstValue = real ? "low" : "fixture-two";
        const secondValue = real ? "medium" : "fixture-model";
        const review = async (slash: boolean, value: string) => {
          const key = randomUUID();
          const apply = () =>
            slash
              ? chat("chat-command", {
                  chatId,
                  key,
                  command: name,
                  arguments: value,
                })
              : chat("chat-config-set", { chatId, key, configId: name, value });
          const blocked = await apply();
          expect(blocked, JSON.stringify(blocked)).toMatchObject({
            error: { code: "policy_approval_required" },
          });
          const id = blocked.recovery.sentinel.approval.id;
          const url = `${sentinel.url}/v1/approvals/${id}`;
          const headers = {
            authorization: `Bearer ${sentinel.operator}`,
            "content-type": "application/json",
          };
          const saved = await (await fetch(url, { headers })).json();
          expect(saved.request).toMatchObject({
            operation: "conversation.configure",
            context: {
              setting_name: name,
              turn_launch_decision_id: expect.any(String),
              ...(slash ? { command_name: name } : {}),
            },
          });
          expect(saved.request.context).not.toHaveProperty("setting_value");
          expect(
            (
              await fetch(`${url}/review`, {
                method: "POST",
                headers,
                body: JSON.stringify({ resolution: "approved" }),
              })
            ).status,
          ).toBe(200);
          return {
            apply,
            launch: saved.request.context.turn_launch_decision_id,
          };
        };
        for (const slash of [false, true]) {
          const change = await review(slash, slash ? secondValue : firstValue);
          for (let i = 0; i < 2; i++) {
            const result = await change.apply();
            expect(result.error, JSON.stringify(result)).toBeUndefined();
          }
        }
        const direct = await review(false, firstValue);
        const command = await review(true, firstValue);
        expect(command.launch).toBe(direct.launch);
        await revokeLaunch(root, direct.launch);
        for (const change of [direct, command]) {
          const denied = await change.apply();
          expect(denied, JSON.stringify(denied)).toMatchObject({
            error: { code: "policy_denied" },
          });
        }
        if (!real) {
          const updates = (
            await readFile(join(native, "model-updates.jsonl"), "utf8")
          )
            .trim()
            .split("\n");
          expect(updates.map((line) => JSON.parse(line).model)).toEqual([
            firstValue,
            secondValue,
          ]);
        }
        return;
      }
      const prepare = async () => {
        if (project) {
          const relay = (command: object, approval?: string) =>
            chat("project-relay", { command, approval });
          const launched = await relay({
            name: "start",
            operationId: "start",
            provider: "codex",
            environmentId,
          });
          expect(launched).toMatchObject({ response: { status: "completed" } });
          const conversationId = launched.response.conversationId;
          await writeFile(join(native, "background-fixture.json"), "{}");
          const sent = await relay({
            name: "send",
            conversationId,
            text: "background-question",
            operationId: "ask",
          });
          expect(sent).toMatchObject({ response: { status: "accepted" } });
          const state = await relay({ name: "inspect", conversationId });
          expect(state.response?.requests).toHaveLength(1);
          const requestId = state.response.requests[0].request_id;
          const command = {
            name: "answer",
            conversationId,
            operationId: "reply",
            requestId,
            response: {
              native_result: {
                answers: { choice: { answers: ["private-reply"] } },
              },
            },
          };
          return {
            requestId,
            submit: (approval?: string) => relay(command, approval),
            expire: () =>
              relay({
                name: "send",
                conversationId,
                operationId: "timeout",
                text: "permission-question",
              }),
          };
        }
        const created = await createChat();
        await writeFile(
          join(native, "background-fixture.json"),
          JSON.stringify({ root: created.nativeSessionId }),
        );
        const sent = await chat("chat-send", {
          chatId,
          key: randomUUID(),
          text: "background-question",
        });
        expect(sent.error).toBeUndefined();
        const state = await chat("chat-open", {
          chatId,
          fixtureRequests: true,
        });
        expect(state.requests).toHaveLength(1);
        const answer = {
          chatId,
          key: randomUUID(),
          requestId: state.requests[0],
          answers: { choice: "private-reply" },
        };
        return {
          requestId: answer.requestId,
          submit: () => chat("chat-answer", answer),
          expire: () =>
            chat("chat-send", {
              chatId,
              key: randomUUID(),
              text: "permission-question",
            }),
        };
      };
      const { requestId, submit, expire } = await prepare();
      const blocked = await submit();
      expect(blocked).toMatchObject({
        error: { code: "policy_approval_required" },
      });
      expect(JSON.stringify(blocked)).not.toContain("private-");
      const id = project
        ? blocked.recovery.sentinel.approvalId
        : blocked.recovery.sentinel.approval.id;
      const url = `${sentinel.url}/v1/approvals/${id}`;
      const headers = {
        authorization: `Bearer ${sentinel.operator}`,
        "content-type": "application/json",
      };
      const saved = await (await fetch(url, { headers })).json();
      expect(saved.request).toMatchObject({
        operation: "conversation.answer",
        context: {
          request_id: requestId,
          agent_id: "child",
          response_timeout_seconds: 180,
          cancel_unanswered_seconds: 180,
        },
      });
      expect(JSON.stringify(saved)).not.toContain("private-");
      expect(Boolean(saved.request.context.turn_launch_decision_id)).toBe(
        pinned,
      );
      const log = join(native, "question-replies");
      await expect(readFile(log)).rejects.toMatchObject({ code: "ENOENT" });
      expect(
        (
          await fetch(`${url}/review`, {
            method: "POST",
            headers,
            body: JSON.stringify({ resolution: "approved" }),
          })
        ).status,
      ).toBe(200);
      if (revoke) {
        await revokeLaunch(root, saved.request.context.turn_launch_decision_id);
        const reply = await submit(id);
        expect(reply, JSON.stringify(reply)).toMatchObject({
          error: { code: "policy_denied" },
        });
        await expect(readFile(log)).rejects.toMatchObject({ code: "ENOENT" });
        return;
      }
      for (let i = 0; i < 2; i++) {
        const delivered = await submit(id);
        if (project)
          expect(delivered).toMatchObject({
            response: { status: "completed" },
          });
        expect(delivered.error).toBeUndefined();
      }
      expect((await readFile(log, "utf8")).trim()).toBe("answered");
      waitSeconds = "2";
      const timed = await expire();
      expect(timed.error).toBeUndefined();
      await vi.waitFor(
        async () => {
          const interrupts = (
            await readFile(join(native, "interrupts.jsonl"), "utf8")
          )
            .trim()
            .split("\n");
          expect(interrupts).toHaveLength(1);
          const { threadId, turnId } = JSON.parse(interrupts[0]);
          const sessions = JSON.parse(
            await readFile(join(native, "fixture-threads.json"), "utf8"),
          );
          expect(sessions[threadId].turns.at(-1)).toMatchObject({
            id: turnId,
            status: "interrupted",
          });
        },
        { timeout: 15000 },
      );
    } finally {
      try {
        await chat(paired ? "paired-cleanup" : "cleanup");
      } finally {
        lines.close();
        fixture.stdin.end();
        await exited;
        await sentinel.close();
        await rm(root, { recursive: true, force: true });
      }
    }
  },
);
