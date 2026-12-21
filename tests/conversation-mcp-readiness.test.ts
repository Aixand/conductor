import { execFile, spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdtemp, readFile, realpath, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { Client } from "@modelcontextprotocol/client";
import { StdioClientTransport } from "@modelcontextprotocol/client/stdio";
import { expect, it } from "vitest";
import { ManagerHost } from "../packages/integrations/manager-suite/dist/index.js";
import { ConversationService } from "../packages/orchestration/conversation/dist/index.js";
import {
  renderDigest,
  runtimeInstructions,
} from "./fixtures/runtime-instructions.js";
import { sentinelPython, startSentinel } from "./fixtures/sentinel.js";

const execute = promisify(execFile);
const python = process.env.CONDUCTOR_FIXTURE_PYTHON;
const suite = process.env.CONDUCTOR_SUITE_ROOT;
const opencode = process.env.CONDUCTOR_NATIVE_OPENCODE_BINARY;
const windows = process.platform === "win32";

it(
  "preserves captured OpenCode MCP servers through reviewed reconnects and worker replacement",
  async (context) => {
    if (!python || !suite || !opencode || !sentinelPython)
      return context.skip();
    const root = await mkdtemp(join(await realpath(tmpdir()), "cmr-"));
    const sentinel = await startSentinel(root);
    const prompts: string[] = [];
    const hold = Promise.withResolvers<void>();
    const drift = Promise.withResolvers<void>();
    const requested: string[] = [];
    const provider = createServer(async (req, res) => {
      let body = "";
      for await (const chunk of req) body += chunk;
      prompts.push(body);
      if (body.includes("ready-prompt")) await hold.promise;
      const request = JSON.parse(body);
      const compacting = request.messages.some(
        (message: { role: string; content: unknown }) =>
          message.role === "user" &&
          String(message.content).includes("## Work State"),
      );
      const reply = compacting
        ? [
            "## Objective",
            "Verify catalog-based admission.",
            "## Requirements",
            "Keep the current MCP selection.",
            "## Decisions",
            "Use the approved status tool.",
            "## Work State",
            "### Completed",
            "Reviewed tool access.",
            "### Active",
            "Checking the session.",
            "### Blocked",
            "None.",
            "## Next Move",
            "Confirm the connection.",
            "## Relevant Files",
            "None.",
            "## Important Context",
            "Local test session.",
          ].join("\n")
        : "fixture completed";
      const last = request.messages.at(-1);
      const input = last.role === "user" ? JSON.stringify(last.content) : "";
      const tagged = ["drift-during-call", "fresh-tool-call"].find((tag) =>
        input.includes(tag),
      );
      const tool = request.tools?.find((row: { function: { name: string } }) =>
        row.function.name.endsWith("status"),
      );
      const calling = tagged && tool && !requested.includes(tagged);
      if (calling) {
        requested.push(tagged);
        if (tagged === "drift-during-call") await drift.promise;
      }
      res.writeHead(200, { "content-type": "text/event-stream" });
      for (const [delta, finish_reason] of [
        [
          calling
            ? {
                tool_calls: [
                  {
                    index: 0,
                    id: tagged,
                    type: "function",
                    function: { name: tool.function.name, arguments: "{}" },
                  },
                ],
              }
            : { role: "assistant", content: reply },
          null,
        ],
        [{}, calling ? "tool_calls" : "stop"],
      ])
        res.write(
          `data: ${JSON.stringify({ id: "fixture", object: "chat.completion.chunk", model: "fixture", choices: [{ index: 0, delta, finish_reason }] })}\n\n`,
        );
      res.end("data: [DONE]\n\n");
    });
    await new Promise<void>((resolve, reject) =>
      provider.once("error", reject).listen(0, "127.0.0.1", resolve),
    );
    const address = provider.address();
    if (!address || typeof address === "string")
      throw new Error("Local provider did not bind.");
    const reconnectConfig = join(root, "reconnect-config.json");
    const writeConfig = async (value: object) => {
      const writer = execute(python, [
        "-c",
        `import json,sys
sys.path.insert(0, sys.argv[1])
from orchestration_mcp.broker import write_private
write_private(sys.argv[2], json.load(sys.stdin))`,
        join(suite, "mcps", "orchestration", "src"),
        reconnectConfig,
      ]);
      writer.child.stdin?.end(JSON.stringify(value));
      await writer;
    };
    const workspacePath = join(root, "workspace");
    const scopeFor = (authority: string) =>
      createHash("sha256")
        .update(JSON.stringify(JSON.stringify([authority, workspacePath])))
        .digest("hex");
    const scope = scopeFor("standalone");
    const localConfig = {
      url: sentinel.url,
      token: sentinel.operator,
      workspaces: { [workspacePath]: scope },
    };
    await writeConfig(localConfig);
    const fixture = spawn(
      python,
      [
        fileURLToPath(
          new URL("./fixtures/mcp-readiness-owner.py", import.meta.url),
        ),
        root,
        suite,
        opencode,
        `http://127.0.0.1:${address.port}/v1`,
      ],
      {
        stdio: ["pipe", "pipe", "inherit"],
        env: {
          ...process.env,
          SUITE_CONDUCTOR_SENTINEL_SHARED_PROCESS_CONFIG: reconnectConfig,
          CONVERSATION_MANAGER_OPENCODE_MCP_INVENTORY: "1",
          CONVERSATION_MANAGER_RUNTIME_CAPABILITIES: "1",
        },
      },
    );
    const exited = new Promise<number | null>((resolve) =>
      fixture.once("close", resolve),
    );
    const lines = createInterface({ input: fixture.stdout });
    const mcp = new Client({
      name: "named-mcp-reconnect-fixture",
      version: "1",
    });
    const participant = new Client({
      name: "enrolled-reconnect-participant",
      version: "1",
    });
    try {
      const replies = lines[Symbol.asyncIterator]();
      const first = await replies.next();
      if (first.done) throw new Error("Native owner stopped during startup.");
      const {
        descriptor,
        environmentId,
        workspace,
        store,
        stop,
        serverName,
        starts,
      } = JSON.parse(first.value);
      const owner = await ManagerHost.connect(descriptor);
      const stateDirectory = join(root, "state");
      const instructions = await runtimeInstructions(python, root);
      const start = async (operationId: string, authority?: string) => {
        const startup = await ConversationService.open({
          owner,
          workspace,
          stateDirectory,
          resourceRoots: [root],
          authority,
        });
        const started = await startup
          .start({
            operationId,
            provider: "opencode",
            environmentId,
            cwd: workspace,
            model: "fixture/fixture",
            resources: {
              instructions,
              mcp: [
                { store, publisher: "mcp-owner", server: "default" },
                {
                  store,
                  publisher: "optional-owner",
                  server: "default",
                  required: false,
                },
              ],
            },
          })
          .finally(() => startup.close());
        if (!started.conversationId)
          throw new Error(
            `OpenCode startup failed: ${JSON.stringify(started)}`,
          );
        return started.conversationId;
      };
      const conversationId = await start("start");
      const observe = async () =>
        (await owner.inspectConversationMcpTurnInventory(conversationId)) as {
          digest: string;
          runtime_capabilities: Record<string, unknown>;
          capabilities: { exposure_digest: string; definition_digest: string };
        };
      const inventory = await observe();
      expect(inventory).toMatchObject({
        servers: 2,
        tools: 1,
        runtime_capabilities: {
          provider: "opencode",
          permissions: "native",
          instruction_delivery: "entry_readback",
          instruction_digest: renderDigest,
          skill_count: 0,
        },
        capabilities: { required: 1, missing: 0, connected: 1 },
      });
      const ready = (await owner.inspectConversationMcpReadiness(
        conversationId,
      )) as { snapshot: string };
      expect(ready).toMatchObject({
        state: "ready",
        required: 1,
        connected: 1,
        snapshot: expect.stringMatching(/^sha256:/u),
      });
      expect(
        await owner.send({
          conversationId,
          operationId: "stale-snapshot",
          text: "stale share",
          expectedMcpSnapshot: `sha256:${"0".repeat(64)}`,
        }),
      ).toMatchObject({
        status: "failed",
        error: { code: "mcp_snapshot_changed" },
      });
      expect(prompts).toHaveLength(0);
      await execute(sentinelPython, [
        "-c",
        `import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
policy = "conversation-send-model"
draft = s.save_draft(dict(schema_version=1, id=policy, operation="conversation.send",
    scope=dict(type="project", id="fixture-project"), rules=[dict(id="review-connected-mcp",
    effect="REQUIRE_APPROVAL", independent_reviewer=True, reason="Review the exact ready MCP target.",
    guard=dict(field="context.mcp_readiness", op="eq", value="ready"),
    when=dict(all=[dict(field="context.mcp_required_servers", op="eq", value=1),
                   dict(field="context.mcp_connected_servers", op="eq", value=1),
                   dict(field="context.mcp_snapshot_digest", op="exists"),
                   dict(field="context.runtime_capabilities.instruction_delivery", op="eq", value="entry_readback"),
                   dict(field="context.mcp_capabilities.missing", op="eq", value=0)])),
    dict(id="block-missing-mcp", effect="DENY", reason="Required MCP connectivity is unavailable.",
    when=dict(field="context.mcp_readiness", op="in", value=["blocked", "unavailable"]))]),
    expected_generation=s.get_policy(policy)["draft_generation"])
s.publish(policy, expected_generation=draft["draft_generation"])
from sentinel.mcp_capabilities import catalog_policy
from sentinel.runtime_capabilities import runtime_policy
import json
key="conversation-queue-dispatch-quota"
d=s.save_draft(dict(schema_version=1,id=key,operation="conversation.queue_dispatch",
    scope=dict(type="project",id="fixture-project"),rules=[dict(id="queued",effect="ALLOW",
    reason="Permit the exact queued message subject to the catalog policy.",
    when=dict(field="context.queue_text_digest",op="exists"))]),
    expected_generation=s.get_policy(key)["draft_generation"])
s.publish(key,expected_generation=d["draft_generation"])
for op in ("conversation.send", "conversation.queue_dispatch"):
    policy = runtime_policy(json.loads(sys.argv[3]), "fixture-project", op)
    draft = s.save_draft(policy)
    s.publish(policy["id"], expected_generation=draft["draft_generation"])
    pin = catalog_policy(dict(servers={sys.argv[2]: ["status"]}), "fixture-project", op)
    draft = s.save_draft(pin)
    s.publish(pin["id"], expected_generation=draft["draft_generation"])
resume = s.save_draft(dict(schema_version=1, id="review-mcp-resume", operation="conversation.resume",
    scope=dict(type="project", id="fixture-project"), rules=[dict(id="review-replacement",
    effect="REQUIRE_APPROVAL", independent_reviewer=True, reason="Review the requested worker replacement.",
    when=dict(field="resource_id", op="exists"))]), expected_generation=0)
s.publish("review-mcp-resume", expected_generation=resume["draft_generation"])`,
        join(root, "sentinel.sqlite3"),
        serverName,
        JSON.stringify(inventory.runtime_capabilities),
      ]);

      const env = {
        ...process.env,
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
        CONDUCTOR_SENTINEL_MCP_READINESS: "1",
        CONDUCTOR_SENTINEL_MCP_TOOL_INVENTORY: "1",
      };
      const call = (
        command:
          | "send"
          | "resume"
          | "queue"
          | "queue-dispatch"
          | "command"
          | "mcp-reconnect"
          | "mcp-reconnect-impact",
        operationId: string,
        approvalId?: string,
        additional?: Record<string, unknown>,
      ) => {
        const child = execute(
          process.execPath,
          [
            fileURLToPath(
              new URL(
                "../packages/orchestration/conversation/dist/cli.js",
                import.meta.url,
              ),
            ),
            command,
          ],
          {
            env: {
              ...env,
              CONDUCTOR_SENTINEL_APPROVAL_ID: approvalId,
              CONDUCTOR_SENTINEL_APPROVAL_OPERATION: approvalId && operationId,
            },
          },
        );
        child.child.stdin?.end(
          JSON.stringify({
            ...(command !== "mcp-reconnect-impact" && { operationId }),
            conversationId,
            ...(command === "send" && { text: operationId }),
            ...additional,
          }),
        );
        return child;
      };
      const review = async (approvalId: string, token = sentinel.operator) => {
        const response = await fetch(
          `${sentinel.url}/v1/approvals/${approvalId}/review`,
          {
            method: "POST",
            headers: {
              authorization: `Bearer ${token}`,
              "content-type": "application/json",
            },
            body: JSON.stringify({ resolution: "approved" }),
          },
        );
        expect(response.status).toBe(200);
      };
      const approve = async (
        command:
          | "send"
          | "resume"
          | "queue-dispatch"
          | "mcp-reconnect"
          | "command",
        id: string,
        additional?: Record<string, unknown>,
      ) => {
        const pending = await call(command, id, undefined, additional).catch(
          (error) => JSON.parse(error.stderr),
        );
        expect(pending).toMatchObject({
          code: "policy_approval_required",
          approvalId: expect.any(String),
        });
        await review(pending.approvalId);
        return pending.approvalId as string;
      };
      const approved = await approve("send", "ready-prompt");
      expect(prompts).toHaveLength(0);
      const accepted = JSON.parse(
        (await call("send", "ready-prompt", approved)).stdout,
      );
      expect(accepted).toMatchObject({
        status: "accepted",
        turnId: expect.any(String),
      });
      const queueOperationId = "guard-after-turn";
      try {
        expect(
          JSON.parse(
            (
              await call("queue", queueOperationId, undefined, {
                turnId: accepted.turnId,
                mode: "after_turn",
                text: "catalog-queue-message",
              })
            ).stdout,
          ),
        ).toMatchObject({ status: "accepted" });
      } finally {
        hold.resolve();
      }
      await expect
        .poll(
          () => owner.result(conversationId, accepted.turnId).catch(() => null),
          { timeout: windows ? 30_000 : 12_000 },
        )
        .toMatchObject({ status: "completed" });
      expect(
        prompts.filter((body) => body.includes("ready-prompt")).length,
      ).toBeGreaterThan(0);
      expect(
        prompts.some((body) => body.includes("private-instructions")),
      ).toBe(true);
      // A device operator changes the native permission mode without changing
      // any server, schema, queued text, or approval setting in Conductor.
      const setPermissions = async (mode: "deny" | "native") => {
        fixture.stdin.write(`${JSON.stringify([conversationId, mode])}\n`);
        const reply = await replies.next();
        if (reply.done) throw new Error("Native owner stopped.");
        expect(JSON.parse(reply.value)).toEqual({ status: "completed" });
      };
      await setPermissions("deny");
      const revised = await observe();
      expect(revised.capabilities).toEqual(inventory.capabilities);
      expect(revised.runtime_capabilities.permissions).toBe("deny");
      expect(revised.digest).not.toBe(inventory.digest);
      const beforeDrift = prompts.length;
      for (const command of ["send", "queue-dispatch"] as const) {
        const denied = await call(
          command,
          `runtime-drift-${command}`,
          undefined,
          command === "queue-dispatch" ? { queueOperationId } : undefined,
        ).catch((error) => JSON.parse(error.stderr));
        expect(denied).toMatchObject({ code: "policy_denied" });
      }
      expect(prompts).toHaveLength(beforeDrift);
      await setPermissions("native");
      expect((await observe()).digest).toBe(inventory.digest);
      const replay = await approve("queue-dispatch", "dispatch-original", {
        queueOperationId,
      });
      await writeFile(`${stop}.changed`, "1");
      await expect
        .poll(
          async () =>
            (await observe().catch(() => null))?.capabilities
              .definition_digest ?? inventory.capabilities.definition_digest,
          { timeout: 15000 },
        )
        .not.toBe(inventory.capabilities.definition_digest);
      const updated = await observe();
      expect(updated.capabilities.exposure_digest).toBe(
        inventory.capabilities.exposure_digest,
      );
      expect(updated.digest).not.toBe(inventory.digest);
      expect(
        await owner.send({
          conversationId,
          operationId: "stale-tools",
          text: "stale tool attempt",
          expectedMcpInventory: inventory.digest,
        }),
      ).toMatchObject({
        status: "failed",
        error: { code: "mcp_inventory_changed" },
      });
      const oldRelease = await call(
        "queue-dispatch",
        "dispatch-original",
        replay,
        { queueOperationId },
      ).catch((error) => JSON.parse(error.stderr));
      expect(oldRelease).toMatchObject({
        code: expect.stringMatching(/policy_|conflict/),
      });
      expect(
        prompts.some(
          (body) =>
            body.includes("catalog-queue-message") ||
            body.includes("stale tool attempt"),
        ),
      ).toBe(false);
      const queueApproval = await approve(
        "queue-dispatch",
        "dispatch-updated",
        { queueOperationId },
      );
      const dispatched = JSON.parse(
        (
          await call("queue-dispatch", "dispatch-updated", queueApproval, {
            queueOperationId,
          })
        ).stdout,
      );
      expect(dispatched).toMatchObject({ status: "accepted" });
      await expect
        .poll(
          () =>
            owner.result(conversationId, dispatched.turnId).catch(() => null),
          { timeout: 20000 },
        )
        .toMatchObject({ status: "completed" });
      expect(
        prompts.filter((body) => body.includes("catalog-queue-message")),
      ).toHaveLength(1);
      for (const label of ["drift-during-call", "fresh-tool-call"]) {
        const grant = await approve("send", label);
        const receipt = JSON.parse((await call("send", label, grant)).stdout);
        if (label === "drift-during-call") {
          try {
            await expect
              .poll(() => requested.includes(label), {
                timeout: windows ? 30000 : 7500,
              })
              .toBe(true);
            await rm(`${stop}.changed`);
            await expect
              .poll(
                async () =>
                  (await observe().catch(() => null))?.capabilities
                    .definition_digest,
                { timeout: 15000 },
              )
              .toBe(inventory.capabilities.definition_digest);
          } finally {
            drift.resolve();
          }
        }
        await expect
          .poll(
            () =>
              owner.result(conversationId, receipt.turnId).catch(() => null),
            { timeout: 20000 },
          )
          .toMatchObject({ status: "completed" });
        expect(await readFile(`${stop}.calls`, "utf8").catch(() => "")).toBe(
          label === "fresh-tool-call" ? "status\n" : "",
        );
      }
      expect(
        prompts.some((body) =>
          body.includes("no matching MCP catalog approval"),
        ),
      ).toBe(true);
      expect(
        prompts.some((body) => body.includes("verified status response")),
      ).toBe(true);
      const commandArgs = { commandName: "compact" };
      const commandApproval = await approve(
        "command",
        "compact-with-inventory",
        commandArgs,
      );
      const command = JSON.parse(
        (
          await call(
            "command",
            "compact-with-inventory",
            commandApproval,
            commandArgs,
          )
        ).stdout,
      );
      expect(command).toMatchObject({
        status: "accepted",
        turnId: expect.any(String),
      });
      await expect
        .poll(
          async () => {
            const view = (await owner
              .result(conversationId, command.turnId)
              .catch(() => null)) as { status?: string } | null;
            return view?.status;
          },
          { timeout: 20000 },
        )
        .toMatch(/^(completed|failed)$/);
      const outcome = await owner.result(conversationId, command.turnId);
      expect(outcome, JSON.stringify(outcome)).toMatchObject({
        status: "completed",
        observed_usage: {
          responses: expect.arrayContaining([
            expect.objectContaining({ kind: "compaction" }),
          ]),
        },
      });
      await writeFile(stop, "");
      await expect
        .poll(() => owner.inspectConversationMcpReadiness(conversationId), {
          timeout: windows ? 30_000 : 12_000,
        })
        .toMatchObject({ state: "blocked", required: 1, connected: 0 });
      const denied = await call("send", "blocked-prompt").catch((error) =>
        JSON.parse(error.stderr),
      );
      expect(denied).toMatchObject({ code: "policy_denied" });
      expect(
        prompts.some(
          (body) =>
            body.includes("blocked-prompt") || body.includes("stale share"),
        ),
      ).toBe(false);
      expect(
        JSON.parse((await call("send", "ready-prompt", approved)).stdout),
      ).toEqual(accepted);

      await execute(sentinelPython, [
        "-c",
        `import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
d = s.save_draft(dict(schema_version=1, id="review-named-mcp", operation="conversation.mcp_reconnect",
    scope=dict(type="project", id="fixture-project"), rules=[dict(id="named-server", effect="REQUIRE_APPROVAL",
    independent_reviewer=True, reason="Review the exact named server and runtime.",
    when=dict(field="context.mcp_server_name", op="eq", value=sys.argv[2]))]), expected_generation=0)
s.publish("review-named-mcp", expected_generation=d["draft_generation"])`,
        join(root, "sentinel.sqlite3"),
        serverName,
      ]);
      const impact = JSON.parse(
        (await call("mcp-reconnect-impact", "", undefined, { serverName }))
          .stdout,
      );
      const reconnect = {
        serverName,
        expectedImpactDigest: impact.impact_digest,
      };
      const beforeReconnect = await readFile(starts, "utf8");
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
        name: "reconnect_named_mcp_server",
        arguments: {
          conversationId,
          operationId: "recover-tools",
          ...reconnect,
        },
      });
      expect(pending).toMatchObject({
        isError: true,
        structuredContent: { code: "policy_approval_required" },
      });
      const reconnectApproval = (
        pending.structuredContent as { approvalId: string }
      ).approvalId;
      await review(reconnectApproval);
      expect(await readFile(starts, "utf8")).toBe(beforeReconnect);
      expect(
        await call("mcp-reconnect", "recover-tools", undefined, {
          ...reconnect,
          expectedImpactDigest: "0".repeat(64),
          approvalId: reconnectApproval,
        }).catch((error) => JSON.parse(error.stderr)),
      ).toMatchObject({ code: "mcp_impact_changed" });
      await rm(stop);
      await writeFile(join(root, "lose-reconnect-reply"), "");
      const reconnected = JSON.parse(
        (
          await call("mcp-reconnect", "recover-tools", undefined, {
            ...reconnect,
            approvalId: reconnectApproval,
          })
        ).stdout,
      );
      expect(reconnected).toMatchObject({
        status: "completed",
        result: {
          server_name: serverName,
          impact_digest: impact.impact_digest,
          scope: "server",
          selection_preserved: true,
        },
      });
      await expect
        .poll(() => owner.inspectConversationMcpReadiness(conversationId), {
          timeout: windows ? 30_000 : 12_000,
        })
        .toMatchObject({
          state: "ready",
          required: 1,
          connected: 1,
          snapshot: ready.snapshot,
        });
      expect(await readFile(starts, "utf8")).toBe(
        `${beforeReconnect}initialized\n`,
      );
      expect(
        JSON.parse(
          (await call("mcp-reconnect", "recover-tools", undefined, reconnect))
            .stdout,
        ),
      ).toEqual(reconnected);
      expect(await readFile(starts, "utf8")).toBe(
        `${beforeReconnect}initialized\n`,
      );

      const before = (await owner.inspect(conversationId)) as {
        session_ref: {
          native_session_id: string;
          recovery: { connection_ref: { runtime_ref: object } };
        };
      };
      const runtime = before.session_ref.recovery.connection_ref.runtime_ref;
      await execute(python, [
        "-c",
        `import asyncio, json, sys
from conversation_manager import StandaloneLauncher
asyncio.run(StandaloneLauncher(sys.argv[1]).terminate(json.loads(sys.argv[2]), operation_id="stop-before-resume"))`,
        join(root, "orchestration", "conversations"),
        JSON.stringify(runtime),
      ]);
      const requestsBeforeResume = prompts.length;
      const restoreApproval = await approve("resume", "replace-worker");
      const restored = JSON.parse(
        (await call("resume", "replace-worker", restoreApproval)).stdout,
      );
      expect(restored).toMatchObject({ status: "completed", conversationId });
      const after = (await owner.inspect(conversationId)) as typeof before;
      expect(after.session_ref.native_session_id).toBe(
        before.session_ref.native_session_id,
      );
      expect(after.session_ref.recovery.connection_ref.runtime_ref).not.toEqual(
        runtime,
      );
      const restoredReadiness =
        await owner.inspectConversationMcpReadiness(conversationId);
      expect(restoredReadiness).toMatchObject({
        state: "ready",
        required: 1,
        connected: 1,
      });
      expect(restoredReadiness).not.toMatchObject({ snapshot: ready.snapshot });
      expect(
        await call(
          "mcp-reconnect",
          "old-owner-reconnect",
          undefined,
          reconnect,
        ).catch((error) => JSON.parse(error.stderr)),
      ).toMatchObject({ code: "mcp_impact_changed" });
      expect(
        JSON.parse(
          (await call("mcp-reconnect", "recover-tools", undefined, reconnect))
            .stdout,
        ),
      ).toEqual(reconnected);
      expect(
        await owner.send({
          conversationId,
          operationId: "old-owner-proof",
          text: "old-owner-proof",
          expectedMcpSnapshot: ready.snapshot,
        }),
      ).toMatchObject({
        status: "failed",
        error: { code: "mcp_snapshot_changed" },
      });
      expect(await owner.result(conversationId, accepted.turnId)).toMatchObject(
        { status: "completed" },
      );
      expect(
        JSON.parse(
          (await call("resume", "replace-worker", restoreApproval)).stdout,
        ),
      ).toEqual(restored);
      expect(prompts).toHaveLength(requestsBeforeResume);
      const newApproval = await approve("send", "restored-prompt");
      const sent = JSON.parse(
        (await call("send", "restored-prompt", newApproval)).stdout,
      );
      await expect
        .poll(
          () => owner.result(conversationId, sent.turnId).catch(() => null),
          { timeout: windows ? 30_000 : 12_000 },
        )
        .toMatchObject({ status: "completed" });

      const other = await start("second-conversation-shares-open-code");
      expect(await owner.inspect(other)).toMatchObject({
        session_ref: {
          recovery: {
            connection_ref: after.session_ref.recovery.connection_ref,
          },
        },
      });
      const otherReadiness = await owner.inspectConversationMcpReadiness(other);
      const shared = JSON.parse(
        (await call("mcp-reconnect-impact", "", undefined, { serverName }))
          .stdout,
      );
      expect([...shared.affected_conversation_ids].sort()).toEqual(
        [conversationId, other].sort(),
      );
      const sharedRequest = {
        serverName,
        expectedImpactDigest: shared.impact_digest,
      };
      const beforeShared = await readFile(starts, "utf8");
      const modelCalls = prompts.length;
      const anchorApproval = await approve(
        "mcp-reconnect",
        "shared-reconnect",
        sharedRequest,
      );
      const otherPending = await call(
        "mcp-reconnect",
        "shared-reconnect",
        undefined,
        {
          ...sharedRequest,
          approvals: [{ conversationId, approvalId: anchorApproval }],
        },
      ).catch((error) => JSON.parse(error.stderr));
      expect(otherPending).toMatchObject({
        code: "policy_approval_required",
        approvalId: expect.any(String),
        message: expect.stringContaining(other),
      });
      expect(otherPending.approvalId).not.toBe(anchorApproval);
      expect(await readFile(starts, "utf8")).toBe(beforeShared);
      await review(otherPending.approvalId);
      const sharedReceipt = JSON.parse(
        (
          await call("mcp-reconnect", "shared-reconnect", undefined, {
            ...sharedRequest,
            approvals: [
              { conversationId, approvalId: anchorApproval },
              { conversationId: other, approvalId: otherPending.approvalId },
            ],
          })
        ).stdout,
      );
      expect(sharedReceipt).toMatchObject({
        status: "completed",
        result: {
          affected_conversation_ids: shared.affected_conversation_ids,
          scope: "server",
          selection_preserved: true,
        },
      });
      expect(await readFile(starts, "utf8")).toBe(
        `${beforeShared}initialized\n`,
      );
      expect(await owner.inspectConversationMcpReadiness(other)).toEqual(
        otherReadiness,
      );
      expect(
        await owner.inspectConversationMcpReadiness(conversationId),
      ).toEqual(restoredReadiness);
      expect(
        JSON.parse(
          (
            await call(
              "mcp-reconnect",
              "shared-reconnect",
              undefined,
              sharedRequest,
            )
          ).stdout,
        ),
      ).toEqual(sharedReceipt);
      expect(await readFile(starts, "utf8")).toBe(
        `${beforeShared}initialized\n`,
      );
      expect(prompts).toHaveLength(modelCalls);
      const foreign = await start(
        "unowned-affected-conversation",
        "other-conductor-scope",
      );
      expect(await owner.inspect(foreign)).toMatchObject({
        session_ref: {
          recovery: {
            connection_ref: after.session_ref.recovery.connection_ref,
          },
        },
      });
      expect(
        await call("mcp-reconnect-impact", "", undefined, { serverName }).catch(
          (error) => JSON.parse(error.stderr),
        ),
      ).toMatchObject({ code: "not_found" });
      expect(await readFile(starts, "utf8")).toBe(
        `${beforeShared}initialized\n`,
      );
      const beforeEnrolled = await readFile(starts, "utf8");
      const betaScope = scopeFor("other-conductor-scope");
      const { stdout: betaCredentials } = await execute(sentinelPython, [
        "-c",
        `import json,sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
policy = s.get_policy("review-named-mcp")["draft"]
policy.update(id="review-named-mcp-beta", scope=dict(type="project", id="beta-project"))
draft = s.save_draft(policy)
s.publish(policy["id"], expected_generation=draft["draft_generation"])
print(json.dumps(dict(client=s.issue_credential("beta-project", "beta-client", "client")["token"],
  operator=s.issue_credential("beta-project", "beta-reviewer", "operator")["token"])))`,
        join(root, "sentinel.sqlite3"),
      ]);
      const beta = JSON.parse(betaCredentials);
      await writeConfig({
        ...localConfig,
        cross_scope_pools: [
          {
            cwd: workspace,
            members: {
              [conversationId]: scope,
              [other]: scope,
              [foreign]: betaScope,
            },
            scopes: {
              [scope]: {
                project_id: "fixture-project",
                token: sentinel.operator,
              },
              [betaScope]: { project_id: "beta-project", token: beta.operator },
            },
          },
        ],
      });
      const enrolled = JSON.parse(
        (await call("mcp-reconnect-impact", "", undefined, { serverName }))
          .stdout,
      );
      expect(enrolled.affected_conversation_scopes).toEqual(
        expect.arrayContaining([
          {
            conversation_id: foreign,
            scope: betaScope,
            project_id: "beta-project",
          },
          {
            conversation_id: conversationId,
            scope,
            project_id: "fixture-project",
          },
        ]),
      );
      const enrolledRequest = {
        serverName,
        expectedImpactDigest: enrolled.impact_digest,
      };
      expect(
        await call(
          "mcp-reconnect",
          "enrolled-reconnect",
          undefined,
          enrolledRequest,
        ).catch((error) => JSON.parse(error.stderr)),
      ).toMatchObject({ code: "mcp_reconnect_scope" });
      await participant.connect(
        new StdioClientTransport({
          command: process.execPath,
          args: [
            fileURLToPath(
              new URL("../packages/mcps/dist/index.js", import.meta.url),
            ),
          ],
          env: {
            ...env,
            CONDUCTOR_AUTHORITY: "other-conductor-scope",
            CONDUCTOR_SENTINEL_PROJECT: "beta-project",
            CONDUCTOR_SENTINEL_ACTOR: "beta-client",
            CONDUCTOR_SENTINEL_TOKEN: beta.client,
          },
        }),
      );
      const peer = {
        ...enrolledRequest,
        conversationId: foreign,
        initiatorConversationId: conversationId,
        operationId: "enrolled-reconnect",
      };
      const peerPending = await participant.callTool({
        name: "authorize_named_mcp_reconnect",
        arguments: peer,
      });
      expect(peerPending).toMatchObject({
        isError: true,
        structuredContent: { code: "policy_approval_required" },
      });
      const peerApproval = (
        peerPending.structuredContent as { approvalId: string }
      ).approvalId;
      const refusedReview = await fetch(
        `${sentinel.url}/v1/approvals/${peerApproval}/review`,
        {
          method: "POST",
          headers: {
            authorization: `Bearer ${sentinel.operator}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({ resolution: "approved" }),
        },
      );
      expect([403, 404]).toContain(refusedReview.status);
      await refusedReview.body?.cancel();
      await review(peerApproval, beta.operator);
      const peerGrant = await participant.callTool({
        name: "authorize_named_mcp_reconnect",
        arguments: { ...peer, approvalId: peerApproval },
      });
      expect(peerGrant).toMatchObject({
        structuredContent: {
          conversationId: foreign,
          decisionId: expect.any(String),
        },
      });
      const withPeer = {
        ...enrolledRequest,
        decisions: [peerGrant.structuredContent],
      };
      const localApproval = await approve(
        "mcp-reconnect",
        "enrolled-reconnect",
        withPeer,
      );
      const anotherApproval = await approve(
        "mcp-reconnect",
        "enrolled-reconnect",
        {
          ...withPeer,
          approvals: [{ conversationId, approvalId: localApproval }],
        },
      );
      const complete = {
        ...withPeer,
        approvals: [
          { conversationId, approvalId: localApproval },
          { conversationId: other, approvalId: anotherApproval },
        ],
      };
      expect(
        await call("mcp-reconnect", "enrolled-reconnect", undefined, {
          ...complete,
          decisions: [
            { conversationId: foreign, decisionId: "substituted-decision" },
          ],
        }).catch((error) => JSON.parse(error.stderr)),
      ).toMatchObject({ code: "shared_process_policy_denied" });
      expect(await readFile(starts, "utf8")).toBe(beforeEnrolled);
      const enrolledReceipt = JSON.parse(
        (await call("mcp-reconnect", "enrolled-reconnect", undefined, complete))
          .stdout,
      );
      expect(enrolledReceipt).toMatchObject({
        status: "completed",
        result: {
          affected_conversation_scopes: enrolled.affected_conversation_scopes,
          selection_preserved: true,
        },
      });
      await writeConfig(localConfig);
      expect(
        await call("mcp-reconnect-impact", "", undefined, { serverName }).catch(
          (error) => JSON.parse(error.stderr),
        ),
      ).toMatchObject({ code: "shared_process_scope" });
      expect(
        JSON.parse(
          (
            await call(
              "mcp-reconnect",
              "enrolled-reconnect",
              undefined,
              enrolledRequest,
            )
          ).stdout,
        ),
      ).toEqual(enrolledReceipt);
      expect(await readFile(starts, "utf8")).toBe(
        `${beforeEnrolled}initialized\n`,
      );
      expect(prompts).toHaveLength(modelCalls);
    } finally {
      await participant.close();
      hold.resolve();
      drift.resolve();
      await mcp.close();
      lines.close();
      fixture.stdin.end();
      const code = await exited;
      provider.closeAllConnections();
      await new Promise<void>((resolve) => provider.close(() => resolve()));
      await sentinel.close();
      await rm(root, { recursive: true, force: true });
      expect(code).toBe(0);
    }
  },
  windows ? 720_000 : 90_000,
);
