import { mkdir, mkdtemp, rm, symlink, writeFile } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { Client } from "@modelcontextprotocol/client";
import { StdioClientTransport } from "@modelcontextprotocol/client/stdio";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { ManagerHost } from "../packages/integrations/manager-suite/dist/index.js";
import { ConversationService } from "../packages/orchestration/conversation/dist/index.js";
import { OperationManagement } from "../packages/orchestration/operation-management/dist/index.js";
import { conversationOperations } from "../packages/orchestration/operation-management/dist/sources.js";

type Request = {
  method: string;
  token: string;
  name: string;
  request_id: string;
  arguments: {
    operation_id?: string;
    conversation_id?: string;
    turn_id?: string;
    concurrent?: boolean;
  };
};

const start = {
  operationId: "launch",
  provider: "codex",
  environmentId: "fixture-environment",
  cwd: ".",
} as const;
const send = {
  operationId: "message",
  conversationId: "conversation-1",
  text: "Hello",
};

describe.skipIf(process.platform === "win32")(
  "local conversation service over host IPC",
  () => {
    let root: string;
    let workspace: string;
    let descriptor: string;
    let server: ReturnType<typeof createServer>;
    let service: ConversationService | undefined;
    let calls: Request[];
    let receipts: Map<string, { operation: object; sdk_evidence?: object }>;
    let loseReply: Set<string>;
    let leaveUnconfirmed: boolean;
    let sendEvidenceOnly: boolean;
    let lookupsUnavailable: boolean;
    let activeLaunches: number;
    let peakLaunches: number;
    let advertiseTerminals: boolean;

    beforeEach(async () => {
      root = await mkdtemp(join(tmpdir(), "conductor-chat-"));
      workspace = join(root, "workspace");
      await mkdir(workspace);
      descriptor = join(root, "connection.json");
      const socket = join(root, "orchestration.sock");
      await writeFile(
        descriptor,
        JSON.stringify({
          protocol: "orchestration-mcp/host-1",
          socket,
          token: "fixture-token",
        }),
        { mode: 0o600 },
      );

      calls = [];
      receipts = new Map();
      loseReply = new Set();
      leaveUnconfirmed = false;
      sendEvidenceOnly = false;
      lookupsUnavailable = false;
      activeLaunches = 0;
      peakLaunches = 0;
      advertiseTerminals = false;
      server = createServer((peer) => {
        peer.setEncoding("utf8");
        let buffer = "";
        peer.on("data", (chunk: string) => {
          buffer += chunk;
          if (!buffer.endsWith("\n")) return;
          const request = JSON.parse(buffer) as Request;
          calls.push(request);
          const key = request.arguments.operation_id ?? "";
          const reply = (result: unknown) =>
            peer.end(`${JSON.stringify({ result })}\n`);
          if (request.method === "tools/list") {
            reply(
              advertiseTerminals
                ? [
                    "start_terminal_execution",
                    "inspect_terminal_execution",
                    "read_terminal_output",
                    "stop_terminal_execution",
                  ].map((name) => ({ name }))
                : [],
            );
            return;
          }
          switch (request.name) {
            case "start_terminal_execution":
            case "start_conversation":
            case "send_conversation_message": {
              const receipt = {
                operation_id: key,
                child_operation_id: `manager-${key}`,
                status: "completed",
                result:
                  request.name === "start_terminal_execution"
                    ? { execution_id: `terminal-${key}` }
                    : request.name === "start_conversation"
                      ? { conversation_id: "conversation-1", reference: {} }
                      : {
                          operation_id: `manager-${key}`,
                          status: "accepted",
                          result: { turn_id: "turn-1" },
                        },
              };
              if (!leaveUnconfirmed) {
                receipts.set(
                  key,
                  request.name === "send_conversation_message" &&
                    sendEvidenceOnly
                    ? {
                        operation: {
                          ...receipt,
                          status: "uncertain",
                          result: null,
                        },
                        sdk_evidence: receipt.result,
                      }
                    : { operation: receipt },
                );
              }
              if (loseReply.has(request.name)) peer.destroy();
              else if (request.arguments.concurrent) {
                peakLaunches = Math.max(peakLaunches, ++activeLaunches);
                setTimeout(() => {
                  activeLaunches--;
                  reply(receipt);
                }, 30);
              } else reply(receipt);
              break;
            }
            case "inspect_terminal_execution":
              reply({ lifecycle: "running" });
              break;
            case "read_terminal_output":
              reply({
                data: { encoding: "base64", data: "b2s=" },
                next_offset: 2,
              });
              break;
            case "stop_terminal_execution":
              reply({
                operation_id: key,
                child_operation_id: `manager-${key}`,
                status: "completed",
                result: { lifecycle: "stopped" },
              });
              break;
            case "inspect_execution_operation": {
              if (lookupsUnavailable) {
                const failure = {
                  error: {
                    code: "host_unavailable",
                    message: "Host unavailable",
                  },
                };
                peer.end(`${JSON.stringify(failure)}\n`);
                break;
              }
              const receipt = receipts.get(key);
              if (receipt) reply(receipt);
              else {
                const failure = {
                  error: { code: "not_found", message: "Unknown operation" },
                };
                peer.end(`${JSON.stringify(failure)}\n`);
              }
              break;
            }
            case "list_execution_agents":
              reply({ agents: [{ environment_id: "fixture-environment" }] });
              break;
            case "inspect_conversation":
              reply({ active_turn: "turn-1" });
              break;
            case "read_conversation_events":
              reply({
                events: [{ kind: "turn.completed", turn_id: "turn-1" }],
              });
              break;
            case "get_conversation_result":
              reply({ status: "completed", final_text: "Hello" });
              break;
            default:
              peer.destroy();
          }
        });
      });
      await new Promise<void>((resolve, reject) => {
        server.once("error", reject);
        server.listen(socket, resolve);
      });
    });

    afterEach(async () => {
      service?.close();
      service = undefined;
      await new Promise<void>((resolve, reject) => {
        server.close((error) => (error ? reject(error) : resolve()));
      });
      await rm(root, { recursive: true, force: true });
    });

    async function openService(authority?: string) {
      const owner = await ManagerHost.connect(descriptor, 2_000);
      service = await ConversationService.open({
        owner,
        workspace,
        stateDirectory: join(root, "conductor"),
        authority,
      });
      return service;
    }

    it("recovers the same conversation and turn after both replies are dropped", async () => {
      loseReply.add("start_conversation");
      loseReply.add("send_conversation_message");
      sendEvidenceOnly = true;
      const local = await openService();
      expect(await local.listTargets("codex")).toEqual({
        agents: [{ environment_id: "fixture-environment" }],
      });
      const launched = await local.start(start);
      expect(launched.status).toBe("uncertain");
      local.close();
      service = undefined;

      const recovered = await openService();
      expect(await recovered.start(start)).toMatchObject({
        status: "completed",
        conversationId: "conversation-1",
        ownerOperationId: launched.ownerOperationId,
      });
      const sent = await recovered.send(send);
      expect(sent.status).toBe("uncertain");
      recovered.close();
      service = undefined;

      const reopened = await openService();
      expect(await reopened.inspectOperation(send.operationId)).toMatchObject({
        status: "accepted",
        turnId: "turn-1",
        ownerOperationId: sent.ownerOperationId,
      });
      expect(await reopened.send(send)).toMatchObject({
        status: "accepted",
        turnId: "turn-1",
      });
      expect(await reopened.inspect(send.conversationId)).toEqual({
        active_turn: "turn-1",
      });
      expect(await reopened.events(send.conversationId)).toMatchObject({
        events: [{ turn_id: "turn-1" }],
      });
      expect(await reopened.result(send.conversationId, "turn-1")).toEqual({
        status: "completed",
        final_text: "Hello",
      });
      expect(
        calls.filter((call) => call.name === "start_conversation"),
      ).toHaveLength(1);
      expect(
        calls.filter((call) => call.name === "send_conversation_message"),
      ).toHaveLength(1);
      expect(
        calls.every(
          (call) =>
            call.method === "tools/call" && call.token === "fixture-token",
        ),
      ).toBe(true);
      expect(
        calls.some((call) => call.request_id === sent.ownerOperationId),
      ).toBe(false);
    });

    it("leaves an unconfirmed key inspectable and rejects changed intent", async () => {
      leaveUnconfirmed = true;
      loseReply.add("start_conversation");
      const local = await openService();
      await local.start(start);
      expect(await local.start(start)).toMatchObject({ status: "uncertain" });
      lookupsUnavailable = true;
      expect(await local.inspectOperation(start.operationId)).toMatchObject({
        status: "uncertain",
        error: { code: "host_unavailable" },
      });
      await expect(
        local.start({ ...start, title: "Changed" }),
      ).rejects.toMatchObject({ code: "conflict" });
      expect(
        calls.filter((call) => call.name === "start_conversation"),
      ).toHaveLength(1);
    });

    it("deduplicates concurrent admission and rejects scope and symlink escapes", async () => {
      const local = await openService();
      const outcomes = await Promise.all([
        local.start(start),
        local.start(start),
      ]);
      expect(outcomes.map((row) => row.ownerOperationId)).toEqual([
        outcomes[0]?.ownerOperationId,
        outcomes[0]?.ownerOperationId,
      ]);
      expect(
        calls.filter((call) => call.name === "start_conversation"),
      ).toHaveLength(1);

      await symlink(root, join(workspace, "outside"));
      expect(() =>
        local.start({ ...start, operationId: "outside", cwd: ".." }),
      ).toThrow(/outside/);
      await expect(
        local.start({ ...start, operationId: "symlink", cwd: "outside" }),
      ).rejects.toMatchObject({
        code: "workspace_scope",
      });
      const initialCalls = calls.length;
      for (const store of [root, join(workspace, "outside")]) {
        await expect(
          local.start({
            ...start,
            operationId: "other-library",
            resources: {
              mcp: [{ store, publisher: "example", server: "tools" }],
            },
          }),
        ).rejects.toMatchObject({ code: "resource_scope" });
      }
      expect(calls).toHaveLength(initialCalls);
      local.close();
      service = undefined;
      const other = await openService("different-scope");
      const before = calls.length;
      await expect(other.send(send)).rejects.toMatchObject({
        code: "not_found",
      });
      expect(() => other.events(send.conversationId)).toThrow(
        /belongs to this scope/,
      );
      expect(calls).toHaveLength(before);
    });

    it("preserves a recorded key when the host's identity changes", async () => {
      const local = await openService();
      await local.start(start);
      local.close();
      service = undefined;
      await writeFile(
        descriptor,
        JSON.stringify({
          protocol: "orchestration-mcp/host-1",
          socket: join(root, "orchestration.sock"),
          token: "replacement-token",
        }),
      );
      const replacement = await openService();
      await expect(replacement.start(start)).rejects.toMatchObject({
        code: "owner_changed",
      });
      expect(calls).toHaveLength(1);
    });
    it("uses advertised terminal tools through the MCP client and denies foreign executions", async () => {
      advertiseTerminals = true;
      const client = new Client({
        name: "terminal-mcp-fixture",
        version: "1.0.0",
      });
      try {
        await client.connect(
          new StdioClientTransport({
            command: process.execPath,
            args: [
              fileURLToPath(
                new URL("../packages/mcps/dist/index.js", import.meta.url),
              ),
            ],
            env: {
              CONDUCTOR_MANAGER_DESCRIPTOR: descriptor,
              CONDUCTOR_WORKSPACE: workspace,
              CONDUCTOR_STATE_DIR: join(root, "state"),
            },
          }),
        );
        expect(
          (await client.listTools()).tools.map(({ name }) => name),
        ).toEqual(
          expect.arrayContaining([
            "start_terminal_execution",
            "inspect_terminal_execution",
            "read_terminal_output",
            "stop_terminal_execution",
          ]),
        );
        expect(
          (await client.listTools()).tools.map(({ name }) => name),
        ).not.toContain("delegate_conversation_task");
        const initial = await client.callTool({
          name: "start_terminal_execution",
          arguments: { ...start, operationId: "native-mcp", profile: "work" },
        });
        const executionId = initial.structuredContent?.executionId;
        expect(executionId).toEqual(expect.any(String));
        expect(
          await client.callTool({
            name: "read_terminal_output",
            arguments: { executionId, fromOffset: 0 },
          }),
        ).toMatchObject({ structuredContent: { next_offset: 2 } });
        const observed = calls.length;
        expect(
          await client.callTool({
            name: "stop_terminal_execution",
            arguments: {
              executionId: "another-terminal",
              operationId: "denied-native",
            },
          }),
        ).toMatchObject({
          isError: true,
          structuredContent: { code: "not_found" },
        });
        expect(calls).toHaveLength(observed);
        expect(
          await client.callTool({
            name: "stop_terminal_execution",
            arguments: { executionId, operationId: "stop-native" },
          }),
        ).toMatchObject({
          structuredContent: { executionId, status: "completed" },
        });
      } finally {
        await client.close();
      }
    });

    it("admits bounded parallel launches and records native ownership across restart", async () => {
      const local = await openService();
      const conversation = {
        mode: "conversation",
        provider: "codex",
        environmentId: "fixture",
        cwd: ".",
      } as const;
      const native = {
        mode: "native",
        provider: "codex",
        profile: "work",
        environmentId: "fixture",
        cwd: ".",
      } as const;
      const input = {
        operationId: "parallel-launch",
        concurrency: 2,
        launches: [conversation, native, { ...conversation, cwd: ".." }],
      };
      const first = await local.startParallel(input);
      expect(peakLaunches).toBe(2);
      expect(first.batch).toMatchObject({ status: "completed" });
      expect(first.members.map((member) => member.status)).toEqual([
        "completed",
        "completed",
        "failed",
      ]);
      const executionId = first.members[1]?.executionId;
      if (!executionId) throw new Error("Expected a native execution binding.");
      local.close();
      service = undefined;

      const reopened = await openService();
      expect(await reopened.startParallel(input)).toEqual(first);
      expect(await reopened.inspectOperation(input.operationId)).toMatchObject({
        memberOperationIds: first.members.map((member) => member.operationId),
      });
      expect(await reopened.inspectNative(executionId)).toEqual({
        lifecycle: "running",
      });
      expect(await reopened.nativeOutput(executionId)).toMatchObject({
        next_offset: 2,
      });
      const operations = new OperationManagement({
        directory: root,
        scope: "activity:native",
        sources: [conversationOperations(reopened)],
      });
      try {
        const member = operations
          .list({ kind: "conversation" })
          .operations.find((view) =>
            view.links.some(
              ({ target }) =>
                target.kind === "native_execution" && target.id === executionId,
            ),
          );
        if (!member) throw new Error("Expected the native execution member.");
        const request = {
          id: member.id,
          key: "stop",
          expectedRevision: member.revision,
        };
        expect(await operations.cancel(request)).toMatchObject({
          receipt: { state: "acknowledged" },
          operation: { settled: false, ownerState: "running" },
        });
        expect(await operations.cancel(request)).toMatchObject({
          receipt: { state: "acknowledged" },
        });
        expect(
          calls.filter(({ name }) => name === "stop_terminal_execution"),
        ).toHaveLength(1);
      } finally {
        operations.close();
      }
      expect(
        calls.filter((call) => call.name.startsWith("start_")),
      ).toHaveLength(2);
    });
  },
);
