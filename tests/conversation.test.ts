import { execFile, execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdir, mkdtemp, realpath, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { Client } from "@modelcontextprotocol/client";
import { StdioClientTransport } from "@modelcontextprotocol/client/stdio";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  SentinelPolicy,
  SentinelPolicyError,
} from "../packages/core/operations/dist/sentinel.js";
import { ManagerHost } from "../packages/integrations/manager-suite/dist/index.js";
import {
  ConversationError,
  ConversationService,
  type StartConversation,
} from "../packages/orchestration/conversation/dist/index.js";
import {
  hash,
  openWorkspaceScope,
} from "../packages/orchestration/conversation/dist/scope.js";
import { OperationManagement } from "../packages/orchestration/operation-management/dist/index.js";
import { conversationOperations } from "../packages/orchestration/operation-management/dist/sources.js";
import { managerFixture } from "./fixtures/manager-ipc.js";
import {
  cleanIntegrationFixture,
  sentinelPython,
  startSentinel,
} from "./fixtures/sentinel.js";

const runProcess = promisify(execFile);

type Request = {
  method: string;
  token: string;
  name: string;
  request_id: string;
  arguments: {
    operation_id?: string;
    environment_id?: string;
    conversation_id?: string;
    agent_id?: string;
    process_id?: string;
    turn_id?: string;
    expected_turn_id?: string;
    concurrent?: boolean;
    model?: string;
    args?: string[];
    max_age_seconds?: number;
    quota_evidence?: { fingerprint: string; max_age_seconds: number };
    expected_model?: string;
    expected_quota?: { fingerprint: string; max_age_seconds: number };
    admission_scope?: string;
    required_turn_evidence?: string;
    queue_id?: string;
    expected_revision?: number;
    text?: string;
    cursor?: number;
    limit?: number;
    include_transcript?: boolean;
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

describe(
  "local conversation service over host IPC",
  process.platform === "win32" ? { timeout: 120_000 } : {},
  () => {
    let root: string;
    let workspace: string;
    let descriptor: string;
    let server: ReturnType<typeof managerFixture>;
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
    let budgetObservation: unknown;
    let startupObservations: Map<string, Record<string, unknown>>;
    let profileLaunchModel: string;
    let lastQuotaEvidence: Request["arguments"]["quota_evidence"];
    let invalidateNativeQuota: boolean;
    let observedTurnModel: string | null;
    let changeModelBeforeSend: boolean;
    let turnQuotaObservation: unknown;
    let commandQuotaRoute: "session" | "unsupported";
    let queueReady: boolean;
    let queueRevision: number;
    let dropQueueBeforeReceipt: boolean;
    let refuseQueuedPayer: boolean;
    let guardedQueue: {
      queue_id: string;
      admission_scope: string | undefined;
      required_turn_evidence?: string;
      expires_at?: string;
      status?: "expired";
      text_digest: string;
    };

    const reading = (remaining: number, allowed: boolean) => ({
      schema: "agent-manager/budget-1",
      provider: "codex",
      environment_id: "fixture-environment",
      scope: "provider-account",
      observed_at: Date.now() / 1000,
      cwd: workspace,
      selected_model: "fixture-model",
      status: "ok",
      ordinary_usage_allowed: allowed,
      buckets: [
        {
          id: "codex:primary",
          kind: "allowance",
          unit: "percent",
          status: "available",
          remaining,
          remaining_percent: remaining,
          resets_at: null,
          scope: {},
        },
      ],
    });

    beforeEach(async () => {
      root = await mkdtemp(join(await realpath(tmpdir()), "conductor-chat-"));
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
      budgetObservation = undefined;
      startupObservations = new Map();
      profileLaunchModel = "fixture-model";
      lastQuotaEvidence = undefined;
      invalidateNativeQuota = false;
      observedTurnModel = null;
      changeModelBeforeSend = false;
      turnQuotaObservation = undefined;
      commandQuotaRoute = "unsupported";
      queueReady = false;
      queueRevision = 2;
      dropQueueBeforeReceipt = false;
      refuseQueuedPayer = false;
      guardedQueue = {
        queue_id: "",
        admission_scope: undefined,
        text_digest: "",
      };
      server = managerFixture({
        socket,
        onRequest(peer, buffer) {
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
            case "inspect_conversation_command_effect":
              reply({ effect: "turn", quota_route: commandQuotaRoute });
              break;
            case "start_terminal_execution":
            case "start_conversation":
            case "run_conversation_command":
            case "send_conversation_message": {
              if (
                request.name === "send_conversation_message" &&
                request.arguments.expected_model &&
                changeModelBeforeSend
              ) {
                reply({
                  operation_id: key,
                  child_operation_id: `manager-${key}`,
                  status: "failed",
                  error: {
                    code: "model_changed",
                    message: "The model changed.",
                  },
                });
                break;
              }
              if (
                request.name === "start_terminal_execution" &&
                request.arguments.quota_evidence
              ) {
                expect(request.arguments.quota_evidence).toEqual(
                  lastQuotaEvidence,
                );
                if (invalidateNativeQuota) {
                  reply({
                    operation_id: key,
                    child_operation_id: `manager-${key}`,
                    status: "failed",
                    error: {
                      code: "quota_evidence_changed",
                      message:
                        "The owner observed a quota change before launch.",
                    },
                  });
                  break;
                }
              }
              const receipt = {
                operation_id: key,
                child_operation_id: `manager-${key}`,
                status: "completed",
                ...(request.name === "run_conversation_command"
                  ? {
                      tool: request.name,
                      target_id: request.arguments.conversation_id,
                    }
                  : {}),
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
                from_offset: 0,
                next_offset: 2,
                producer_head: 2,
                has_more: false,
                gap: false,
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
            case "read_conversation_background_agent":
              reply({
                agent_id: request.arguments.agent_id,
                transcript: "Retained child evidence",
              });
              break;
            case "read_conversation_background_process":
              reply({
                process_id: request.arguments.process_id,
                output: "Retained output",
              });
              break;
            case "inspect_background_stop_target":
              expect(request.method).toBe("owner/background-stop");
              reply({
                ...request.arguments,
                process_revision: `sha256:${"a".repeat(64)}`,
                conversation_reference_digest: `sha256:${"b".repeat(64)}`,
                tool_fingerprint: "f".repeat(64),
                provider: "codex",
                environment_id: "work",
                cwd: workspace,
              });
              break;
            case "stop_conversation_background_process": {
              expect(request.method).toBe("owner/background-stop");
              const receipt = {
                operation_id: key,
                child_operation_id: `manager-${key}`,
                status: "completed",
                tool: request.name,
                target_id: request.arguments.conversation_id,
                result: {
                  operation_id: `manager-${key}`,
                  status: "completed",
                  result: { terminated: true },
                },
              };
              receipts.set(key, { operation: receipt });
              if (loseReply.has(request.name)) peer.destroy();
              else reply(receipt);
              break;
            }
            case "close_conversation": {
              const receipt = {
                operation_id: key,
                child_operation_id: `manager-${key}`,
                tool: request.name,
                target_id: request.arguments.conversation_id,
                status: "completed",
                result: { operation_id: `manager-${key}`, status: "accepted" },
              };
              receipts.set(key, { operation: receipt });
              reply(receipt);
              break;
            }
            case "steer_conversation": {
              const child = `manager-${key}`;
              const operation = {
                operation_id: key,
                child_operation_id: child,
                tool: request.name,
                target_id: request.arguments.conversation_id,
                status: "completed",
                result: {
                  operation_id: child,
                  status: "completed",
                  result: {
                    delivery: "steer",
                    turn_id: request.arguments.expected_turn_id,
                    input_id: child,
                  },
                },
              };
              receipts.set(key, { operation });
              const field = request.arguments.text;
              if (field === "missing") {
                reply({
                  ...operation,
                  result: { operation_id: child, status: "completed" },
                });
              } else if (
                field === "turn_id" ||
                field === "input_id" ||
                field === "delivery"
              ) {
                reply({
                  ...operation,
                  result: {
                    ...operation.result,
                    result: {
                      ...operation.result.result,
                      [field]: "different",
                    },
                  },
                });
              } else reply(operation);
              break;
            }
            case "cancel_conversation_turn": {
              const receipt = {
                operation_id: key,
                child_operation_id: `manager-${key}`,
                tool: request.name,
                target_id: request.arguments.conversation_id,
                status: "completed",
                result: {
                  operation_id: `manager-${key}`,
                  status: "accepted",
                  result: {
                    turn_id: request.arguments.turn_id,
                    cancellation_observed: false,
                  },
                },
              };
              receipts.set(key, { operation: receipt });
              reply(receipt);
              break;
            }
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
            case "list_budgets":
              reply({
                budgets:
                  budgetObservation === undefined ? [] : [budgetObservation],
              });
              break;
            case "inspect_conversation_launch_quota": {
              const data = (startupObservations.get(
                request.arguments.environment_id ?? "",
              ) ?? budgetObservation) as Record<string, unknown> | undefined;
              const { max_age_seconds, model } = request.arguments;
              const observation = data && {
                ...data,
                cwd: workspace,
                selected_model: model ?? profileLaunchModel,
                ordinary_usage_allowed: data.ordinary_usage_allowed ?? true,
              };
              reply({
                observation: observation ?? null,
                evidence: observation
                  ? { fingerprint: hash(observation), max_age_seconds }
                  : null,
              });
              break;
            }
            case "inspect_terminal_launch_quota": {
              const { args, max_age_seconds } = request.arguments;
              if (args?.[0] === "--config") {
                reply({
                  observation: null,
                  evidence: null,
                  reason: "unverified-launch-arguments",
                });
                break;
              }
              lastQuotaEvidence = {
                fingerprint: createHash("sha256")
                  .update(
                    JSON.stringify([request.arguments, budgetObservation]),
                  )
                  .digest("hex"),
                max_age_seconds: max_age_seconds ?? 30,
              };
              reply({
                observation: budgetObservation ?? null,
                evidence: lastQuotaEvidence,
              });
              break;
            }
            case "inspect_conversation":
              reply({ active_turn: "turn-1" });
              break;
            case "inspect_conversation_turn_model":
              reply({ model: observedTurnModel });
              break;
            case "queue_conversation_message": {
              guardedQueue = {
                queue_id: `manager-${key}`,
                admission_scope: request.arguments.admission_scope,
                required_turn_evidence:
                  request.arguments.required_turn_evidence,
                text_digest: `sha256:${hash(request.arguments.text)}`,
              };
              const receipt = {
                operation_id: key,
                child_operation_id: guardedQueue.queue_id,
                status: "completed",
                result: {
                  operation_id: guardedQueue.queue_id,
                  status: "completed",
                  result: { items: [guardedQueue] },
                },
              };
              receipts.set(key, { operation: receipt });
              if (loseReply.has(request.name)) peer.destroy();
              else reply(receipt);
              break;
            }
            case "inspect_conversation_queue_admission":
              reply({
                ...guardedQueue,
                ready: queueReady,
                revision: queueRevision,
              });
              break;
            case "dispatch_conversation_queue": {
              if (dropQueueBeforeReceipt) {
                dropQueueBeforeReceipt = false;
                peer.destroy();
                break;
              }
              if (refuseQueuedPayer) {
                refuseQueuedPayer = false;
                const receipt = {
                  operation_id: key,
                  child_operation_id: `manager-${key}`,
                  status: "failed",
                  error: {
                    code: "quota_evidence_changed",
                    message: "The native paying key changed before submission",
                  },
                };
                receipts.set(key, { operation: receipt });
                if (loseReply.has(request.name)) peer.destroy();
                else reply(receipt);
                break;
              }
              const receipt = {
                operation_id: key,
                child_operation_id: `manager-${key}`,
                status: "completed",
                result: {
                  operation_id: `manager-${key}`,
                  status: "accepted",
                  result: { turn_id: "queued-turn" },
                },
              };
              receipts.set(key, { operation: receipt });
              if (loseReply.has(request.name)) peer.destroy();
              else reply(receipt);
              break;
            }
            case "inspect_conversation_turn_quota":
              reply({
                observation: turnQuotaObservation ?? null,
                evidence: turnQuotaObservation
                  ? {
                      fingerprint: "4".repeat(64),
                      max_age_seconds: request.arguments.max_age_seconds,
                    }
                  : null,
                reason: turnQuotaObservation ? null : "unavailable",
              });
              break;
            case "read_conversation_events":
              reply({
                events: [{ kind: "turn.completed", turn_id: "turn-1" }],
              });
              break;
            case "get_conversation_result":
              reply({ status: "completed", final_text: "Hello" });
              break;
            case "read_conversation_history":
              reply({
                entries: [{ text: "Private fixture history" }],
                has_more: false,
              });
              break;
            default:
              peer.destroy();
          }
        },
      });
      await server.listen();
    });

    afterEach(async () => {
      const local = service;
      service = undefined;
      await cleanIntegrationFixture(root, [
        () => local?.close(),
        () => server.close(),
      ]);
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

    it("requires the original input and turn before confirming local steering after restart", async () => {
      const local = await openService();
      await local.start(start);
      const { turnId } = await local.send(send);
      if (!turnId) throw new Error("Missing turn");
      const commands = [
        "missing",
        "turn_id",
        "input_id",
        "delivery",
        "matched",
      ].map((text) => ({
        action: "steer" as const,
        operationId: `guidance-${text}`,
        conversationId: send.conversationId,
        turnId,
        text,
      }));
      for (const command of commands)
        expect(await local.control(command)).toMatchObject({
          status: command.text === "matched" ? "completed" : "uncertain",
          turnId,
        });
      local.close();
      const restored = await openService();
      for (const command of commands)
        expect(await restored.control(command)).toMatchObject({
          status: "completed",
          turnId,
        });
      expect(
        calls.filter(({ name }) => name === "steer_conversation"),
      ).toHaveLength(commands.length);
    });

    it("waits for the accepted Codex unsubscribe to unload the same worker session across restart", async () => {
      const local = await openService();
      await local.start(start);
      const command = {
        action: "close" as const,
        operationId: "idle-close",
        conversationId: send.conversationId,
      };
      const pending = await local.control(command);
      const record = receipts.get(pending.ownerOperationId);
      if (!record) throw new Error("Missing close operation");
      local.close();
      const legacy = new DatabaseSync(
        join(root, "conductor", "conversations.sqlite3"),
      );
      try {
        legacy.exec(
          `ALTER TABLE conversation_operations DROP COLUMN withdrawn_grant_id; ALTER TABLE conversation_operations DROP COLUMN delegation_policy_authority; ALTER TABLE conversation_operations DROP COLUMN suite_admission; ALTER TABLE conversation_queue_releases DROP COLUMN estimate_payer_revision; ALTER TABLE conversation_operations DROP COLUMN queue_meter_authority;
          ALTER TABLE conversation_operations DROP COLUMN batch_policy_authority;
           ALTER TABLE conversation_operations DROP COLUMN close_session_id;
           PRAGMA user_version = 21;`,
        );
      } finally {
        legacy.close();
      }
      const migrated = await openService();
      const result = {
        session_id: "a".repeat(32),
        closed: false,
        unsubscribed: true,
      };
      const proof = {
        operation_id: pending.ownerAttemptId,
        status: "accepted",
        result,
      };
      record.sdk_evidence = proof;
      const accepted = await migrated.inspectOperation(command.operationId);
      expect(accepted.status).toBe("accepted");
      expect(accepted).not.toHaveProperty("closeSessionId");
      migrated.close();
      const restored = await openService();
      for (const changed of [
        { ...result, closed: true, session_id: "b".repeat(32) },
        { ...result, closed: true, unsubscribed: false },
        { closed: true },
        result,
      ]) {
        record.sdk_evidence = {
          ...proof,
          status: "completed",
          result: changed,
        };
        expect(await restored.inspectOperation(command.operationId)).toEqual(
          accepted,
        );
      }
      const timer = setTimeout(() => {
        record.sdk_evidence = {
          ...proof,
          status: "completed",
          result: { ...result, closed: true },
        };
      }, 50);
      try {
        expect(
          await restored.waitOperation(command.operationId, 2000),
        ).toMatchObject({
          timedOut: false,
          observation: { status: "completed" },
        });
      } finally {
        clearTimeout(timer);
      }
      expect(
        calls.filter(({ name }) => name === "close_conversation"),
      ).toHaveLength(1);
    });

    it("waits for explicit worker closure after restart without resubmitting the close", async () => {
      const local = await openService();
      await local.start(start);
      const command = {
        action: "close" as const,
        operationId: "close-session",
        conversationId: send.conversationId,
      };
      const pending = await local.control(command);
      expect(pending.status).toBe("uncertain");
      const record = receipts.get(pending.ownerOperationId);
      if (!record) throw new Error("Missing close operation");
      local.close();
      const reopened = await openService();
      const proof = {
        operation_id: pending.ownerAttemptId,
        status: "completed",
        result: { closed: true },
      };
      for (const bad of [
        { ...proof, status: "accepted" },
        { ...proof, operation_id: "unrelated" },
        { ...proof, result: { closed: false } },
        { ...proof, result: { closed: 1 } },
        { ...proof, result: {} },
        { ...proof, error: { code: "busy", message: "Still in use" } },
      ]) {
        record.sdk_evidence = bad;
        expect(
          await reopened.inspectOperation(command.operationId),
        ).toMatchObject({
          status: "uncertain",
        });
      }
      record.sdk_evidence = proof;
      const settled = await reopened.inspectOperation(command.operationId);
      expect(settled).toMatchObject({ status: "completed" });
      expect(await reopened.control(command)).toEqual(settled);
      expect(
        calls.filter(({ name }) => name === "close_conversation"),
      ).toHaveLength(1);
    });

    it.for([
      { status: "completed", legacy: false },
      { status: "failed", legacy: false },
      { status: "completed", legacy: true },
    ])(
      "observes an accepted interrupt after restart until $status (legacy journal = $legacy)",
      async ({ status, legacy }) => {
        const local = await openService();
        await local.start(start);
        const stop = {
          action: "interrupt" as const,
          operationId: "stop",
          conversationId: send.conversationId,
          turnId: "turn-1",
        };
        const accepted = await local.control(stop);
        expect(accepted).toMatchObject({
          turnId: stop.turnId,
          status: "accepted",
        });
        local.close();
        if (legacy) {
          // Earlier journals bound the turn only through the command digest.
          const db = new DatabaseSync(
            join(root, "conductor", "conversations.sqlite3"),
          );
          try {
            db.prepare(
              "UPDATE conversation_operations SET turn_id = NULL WHERE operation_id = ?",
            ).run(stop.operationId);
          } finally {
            db.close();
          }
        }
        const restored = await openService();
        const record = receipts.get(accepted.ownerOperationId);
        if (!record) throw new Error("Missing original cancellation");
        const sdk = {
          operation_id: accepted.ownerAttemptId,
          status,
          result: {
            turn_id: stop.turnId,
            cancellation_observed: status === "completed",
          },
          ...(status === "failed" && {
            error: { code: "conflict", message: "Turn ended normally" },
          }),
        };
        for (const different of [
          { ...sdk, operation_id: "another" },
          { ...sdk, result: { ...sdk.result, turn_id: "another" } },
          {
            ...sdk,
            result: {
              ...sdk.result,
              cancellation_observed: status !== "completed",
            },
          },
          { available: false },
        ]) {
          record.sdk_evidence = different;
          expect(await restored.inspectOperation(stop.operationId)).toEqual(
            legacy ? { ...accepted, turnId: null } : accepted,
          );
        }
        let timer: ReturnType<typeof setTimeout> | undefined;
        try {
          timer = setTimeout(() => {
            record.sdk_evidence = sdk;
          }, 40);
          const { timedOut, observation: ended } = await restored.waitOperation(
            stop.operationId,
            2000,
          );
          expect(timedOut).toBe(false);
          expect(ended).toMatchObject({
            status,
            turnId: stop.turnId,
            ownerAttemptId: accepted.ownerAttemptId,
          });
          if (status === "failed") expect(ended?.error?.code).toBe("conflict");
          record.sdk_evidence = { available: false };
          expect(await restored.control(stop)).toEqual(ended);
          expect(
            calls.filter((call) => call.name === "cancel_conversation_turn"),
          ).toHaveLength(1);
        } finally {
          clearTimeout(timer);
        }
      },
    );

    it("rejects ungoverned and malformed background agent limits before launch", async () => {
      const local = await openService();
      for (const limit of [0, 1, 200]) {
        await expect(async () =>
          local.start({ ...start, maxBackgroundAgents: limit }),
        ).rejects.toMatchObject({ code: "unsupported" });
      }
      for (const limit of [-1, 1.5, 201]) {
        await expect(async () =>
          local.start({ ...start, maxBackgroundAgents: limit }),
        ).rejects.toMatchObject({ name: "ZodError" });
      }
      expect(
        calls.filter(({ name }) => name === "start_conversation"),
      ).toHaveLength(0);
    });

    it.skipIf(!sentinelPython)(
      "governs exact descendant reads and recovers a background stop after a lost reply",
      async () => {
        if (!sentinelPython)
          throw new Error("Configure the Sentinel fixture interpreter.");
        const original = await openService();
        const { conversationId } = await original.start(start);
        if (!conversationId)
          throw new Error("The fixture conversation did not start.");
        await expect(
          original.inspectBackground(conversationId),
        ).rejects.toMatchObject({
          code: "policy_required",
        });
        original.close();
        service = undefined;
        const sentinel = await startSentinel(root);
        try {
          await runProcess(sentinelPython, [
            "-c",
            `
import sys
from sentinel import Sentinel

sentinel = Sentinel(sys.argv[1])
for operation, fact, value in (
    ("read_background_agent", "agent_id", "approved-child"),
    ("read_background_process", "process_id", "approved-process"),
    ("background_stop", "process_id", "approved-process"),
):
    policy = sentinel.save_draft({
        "schema_version": 1,
        "id": operation,
        "scope": {"type": "project", "id": "fixture-project"},
        "operation": "conversation." + operation,
        "rules": [{
            "id": "approved-descendant",
            "effect": "ALLOW",
            "reason": "Review the exact descendant",
            "when": {"field": "context." + fact, "op": "eq", "value": value},
        }],
    })
    sentinel.publish(operation, expected_generation=policy["draft_generation"])
`,
            join(root, "sentinel.sqlite3"),
          ]);
          const owner = await ManagerHost.connect(descriptor, 2_000);
          const governed = () =>
            ConversationService.open({
              owner,
              workspace,
              stateDirectory: join(root, "conductor"),
              policy: new SentinelPolicy({
                url: sentinel.url,
                token: sentinel.client,
                project: "fixture-project",
                actor: "fixture-actor",
              }),
            });
          service = await governed();
          await expect(
            service.inspectBackground("another-conversation", {
              kind: "agent",
              id: "approved-child",
            }),
          ).rejects.toMatchObject({ code: "not_found" });
          await expect(
            service.inspectBackground(conversationId, {
              kind: "agent",
              id: "denied-child",
            }),
          ).rejects.toMatchObject({ code: "policy_denied" });
          expect(
            calls.some(
              ({ name }) => name === "read_conversation_background_agent",
            ),
          ).toBe(false);
          await expect(
            service.inspectBackground(conversationId, {
              kind: "agent",
              id: "approved-child",
            }),
          ).resolves.toMatchObject({ agent_id: "approved-child" });
          await expect(
            service.inspectBackground(conversationId, {
              kind: "process",
              id: "approved-process",
            }),
          ).resolves.toMatchObject({ process_id: "approved-process" });

          const stop = {
            conversationId,
            processId: "approved-process",
            operationId: "stop-child",
          };
          const stopCalls = () =>
            calls.filter(
              ({ name }) => name === "stop_conversation_background_process",
            );
          await expect(
            service.stopBackgroundProcess({
              ...stop,
              processId: "denied-process",
            }),
          ).rejects.toMatchObject({ code: "policy_denied" });
          expect(stopCalls()).toHaveLength(0);
          loseReply.add("stop_conversation_background_process");
          await expect(
            service.stopBackgroundProcess(stop),
          ).resolves.toMatchObject({ status: "uncertain" });
          service.close();
          service = await governed();
          await expect(
            service.stopBackgroundProcess(stop),
          ).resolves.toMatchObject({ status: "completed" });
          expect(stopCalls()).toHaveLength(1);
          expect(stopCalls()[0]?.arguments).toMatchObject({
            conversation_id: conversationId,
            process_id: "approved-process",
            expected_background_stop: {
              process_revision: `sha256:${"a".repeat(64)}`,
            },
          });
          expect(
            calls.filter(
              ({ name }) => name === "inspect_background_stop_target",
            ),
          ).toHaveLength(2);
          const noConfirmation = vi
            .spyOn(owner, "stopBackgroundProcess")
            .mockImplementationOnce(async (id, _process, key) => ({
              operation_id: key,
              child_operation_id: "attempt",
              status: "completed" as const,
              tool: "stop_conversation_background_process",
              target_id: id,
              result: {
                operation_id: "attempt",
                status: "completed",
                result: { terminated: false },
              },
            }));
          await expect(
            service.stopBackgroundProcess({
              ...stop,
              operationId: "unconfirmed",
            }),
          ).resolves.toMatchObject({ status: "uncertain" });
          noConfirmation.mockRestore();
        } finally {
          await sentinel.close();
        }
      },
    );

    it("uses the paired workspace and rejects live quota evidence for another directory", async () => {
      const remoteCwd = String.raw`C:\Users\fixture\project`;
      const authorize = vi.fn(async () => "paired-decision");
      service = await ConversationService.openSuiteChatControl({
        owner: await ManagerHost.connect(descriptor),
        workspace: remoteCwd,
        paired: true,
        chatScope: "paired-chat",
        stateDirectory: join(root, "conductor"),
        quotaMaxAge: 60,
        policy: { enforcementIdentity: "fixture-policy", authorize },
        context: {
          source: "suite_chat_paired",
          provider: "codex",
          environment_id: "fixture-environment",
          working_directory: hash(remoteCwd),
          device_id: "companion",
          device_instance_id: "instance",
        },
      });
      await expect(
        service.control({
          action: "queue",
          conversationId: "paired-conversation",
          operationId: "queue",
          turnId: "active-turn",
          mode: "after_turn",
          text: "Resume after this turn",
        }),
      ).resolves.toMatchObject({ status: "accepted" });
      queueReady = true;
      const delivery = {
        conversationId: "paired-conversation",
        queueOperationId: "queue",
        operationId: "dispatch",
      };
      turnQuotaObservation = reading(75, true);
      await expect(service.dispatchQueue(delivery)).rejects.toMatchObject({
        code: "conflict",
      });
      expect(
        calls.filter(({ name }) => name === "dispatch_conversation_queue"),
      ).toHaveLength(0);
      turnQuotaObservation = { ...reading(75, true), cwd: remoteCwd };
      await expect(service.dispatchQueue(delivery)).resolves.toMatchObject({
        status: "accepted",
      });
      expect(authorize).toHaveBeenCalledWith(
        expect.objectContaining({
          operation: "conversation.queue_dispatch",
          context: expect.objectContaining({
            source: "suite_chat_paired",
            working_directory: hash(remoteCwd),
            device_id: "companion",
            device_instance_id: "instance",
          }),
        }),
        undefined,
      );
    });

    it.skipIf(!sentinelPython)(
      "protects conversation content across MCP and CLI and binds approval to the exact history page",
      async () => {
        const sentinel = await startSentinel(root);
        const client = new Client({
          name: "conversation-access-fixture",
          version: "1.0.0",
        });
        const environment = {
          CONDUCTOR_MANAGER_DESCRIPTOR: descriptor,
          CONDUCTOR_WORKSPACE: workspace,
          CONDUCTOR_STATE_DIR: join(root, "conductor"),
          CONDUCTOR_SENTINEL_CONVERSATION_ACCESS: "1",
          CONDUCTOR_SENTINEL_URL: sentinel.url,
          CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
          CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
          CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
        };
        const history = {
          conversationId: send.conversationId,
          cursor: 2,
          limit: 3,
        };
        const historyCalls = () =>
          calls.filter(({ name }) => name === "read_conversation_history");
        try {
          const local = await openService();
          await local.start(start);
          advertiseTerminals = true;
          const terminal = await local.startNative({
            ...start,
            operationId: "access-terminal",
            profile: "work",
          });
          if (!terminal.executionId)
            throw new Error("Expected a scoped terminal execution");
          loseReply.add("send_conversation_message");
          expect(await local.send(send)).toMatchObject({ status: "uncertain" });
          await client.connect(
            new StdioClientTransport({
              command: process.execPath,
              args: [
                fileURLToPath(
                  new URL("../packages/mcps/dist/index.js", import.meta.url),
                ),
              ],
              env: environment,
            }),
          );
          const read = (name: string, args: Record<string, string | number>) =>
            client.callTool({ name, arguments: args });
          expect(
            await read("inspect_conversation", {
              conversationId: send.conversationId,
            }),
          ).toMatchObject({
            structuredContent: { active_turn: "turn-1" },
          });
          expect(
            await read("get_conversation_result", {
              conversationId: send.conversationId,
              turnId: "turn-1",
            }),
          ).toMatchObject({
            isError: true,
            structuredContent: { code: "policy_denied" },
          });
          expect(
            await read("read_conversation_events", {
              conversationId: send.conversationId,
            }),
          ).toMatchObject({
            isError: true,
            structuredContent: { code: "policy_denied" },
          });
          expect(
            await read("read_terminal_output", {
              executionId: terminal.executionId,
              fromOffset: 0,
            }),
          ).toMatchObject({
            isError: true,
            structuredContent: { code: "policy_denied" },
          });
          expect(
            await read("wait_for_execution_operation", {
              operationId: send.operationId,
              timeoutMs: 100,
            }),
          ).toMatchObject({
            isError: true,
            structuredContent: { code: "policy_denied" },
          });
          expect(
            await read("read_conversation_history", {
              ...history,
              conversationId: "outside-workspace",
            }),
          ).toMatchObject({
            isError: true,
            structuredContent: { code: "not_found" },
          });
          const pending = await read("read_conversation_history", history);
          expect(pending).toMatchObject({
            isError: true,
            structuredContent: { code: "policy_approval_required" },
          });
          const approvalId = (
            pending.structuredContent as { approvalId?: unknown }
          )?.approvalId;
          if (typeof approvalId !== "string")
            throw new Error("Expected the operator review ID");
          expect(
            calls.filter(({ name }) =>
              [
                "get_conversation_result",
                "read_conversation_events",
                "read_terminal_output",
                "inspect_execution_operation",
              ].includes(name),
            ),
          ).toHaveLength(0);
          expect(historyCalls()).toHaveLength(0);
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
          const cli = (query: typeof history) => {
            const child = runProcess(
              process.execPath,
              [
                fileURLToPath(
                  new URL(
                    "../packages/orchestration/conversation/dist/cli.js",
                    import.meta.url,
                  ),
                ),
                "history",
              ],
              {
                env: {
                  ...environment,
                  CONDUCTOR_SENTINEL_APPROVAL_OPERATION: `read_history:${send.conversationId}`,
                  CONDUCTOR_SENTINEL_APPROVAL_ID: approvalId,
                },
                timeout: process.platform === "win32" ? 30_000 : 5_000,
              },
            );
            child.child.stdin?.end(JSON.stringify(query));
            return child;
          };
          await expect(cli({ ...history, cursor: 3 })).rejects.toMatchObject({
            stderr: expect.stringContaining("approval_request_mismatch"),
          });
          expect(historyCalls()).toHaveLength(0);
          const { stdout } = await cli(history);
          expect(JSON.parse(stdout)).toMatchObject({
            entries: [{ text: "Private fixture history" }],
          });
          expect(historyCalls()).toHaveLength(1);
          expect(historyCalls()[0]?.arguments).toMatchObject({
            cursor: 2,
            limit: 3,
            include_transcript: false,
          });
        } finally {
          await client.close();
          await sentinel.close();
        }
      },
    );

    it.skipIf(!sentinelPython).each([false, true])(
      "gates actual owner dispatch using target quota and exact operator approval (lost scheduled reply %s)",
      async (lost) => {
        const sentinel = await startSentinel(root);
        const options = {
          url: sentinel.url,
          token: sentinel.client,
          project: "fixture-project",
          actor: "fixture-actor",
        };
        const openGoverned = async (policy: SentinelPolicy) => {
          service?.close();
          service = undefined;
          service = await ConversationService.open({
            owner: await ManagerHost.connect(descriptor),
            workspace,
            stateDirectory: join(root, "conductor"),
            policy,
            quotaMaxAge: 30,
          });
          return service;
        };
        const now = Date.now() / 1000;
        const setBudget = (status: "exhausted" | "available", at = now) => {
          budgetObservation = {
            schema: "agent-manager/budget-1",
            provider: "codex",
            environment_id: "fixture-environment",
            scope: "provider-account",
            observed_at: at,
            status: "ok",
            buckets: [
              {
                id: "codex:primary",
                kind: "allowance",
                unit: "percent",
                status,
                remaining: status === "available" ? 40 : 0,
                remaining_percent: status === "available" ? 40 : 0,
                resets_at: now + 60,
                scope: {},
              },
            ],
          };
        };
        try {
          const local = await openGoverned(new SentinelPolicy(options));
          const ordinary = { ...start, model: "ordinary" };
          await expect(local.start(ordinary)).rejects.toMatchObject({
            code: "policy_denied",
          });
          setBudget("exhausted");
          await expect(local.start(ordinary)).rejects.toMatchObject({
            code: "policy_denied",
          });
          setBudget("available", now - 31);
          await expect(local.start(ordinary)).rejects.toMatchObject({
            code: "policy_denied",
          });
          expect(
            calls.filter(({ name }) => name === "start_conversation"),
          ).toHaveLength(0);

          setBudget("available");
          profileLaunchModel = "protected";
          const protectedLaunch = { ...start };
          const pending = await (lost
            ? local.startScheduled(protectedLaunch)
            : local.start(protectedLaunch)
          ).catch((error) => error);
          expect(pending).toMatchObject({ code: "policy_approval_required" });
          const approvalId = pending.decision?.approval_id;
          expect(typeof approvalId).toBe("string");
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
          const approved = await openGoverned(
            new SentinelPolicy({
              ...options,
              approval: { operationKey: start.operationId, approvalId },
            }),
          );
          await expect(
            approved.start({ ...protectedLaunch, title: "Changed parameters" }),
          ).rejects.toMatchObject({
            code: "policy_denied",
            decision: { reason: "approval_request_mismatch" },
          });
          expect(
            calls.filter(({ name }) => name === "start_conversation"),
          ).toHaveLength(0);
          if (lost) loseReply.add("start_conversation");
          const launched = lost
            ? await approved.startScheduled(protectedLaunch)
            : await approved.start(protectedLaunch);
          expect(launched).toMatchObject({
            status: lost ? "uncertain" : "completed",
            policyDecisionId: expect.any(String),
          });
          if (!lost)
            expect(await approved.start(protectedLaunch)).toEqual(launched);
          if (!sentinelPython) throw new Error("Configure Sentinel");
          const { stdout } = await runProcess(sentinelPython, [
            "-B",
            "-c",
            `import json, sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
print(json.dumps([s.issue_credential("fixture-project", actor, "client")["token"]
                  for actor in ("other-actor", "fixture-actor")]))`,
            join(root, "sentinel.sqlite3"),
          ]);
          const [other, replacement] = JSON.parse(stdout);
          const beforeReplay = calls.length;
          for (const [token, actor, code] of [
            [other, "other-actor", "policy_denied"],
            [other, options.actor, "policy_denied"],
            [replacement, "other-actor", "policy_unavailable"],
            [sentinel.operator, options.actor, "policy_unavailable"],
          ]) {
            const reopened = await openGoverned(
              new SentinelPolicy({ ...options, token, actor }),
            );
            await expect(
              lost
                ? reopened.inspectScheduledStart(protectedLaunch.operationId)
                : reopened.start(protectedLaunch),
            ).rejects.toMatchObject({ code });
          }
          service?.close();
          service = undefined;
          const unguarded = await openService();
          await expect(unguarded.start(protectedLaunch)).rejects.toMatchObject({
            code: "policy_unavailable",
          });
          const restored = await openGoverned(
            new SentinelPolicy({ ...options, token: replacement }),
          );
          await expect(
            lost
              ? restored.start(protectedLaunch)
              : restored.inspectScheduledStart(protectedLaunch.operationId),
          ).rejects.toMatchObject({ code: "policy_denied" });
          expect(
            calls
              .slice(beforeReplay)
              .filter(
                ({ name }) =>
                  name === "start_conversation" ||
                  name === "inspect_execution_operation",
              ),
          ).toEqual([]);
          const recovered = lost
            ? await restored.inspectScheduledStart(protectedLaunch.operationId)
            : await restored.start(protectedLaunch);
          expect(recovered).toMatchObject({
            status: "completed",
            ownerOperationId: launched.ownerOperationId,
            policyDecisionId: launched.policyDecisionId,
          });
          expect(
            await (lost
              ? restored.startScheduled(protectedLaunch)
              : restored.start(protectedLaunch)),
          ).toEqual(recovered);
          expect(
            calls
              .slice(beforeReplay)
              .filter(({ name }) => name === "inspect_execution_operation"),
          ).toHaveLength(lost ? 1 : 0);
          expect(
            calls.filter(({ name }) => name === "start_conversation"),
          ).toEqual([
            expect.objectContaining({
              arguments: expect.objectContaining({
                expected_quota: {
                  fingerprint: expect.stringMatching(/^[0-9a-f]{64}$/u),
                  max_age_seconds: 30,
                },
              }),
            }),
          ]);
        } finally {
          await sentinel.close();
        }
      },
    );

    it.skipIf(!sentinelPython)(
      "falls back only from a confirmed exhausted managed startup target and recovers the exact receipt",
      async () => {
        if (!sentinelPython)
          throw new Error("Configure a Sentinel interpreter.");
        const sentinel = await startSentinel(root);
        try {
          const scope = await openWorkspaceScope(workspace, "fallback-fixture");
          const manager = await ManagerHost.connect(descriptor);
          await runProcess(sentinelPython, [
            "-c",
            `import json, sys
from sentinel import Sentinel
local = Sentinel(sys.argv[1])
policy = json.loads(sys.argv[2])
draft = local.save_draft(policy)
local.publish(policy['id'], expected_generation=draft['draft_generation'])`,
            join(root, "sentinel.sqlite3"),
            JSON.stringify({
              schema_version: 1,
              id: "managed-fallback-denied-target",
              scope: { type: "project", id: "fixture-project" },
              operation: "conversation.start",
              rules: [
                {
                  id: "forbid-target",
                  effect: "DENY",
                  reason:
                    "The fallback route lacks the required data-handling permission.",
                  when: {
                    field: "context.environment_id",
                    op: "eq",
                    value: "denied-fallback",
                  },
                },
                {
                  id: "require-resolved-fallback-context",
                  effect: "DENY",
                  reason:
                    "The resolved fallback route, budget basis and scope must match this grant.",
                  when: {
                    all: [
                      {
                        field: "context.environment_id",
                        op: "eq",
                        value: "available-fallback",
                      },
                      {
                        not: {
                          all: Object.entries({
                            model: "backup-model",
                            startup_fallback: true,
                            startup_fallback_position: 2,
                            startup_cost_basis: "included_allowance",
                            quota_evidence_source:
                              "managed_conversation_launch",
                            owner_route: manager.routeId,
                            conductor_scope: hash(scope.scope),
                            working_directory: hash(scope.workspace),
                          }).map(([name, value]) => ({
                            field: `context.${name}`,
                            op: "eq",
                            value,
                          })),
                        },
                      },
                    ],
                  },
                },
              ],
            }),
          ]);
          const primary = {
            environmentId: start.environmentId,
            model: "primary-model",
          };
          const available = {
            environmentId: "available-fallback",
            model: "backup-model",
          };
          const listed = [
            primary,
            { environmentId: "denied-fallback", model: "denied-model" },
            available,
          ];
          const setQuota = (
            environmentId: string,
            allowed: boolean,
            age = 0,
          ) => {
            startupObservations.set(environmentId, {
              ...reading(allowed ? 75 : 0, allowed),
              environment_id: environmentId,
              observed_at: Date.now() / 1000 - age,
            });
          };
          const command = fileURLToPath(
            new URL(
              "../packages/orchestration/conversation/dist/cli.js",
              import.meta.url,
            ),
          );
          const launch = {
            ...start,
            model: "primary-model",
            maxBackgroundAgents: 0,
          };
          const file = join(root, "data-route.json");
          const grant = (environmentId: string) =>
            writeFile(
              file,
              JSON.stringify({
                workspaces: [
                  {
                    projectId: "fixture-project",
                    workingDirectory: hash(scope.workspace),
                    classification: "internal",
                    destinations: [
                      {
                        ownerRoute: manager.routeId,
                        provider: start.provider,
                        environmentId,
                      },
                    ],
                  },
                ],
              }),
            );
          const cli = (
            input: StartConversation = launch,
            registered = listed,
            classified = false,
          ) => {
            const env = {
              ...process.env,
              CONDUCTOR_MANAGER_DESCRIPTOR: descriptor,
              CONDUCTOR_WORKSPACE: workspace,
              CONDUCTOR_AUTHORITY: "fallback-fixture",
              CONDUCTOR_STATE_DIR: join(root, "conductor"),
              CONDUCTOR_SENTINEL_URL: sentinel.url,
              CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
              CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
              CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
              CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS: "30",
              ...(classified && {
                CONDUCTOR_SENTINEL_CONVERSATION_DATA_ROUTE_FILE: file,
              }),
              CONDUCTOR_CONVERSATION_START_FALLBACKS:
                JSON.stringify(registered),
            };
            const child = runProcess(process.execPath, [command, "start"], {
              env,
              timeout: process.platform === "win32" ? 30_000 : 10_000,
            });
            child.child.stdin?.end(JSON.stringify(input));
            return child.then(({ stdout }) => JSON.parse(stdout));
          };
          const launched = () =>
            calls.filter(({ name }) => name === "start_conversation");
          const probed = () =>
            calls
              .filter(
                ({ name }) => name === "inspect_conversation_launch_quota",
              )
              .map(({ arguments: args }) => args.environment_id);

          // Each independent launch starts with new observations. Never refresh
          // evidence in the middle of the handoff being checked.
          const refreshFallback = () => {
            setQuota(primary.environmentId, false);
            setQuota("denied-fallback", false);
            setQuota(available.environmentId, true);
          };
          setQuota(start.environmentId, false, 31);
          setQuota("denied-fallback", true);
          setQuota("available-fallback", true);
          await expect(cli()).rejects.toMatchObject({
            stderr: expect.stringContaining("startup_quota_unavailable"),
          });
          expect(probed()).toEqual([start.environmentId]);
          expect(launched()).toHaveLength(0);

          calls.length = 0;
          setQuota(start.environmentId, false);
          await expect(cli()).rejects.toMatchObject({
            stderr: expect.stringContaining("policy_denied"),
          });
          expect(probed()).toEqual([start.environmentId, "denied-fallback"]);
          expect(launched()).toHaveLength(0);

          calls.length = 0;
          setQuota("denied-fallback", false);
          await grant(primary.environmentId);
          await expect(cli(launch, listed, true)).rejects.toMatchObject({
            stderr: expect.stringContaining("data_classification_denied"),
          });
          expect(launched()).toHaveLength(0);
          calls.length = 0;
          await grant(available.environmentId);
          // No provider window is configured. An earlier alternative can
          // recover after selection even when there is no slot to cancel.
          const changed = { ...launch, operationId: "recovered-middle" };
          const read = startupObservations.get.bind(startupObservations);
          // Tighten the budget after Sentinel permits selection and before
          // the last recheck of the exhausted primary. No rate window is set.
          const python = sentinelPython;
          const admissionMode = (mode: string) =>
            execFileSync(python, [
              "-B",
              "-c",
              `import sys
from sentinel import Sentinel
s=Sentinel(sys.argv[1])
s.set_daily_token_budget("fixture-project", 100)
s.set_usage_admission("fixture-project", "tokens", sys.argv[2])`,
              join(root, "sentinel.sqlite3"),
              mode,
            ]);
          refreshFallback();
          let primaryReads = 0;
          const budgetProbe = vi
            .spyOn(startupObservations, "get")
            .mockImplementation((id) => {
              if (id === primary.environmentId && ++primaryReads === 2)
                admissionMode("require_estimate");
              return read(id);
            });
          try {
            expect(
              await cli(
                { ...launch, operationId: "withheld-budget" },
                listed,
                true,
              ),
            ).toMatchObject({
              status: "failed",
              error: { code: "startup_budget_changed" },
            });
            expect(launched()).toHaveLength(0);
          } finally {
            budgetProbe.mockRestore();
            admissionMode("advisory");
          }
          calls.length = 0;
          refreshFallback();
          const probe = vi
            .spyOn(startupObservations, "get")
            .mockImplementation((id) => {
              if (id === available.environmentId)
                setQuota("denied-fallback", true);
              return read(id);
            });
          try {
            expect(await cli(changed, listed, true)).toMatchObject({
              status: "failed",
              error: { code: "startup_target_changed" },
            });
          } finally {
            probe.mockRestore();
          }
          expect(probed()).toEqual([
            start.environmentId,
            "denied-fallback",
            "available-fallback",
            start.environmentId,
            "denied-fallback",
          ]);
          expect(launched()).toHaveLength(0);
          setQuota("denied-fallback", false);
          calls.length = 0;
          expect(await cli(changed, listed, true)).toMatchObject({
            status: "failed",
            error: { code: "startup_target_changed" },
          });
          expect(probed()).toEqual([]);
          expect(launched()).toHaveLength(0);
          refreshFallback();
          loseReply.add("start_conversation");
          const uncertain = await cli(launch, listed, true);
          expect(uncertain).toMatchObject({
            status: "uncertain",
            launch: {
              environmentId: "available-fallback",
              model: "backup-model",
            },
          });
          expect(probed()).toEqual([
            start.environmentId,
            "denied-fallback",
            "available-fallback",
            start.environmentId,
            "denied-fallback",
          ]);
          expect(launched()).toEqual([
            expect.objectContaining({
              arguments: expect.objectContaining({
                environment_id: "available-fallback",
                settings: { model: "backup-model", max_background_agents: 0 },
                expected_quota: {
                  fingerprint: expect.any(String),
                  max_age_seconds: 30,
                },
              }),
            }),
          ]);

          calls.length = 0;
          setQuota(start.environmentId, true);
          expect(await cli(launch, listed.slice(0, 2))).toMatchObject({
            status: "completed",
            ownerOperationId: uncertain.ownerOperationId,
            launch: {
              environmentId: "available-fallback",
              model: "backup-model",
            },
            conversationId: "conversation-1",
          });
          expect(probed()).toEqual([]);
          expect(launched()).toHaveLength(0);

          await expect(
            cli({ ...launch, maxBackgroundAgents: 1 }),
          ).rejects.toMatchObject({
            stderr: expect.stringContaining("conflict"),
          });
          expect(probed()).toEqual([]);
          expect(launched()).toHaveLength(0);

          const ambiguous = { ...launch, operationId: "ambiguous-primary" };
          leaveUnconfirmed = true;
          const primaryReceipt = await cli(ambiguous);
          expect(primaryReceipt).toMatchObject({
            status: "uncertain",
            launch: listed[0],
          });
          expect(probed()).toEqual([start.environmentId]);
          expect(launched()).toHaveLength(1);

          calls.length = 0;
          setQuota(start.environmentId, false);
          expect(await cli(ambiguous)).toMatchObject({
            status: "uncertain",
            ownerOperationId: primaryReceipt.ownerOperationId,
            launch: listed[0],
          });
          expect(probed()).toEqual([]);
          expect(launched()).toHaveLength(0);

          setQuota("review-fallback", true);
          await expect(
            cli({ ...launch, operationId: "review-alternate" }, [
              primary,
              { environmentId: "review-fallback", model: "protected" },
              available,
            ]),
          ).rejects.toMatchObject({
            stderr: expect.stringContaining("policy_approval_required"),
          });
          expect(probed()).toEqual([start.environmentId, "review-fallback"]);
          expect(launched()).toHaveLength(0);
        } finally {
          await sentinel.close();
        }
      },
      process.platform === "win32" ? 180_000 : 20_000,
    );

    it.skipIf(!sentinelPython)(
      "checks the weakest applicable quota window and spending cap before native owner dispatch",
      async () => {
        const sentinel = await startSentinel(root);
        const policyOptions = {
          url: sentinel.url,
          token: sentinel.client,
          project: "fixture-project",
          actor: "fixture-actor",
        };
        advertiseTerminals = true;
        const openGoverned = async (policy: SentinelPolicy) => {
          service?.close();
          service = await ConversationService.open({
            owner: await ManagerHost.connect(descriptor),
            workspace,
            stateDirectory: join(root, "conductor"),
            policy,
            quotaMaxAge: 30,
          });
          return service;
        };
        const launch = {
          operationId: "exact-native-quota",
          provider: "opencode",
          profile: "operator-profile",
          environmentId: "fixture-environment",
          cwd: workspace,
          model: "openrouter/review",
        };
        const now = Date.now() / 1000;
        const window = (id: string, percentage: number, model?: string) => ({
          id,
          kind: "allowance",
          unit: "percent",
          status: "available",
          remaining: percentage,
          remaining_percent: percentage,
          resets_at: now + 600,
          scope: model ? { model } : {},
        });
        const setBudget = (
          weekly: number,
          dollars: number,
          overrides: Record<string, unknown> = {},
        ) => {
          const observation = {
            schema: "agent-manager/budget-1",
            provider: "opencode",
            environment_id: launch.environmentId,
            cwd: workspace,
            scope: "provider-connection",
            selected_model: launch.model,
            selected_route: {
              service_id: "openrouter",
              connection_id: "exact-connection",
            },
            status: "ok",
            observed_at: now,
            buckets: [
              window("hourly", 83),
              window("weekly", weekly, launch.model),
              window("other-model", 1, "openrouter/different"),
              {
                id: "prepaid-credits",
                kind: "allowance",
                unit: "credits",
                status: "available",
                remaining: 11,
                remaining_percent: null,
                resets_at: null,
                scope: {},
              },
              {
                id: "paid-spending-cap",
                kind: "spending-cap",
                unit: "usd",
                status: "available",
                remaining: dollars,
                remaining_percent: null,
                resets_at: now + 600,
                scope: {},
              },
            ],
            ...overrides,
          };
          budgetObservation = observation;
          return observation;
        };
        try {
          const local = await openGoverned(new SentinelPolicy(policyOptions));
          setBudget(22, 10);
          await expect(local.startNative(launch)).rejects.toMatchObject({
            code: "policy_denied",
            decision: { reason: "deny_rule_matched" },
          });
          setBudget(55, 4);
          await expect(local.startNative(launch)).rejects.toMatchObject({
            code: "policy_denied",
            decision: { reason: "deny_rule_matched" },
          });
          for (const mismatch of [
            { cwd: root },
            { selected_model: "openrouter/different" },
            { selected_route: { service_id: "openrouter" } },
            { observed_at: now - 31 },
          ]) {
            setBudget(55, 10, mismatch);
            await expect(local.startNative(launch)).rejects.toMatchObject({
              code: "policy_denied",
              decision: { reason: "invalid_request_context" },
            });
          }
          const reading = setBudget(55, 10);
          budgetObservation = {
            ...reading,
            buckets: reading.buckets.map((row) =>
              row.id === "weekly"
                ? { ...row, unit: "requests", remaining_percent: null }
                : row,
            ),
          };
          await expect(local.startNative(launch)).rejects.toMatchObject({
            code: "policy_denied",
            decision: { reason: "deny_rule_matched" },
          });
          for (const buckets of [
            reading.buckets.map((row) =>
              row.kind === "spending-cap" ? { ...row, unit: "credits" } : row,
            ),
            reading.buckets.map((row) =>
              row.kind === "spending-cap"
                ? { ...row, resets_at: now - 1 }
                : row,
            ),
          ]) {
            budgetObservation = { ...reading, buckets };
            await expect(local.startNative(launch)).rejects.toMatchObject({
              code: "policy_denied",
              decision: { reason: "invalid_request_context" },
            });
          }
          setBudget(55, 10);
          await expect(
            local.startNative({
              ...launch,
              args: ["--config", "provider=other"],
            }),
          ).rejects.toMatchObject({
            code: "policy_denied",
            decision: { reason: "invalid_request_context" },
          });
          expect(
            calls.filter(({ name }) => name === "start_terminal_execution"),
          ).toHaveLength(0);

          setBudget(27, 10);
          const pending = await local
            .startNative(launch)
            .catch((error) => error);
          expect(pending).toMatchObject({
            code: "policy_approval_required",
            decision: { approval_id: expect.any(String) },
          });
          const approvalId = pending.decision.approval_id;
          const reviewed = await fetch(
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
          expect(reviewed.status).toBe(200);
          const approved = await openGoverned(
            new SentinelPolicy({
              ...policyOptions,
              approval: { operationKey: launch.operationId, approvalId },
            }),
          );
          setBudget(34, 10);
          await expect(approved.startNative(launch)).rejects.toMatchObject({
            code: "policy_denied",
            decision: { reason: "approval_request_mismatch" },
          });
          setBudget(27, 10);
          const started = await approved.startNative(launch);
          expect(started).toMatchObject({
            status: "completed",
            policyDecisionId: expect.any(String),
          });
          expect(await approved.startNative(launch)).toEqual(started);
          expect(
            calls.filter(({ name }) => name === "start_terminal_execution"),
          ).toHaveLength(1);
          budgetObservation = {
            ...reading,
            buckets: reading.buckets.map((row) =>
              row.kind === "allowance"
                ? {
                    ...row,
                    status: "unlimited",
                    remaining: null,
                    remaining_percent: null,
                  }
                : row,
            ),
          };
          await expect(
            approved.startNative({
              ...launch,
              operationId: "unlimited-native-quota",
              model: undefined,
              args: ["--model", launch.model],
            }),
          ).resolves.toMatchObject({
            status: "completed",
            policyDecisionId: expect.any(String),
          });
          expect(
            calls.filter(({ name }) => name === "start_terminal_execution"),
          ).toHaveLength(2);
          invalidateNativeQuota = true;
          const raced = { ...launch, operationId: "quota-changed-at-owner" };
          const rejected = await approved.startNative(raced);
          expect(rejected).toMatchObject({
            status: "failed",
            error: { code: "quota_evidence_changed" },
          });
          expect(await approved.startNative(raced)).toEqual(rejected);
          expect(
            calls.filter(({ name }) => name === "start_terminal_execution"),
          ).toHaveLength(3);
        } finally {
          await sentinel.close();
        }
      },
    );

    it.skipIf(!sentinelPython)(
      "binds turn policy to the observed worker model",
      async () => {
        const sentinel = await startSentinel(root);
        const policy = new SentinelPolicy({
          url: sentinel.url,
          token: sentinel.client,
          project: "fixture-project",
          actor: "fixture-actor",
        });
        const sends = () =>
          calls.filter(({ name }) => name === "send_conversation_message");
        const inspections = () =>
          calls.filter(
            ({ name }) => name === "inspect_conversation_turn_model",
          );
        try {
          const local = await openService();
          await local.start(start);
          local.close();
          service = await ConversationService.open({
            owner: await ManagerHost.connect(descriptor),
            workspace,
            stateDirectory: join(root, "conductor"),
            policy,
          });
          await expect(service.send(send)).rejects.toMatchObject({
            code: "policy_denied",
          });
          observedTurnModel = "different-model";
          await expect(service.send(send)).rejects.toMatchObject({
            code: "policy_denied",
          });
          expect(sends()).toHaveLength(0);

          observedTurnModel = "fixture-model";
          changeModelBeforeSend = true;
          expect(
            await service.send({ ...send, operationId: "changed-model" }),
          ).toMatchObject({
            status: "failed",
            error: { code: "model_changed" },
          });
          changeModelBeforeSend = false;
          const accepted = await service.send(send);
          expect(accepted).toMatchObject({
            status: "accepted",
            turnId: "turn-1",
          });
          expect(
            sends().map(({ arguments: args }) => args.expected_model),
          ).toEqual(["fixture-model", "fixture-model"]);

          observedTurnModel = "different-model";
          expect(await service.send(send)).toEqual(accepted);
          expect(inspections()).toHaveLength(4);
          expect(sends()).toHaveLength(2);
        } finally {
          await sentinel.close();
        }
      },
    );

    it.skipIf(!sentinelPython)(
      "enforces the live worker's included allowance on new turns",
      async () => {
        const sentinel = await startSentinel(root);
        const local = await openService();
        const sends = () =>
          calls.filter(({ name }) => name === "send_conversation_message");
        try {
          await local.start(start);
          local.close();
          service = await ConversationService.open({
            owner: await ManagerHost.connect(descriptor),
            workspace,
            stateDirectory: join(root, "conductor"),
            quotaMaxAge: 60,
            policy: new SentinelPolicy({
              url: sentinel.url,
              token: sentinel.client,
              project: "fixture-project",
              actor: "fixture-actor",
            }),
          });
          await expect(service.send(send)).rejects.toMatchObject({
            code: "policy_denied",
          });
          for (const changed of [
            { environment_id: "another-profile" },
            { cwd: join(workspace, "other") },
          ]) {
            turnQuotaObservation = { ...reading(90, true), ...changed };
            await expect(service.send(send)).rejects.toMatchObject({
              code: "quota_evidence_changed",
            });
            await expect(
              service.control({
                action: "steer",
                conversationId: send.conversationId,
                operationId: "stale-guidance",
                turnId: "turn-1",
                text: "Do not deliver",
              }),
            ).rejects.toMatchObject({ code: "quota_evidence_changed" });
          }
          expect(
            calls.filter(({ name }) => name === "steer_conversation"),
          ).toHaveLength(0);
          turnQuotaObservation = reading(75, false);
          await expect(service.send(send)).rejects.toMatchObject({
            code: "policy_denied",
          });
          turnQuotaObservation = reading(20, true);
          await expect(service.send(send)).rejects.toMatchObject({
            code: "policy_denied",
          });
          expect(sends()).toHaveLength(0);

          const now = Date.now();
          turnQuotaObservation = {
            ...reading(75, true),
            observed_at: (now + 0.5) / 1000,
          };
          const clock = vi.spyOn(Date, "now").mockReturnValue(now);
          const accepted = await service
            .send(send)
            .finally(() => clock.mockRestore());
          expect(accepted).toMatchObject({
            status: "accepted",
            turnId: "turn-1",
          });
          expect(sends()[0]?.arguments).toMatchObject({
            expected_model: "fixture-model",
            expected_quota: {
              fingerprint: "4".repeat(64),
              max_age_seconds: 60,
            },
          });
          turnQuotaObservation = reading(75, false);
          expect(await service.send(send)).toEqual(accepted);
          expect(sends()).toHaveLength(1);
        } finally {
          await sentinel.close();
        }
      },
    );

    it.skipIf(!sentinelPython)(
      "enforces a managed OpenRouter key cap for prompts and qualified commands",
      async () => {
        if (!sentinelPython) throw new Error("Configure the Sentinel fixture.");
        const sentinel = await startSentinel(root);
        const local = await openService();
        const sends = () =>
          calls.filter(({ name }) => name === "send_conversation_message");
        try {
          await local.start({ ...start, provider: "opencode" });
          local.close();
          await runProcess(sentinelPython, [
            "-c",
            `import sys
from sentinel import Sentinel
sentinel = Sentinel(sys.argv[1])
policy_id = "conversation-send-model"
model = dict(field="context.model", op="eq", value="openrouter/openai/fixture")
source = dict(field="context.quota_spending_cap_source", op="eq", value="openrouter_current_key")
available = dict(field="context.quota_spending_cap.state", op="eq", value="available")
policy = dict(schema_version=1, id=policy_id, operation="conversation.send",
    scope=dict(type="project", id="fixture-project"),
    rules=[dict(id="allow-cap", effect="ALLOW", reason="The reviewed key can spend.",
                guard=dict(all=[model, source, available]),
                when=dict(all=[dict(field="context.quota_state", op="eq", value="unknown"),
                               dict(field="context.quota_spending_cap.remaining.usd", op="gte", value=1)])),
           dict(id="key-reset", effect="DENY", reason="The exhausted key has a scheduled reset.",
                guard=dict(field="context.quota_spending_cap.state", op="eq", value="exhausted"),
                when=dict(field="context.quota_spending_cap_retry_at", op="gt", value=float(sys.argv[2]))),
           dict(id="review-new-key", effect="REQUIRE_APPROVAL", independent_reviewer=True,
                reason="Review the changed OpenRouter payer.",
                guard=dict(field="context.quota_payer_state", op="exists"),
                when=dict(field="context.quota_payer_state", op="eq", value="changed"))])
draft = sentinel.save_draft(policy, expected_generation=sentinel.get_policy(policy_id)["draft_generation"])
sentinel.publish(policy_id, expected_generation=draft["draft_generation"])`,
            join(root, "sentinel.sqlite3"),
            String(Date.now() / 1000),
          ]);
          service = await ConversationService.open({
            owner: await ManagerHost.connect(descriptor),
            workspace,
            stateDirectory: join(root, "conductor"),
            quotaMaxAge: 60,
            policy: new SentinelPolicy({
              url: sentinel.url,
              token: sentinel.client,
              project: "fixture-project",
              actor: "fixture-actor",
            }),
          });
          const cap = (remaining: number) => ({
            schema: "agent-manager/budget-1",
            provider: "opencode",
            scope: "provider-connection",
            status: "partial",
            environment_id: "fixture-environment",
            selected_model: "openrouter/openai/fixture",
            selected_route: {
              service_id: "openrouter",
              connection_id: "paying-key",
            },
            spending_cap_source: "openrouter_current_key",
            cwd: workspace,
            observed_at: Date.now() / 1000,
            buckets: [
              {
                id: "openrouter:key",
                kind: "spending-cap",
                unit: "usd",
                status: remaining ? "available" : "exhausted",
                remaining,
                remaining_percent: null,
                resets_at: Date.now() / 1000 + 900,
                scope: {},
              },
            ],
          });
          turnQuotaObservation = reading(90, true);
          await expect(service.send(send)).rejects.toMatchObject({
            code: "quota_evidence_changed",
          });
          turnQuotaObservation = cap(0);
          await expect(service.send(send)).rejects.toMatchObject({
            code: "policy_denied",
            decision: { reason: "deny_rule_matched" },
          });
          expect(sends()).toHaveLength(0);
          turnQuotaObservation = cap(4);
          const accepted = await service.send(send);
          expect(accepted).toMatchObject({ status: "accepted" });
          expect(sends()[0]?.arguments).toMatchObject({
            expected_model: "openrouter/openai/fixture",
            expected_quota: {
              fingerprint: "4".repeat(64),
              max_age_seconds: 60,
            },
          });
          turnQuotaObservation = cap(0);
          expect(await service.send(send)).toEqual(accepted);
          expect(sends()).toHaveLength(1);

          const command = {
            action: "command" as const,
            commandName: "review",
            conversationId: send.conversationId,
            operationId: "review",
          };
          const commands = () =>
            calls.filter(({ name }) => name === "run_conversation_command");
          commandQuotaRoute = "session";
          await expect(service.control(command)).rejects.toMatchObject({
            code: "policy_denied",
            decision: { reason: "deny_rule_matched" },
          });
          turnQuotaObservation = cap(4);
          commandQuotaRoute = "unsupported";
          await expect(service.control(command)).rejects.toMatchObject({
            code: "policy_denied",
          });
          expect(commands()).toHaveLength(0);
          commandQuotaRoute = "session";
          const reviewed = await service.control(command);
          expect(reviewed).toMatchObject({ status: "accepted" });
          expect(commands()[0]?.arguments).toMatchObject({
            expected_effect: "turn",
            expected_model: "openrouter/openai/fixture",
            expected_quota: {
              fingerprint: "4".repeat(64),
              max_age_seconds: 60,
            },
          });
          commandQuotaRoute = "unsupported";
          expect(await service.control(command)).toEqual(reviewed);
          expect(commands()).toHaveLength(1);

          const replacement = { ...cap(4), payer_state: "changed" };
          const unmeasured = {
            id: "openrouter:account-balance",
            kind: "allowance",
            unit: "usd",
            status: "unknown",
            remaining: null,
            remaining_percent: null,
            resets_at: null,
            scope: {},
          };
          commandQuotaRoute = "session";
          turnQuotaObservation = {
            ...replacement,
            buckets: [
              ...replacement.buckets,
              { ...unmeasured, scope: { surface: "openrouter-purchased" } },
            ],
          };
          await expect(
            service.send({ ...send, operationId: "invalid-purchased" }),
          ).rejects.toMatchObject({
            code: "policy_denied",
            decision: { reason: "provider_handover_unverified" },
          });
          turnQuotaObservation = {
            ...replacement,
            buckets: [...replacement.buckets, unmeasured],
          };
          await expect(
            service.send({ ...send, operationId: "payer-changed" }),
          ).rejects.toMatchObject({ code: "policy_approval_required" });
          await expect(
            service.control({
              ...command,
              operationId: "command-payer-changed",
            }),
          ).rejects.toMatchObject({ code: "policy_approval_required" });
          expect(sends()).toHaveLength(1);
          expect(commands()).toHaveLength(1);
        } finally {
          await sentinel.close();
        }
      },
    );

    it.skipIf(!sentinelPython)(
      "refuses an unavailable queue grant before handing off a message",
      async () => {
        const sentinel = await startSentinel(root, undefined, {
          conversationQueue: { limit: 1, timeout: 120 },
        });
        const local = await openService();
        const sendRequest = globalThis.fetch;
        let missing = true;
        const lookup = vi
          .spyOn(globalThis, "fetch")
          .mockImplementation((url, init) => {
            if (
              missing &&
              String(url).startsWith(`${sentinel.url}/v1/conversation-queue/`)
            )
              return Promise.resolve(new Response(null, { status: 404 }));
            return sendRequest(url, init);
          });
        try {
          await local.start(start);
          local.close();
          const open = async () =>
            ConversationService.open({
              owner: await ManagerHost.connect(descriptor),
              workspace,
              stateDirectory: join(root, "conductor"),
              policy: new SentinelPolicy({
                url: sentinel.url,
                token: sentinel.client,
                project: "fixture-project",
                actor: "fixture-actor",
              }),
            });
          service = await open();
          const request = {
            action: "queue",
            mode: "after_turn",
            conversationId: send.conversationId,
            operationId: "grant-lookup",
            turnId: "turn-1",
            text: "Wait for a confirmed queue grant",
          } as const;
          const enqueues = () =>
            calls.filter(({ name }) => name === "queue_conversation_message");
          const refused = await service.control(request);
          expect(refused).toMatchObject({
            status: "failed",
            error: { code: "policy_unavailable" },
          });
          expect(enqueues()).toHaveLength(0);
          service.close();
          missing = false;
          service = await open();
          expect(await service.control(request)).toEqual(refused);
          expect(enqueues()).toHaveLength(0);
          const retry = await service.control({
            ...request,
            operationId: "confirmed-grant",
          });
          expect(retry.status).toBe("accepted");
          expect(enqueues()).toHaveLength(1);
          expect(enqueues()[0]?.arguments).toMatchObject({
            admission_scope: expect.any(String),
            queue_policy: {
              decision_id: retry.policyDecisionId,
              max_pending: 1,
              require_quota: false,
            },
          });
        } finally {
          lookup.mockRestore();
          await sentinel.close();
        }
      },
    );

    it.skipIf(!sentinelPython)(
      "dispatches a ready queue item only under its original actor and current quota",
      async () => {
        const sentinel = await startSentinel(root);
        const local = await openService();
        const dispatchCalls = () =>
          calls.filter(({ name }) => name === "dispatch_conversation_queue");
        const openGoverned = async (actor: string, approvalId?: string) => {
          service?.close();
          service = await ConversationService.open({
            owner: await ManagerHost.connect(descriptor),
            workspace,
            stateDirectory: join(root, "conductor"),
            quotaMaxAge: 60,
            policy: new SentinelPolicy({
              url: sentinel.url,
              token: sentinel.client,
              project: "fixture-project",
              actor,
              ...(approvalId
                ? { approval: { operationKey: "queue-delivery", approvalId } }
                : {}),
            }),
          });
          return service;
        };
        const request = {
          conversationId: send.conversationId,
          queueOperationId: "queued",
          operationId: "queue-delivery",
        };
        try {
          await local.start(start);
          const governed = await openGoverned("fixture-actor");
          const queued = await governed.control({
            action: "queue",
            operationId: request.queueOperationId,
            conversationId: request.conversationId,
            turnId: "turn-1",
            text: "Wait for quota",
            mode: "after_turn",
          });
          expect(queued.status).toBe("accepted");
          expect(guardedQueue.admission_scope).toBeTruthy();
          await expect(governed.dispatchQueue(request)).rejects.toMatchObject({
            code: "busy",
          });

          queueReady = true;
          turnQuotaObservation = reading(20, true);
          await expect(governed.dispatchQueue(request)).rejects.toMatchObject({
            code: "policy_denied",
          });
          expect(dispatchCalls()).toHaveLength(0);
          const other = await openGoverned("other-actor");
          await expect(other.dispatchQueue(request)).rejects.toMatchObject({
            code: "unauthorized",
          });

          turnQuotaObservation = {
            ...reading(75, true),
            selected_model: "review-model",
          };
          const restarted = await openGoverned("fixture-actor");
          const pending = await restarted
            .dispatchQueue(request)
            .catch((error) => error);
          expect(pending).toMatchObject({ code: "policy_approval_required" });
          const approvalId = pending.decision?.approval_id;
          expect(typeof approvalId).toBe("string");
          const pendingReview = await fetch(
            `${sentinel.url}/v1/approvals/${approvalId}`,
            { headers: { authorization: `Bearer ${sentinel.operator}` } },
          );
          expect(await pendingReview.json()).toMatchObject({
            request: {
              context: {
                model: "review-model",
                queue_id: queued.queueId,
                queue_revision: 2,
              },
            },
          });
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
          const reviewed = await openGoverned("fixture-actor", approvalId);
          loseReply.add("dispatch_conversation_queue");
          expect(await reviewed.dispatchQueue(request)).toMatchObject({
            status: "uncertain",
          });
          const recovered = await openGoverned("fixture-actor");
          const accepted = await recovered.dispatchQueue(request);
          expect(accepted).toMatchObject({
            status: "accepted",
            turnId: "queued-turn",
          });
          expect(dispatchCalls()).toHaveLength(1);
          expect(dispatchCalls()[0]?.arguments).toMatchObject({
            queue_id: queued.queueId,
            expected_revision: 2,
            admission_scope: guardedQueue.admission_scope,
            policy_decision_id: accepted.policyDecisionId,
            expected_model: "review-model",
            expected_quota: {
              fingerprint: "4".repeat(64),
              max_age_seconds: 60,
            },
          });
        } finally {
          await sentinel.close();
        }
      },
    );

    it("keeps metered queues bound across credential rotation and refuses missing decisions", async () => {
      const local = await openService();
      await local.start(start);
      local.close();
      const owner = await ManagerHost.connect(descriptor);
      const stateDirectory = join(root, "conductor");
      const makePolicy = (token: string) =>
        new SentinelPolicy({
          url: "http://127.0.0.1:8080",
          token,
          actor: "fixture-actor",
          project: "fixture-project",
        });
      const meter = {
        policy: makePolicy("original-client"),
        estimateTokens: 40,
        estimateCost: { amount: "0.04", currency: "USD" },
        meterActor: "fixture-meter",
        meterToken: "original-meter",
        requirePayer: true,
      };
      const authorize = vi.fn(
        async (): Promise<string | undefined> => undefined,
      );
      const settings = {
        owner,
        workspace,
        stateDirectory,
        quotaMaxAge: 60,
        policy: {
          enforcementIdentity: meter.policy.enforcementIdentity,
          authorize,
        },
      };
      const command = {
        action: "queue",
        operationId: "protected",
        conversationId: send.conversationId,
        turnId: "turn-1",
        text: "follow up",
        mode: "after_turn",
      } as const;
      await expect(
        ConversationService.open({
          ...settings,
          turnSpend: meter,
          policy: { enforcementIdentity: "foreign", authorize },
        }),
      ).rejects.toMatchObject({ code: "configuration" });
      service = await ConversationService.open({
        ...settings,
        turnSpend: meter,
      });
      await expect(service.control(command)).rejects.toMatchObject({
        code: "policy_unavailable",
      });
      expect(
        calls.filter(({ name }) => name === "queue_conversation_message"),
      ).toHaveLength(0);
      authorize.mockResolvedValue("fixture-decision");
      expect(await service.control(command)).toMatchObject({
        status: "accepted",
      });
      service.close();
      for (const [turnSpend, due] of [
        [{ ...meter, estimateCost: { amount: "0.01", currency: "USD" } }, null],
        [{ ...meter, estimateCost: { amount: "0.04", currency: "EUR" } }, null],
        [{ ...meter, estimateCost: undefined }, null],
        [
          {
            ...meter,
            policy: makePolicy("rotated-client"),
            meterToken: "rotated-meter",
          },
          0,
        ],
      ] as const) {
        service = await ConversationService.open({ ...settings, turnSpend });
        expect(service.nextQueueCheck()).toBe(due);
        service.close();
      }
      const db = new DatabaseSync(
        join(stateDirectory, "conversations.sqlite3"),
      );
      try {
        expect(
          db
            .prepare(
              "SELECT queue_meter_authority AS meter FROM conversation_operations WHERE operation_id=?",
            )
            .get(command.operationId)?.meter,
        ).toMatch(/^[a-f0-9]{64}$/);
      } finally {
        db.close();
      }
      service = undefined;
    });

    it("preserves guarded queues recorded before journal version 24", async () => {
      const local = await openService();
      await local.start(start);
      local.close();
      const settings = {
        owner: await ManagerHost.connect(descriptor),
        workspace,
        stateDirectory: join(root, "conductor"),
        quotaMaxAge: 60,
        policy: {
          enforcementIdentity: "fixture-actor",
          authorize: async () => "fixture-decision",
        },
      };
      service = await ConversationService.open(settings);
      await service.control({
        action: "queue",
        operationId: "existing-queue",
        conversationId: send.conversationId,
        turnId: "turn-1",
        text: "legacy follow up",
        mode: "after_turn",
      });
      service.close();
      const db = new DatabaseSync(
        join(settings.stateDirectory, "conversations.sqlite3"),
      );
      try {
        db.exec(
          "ALTER TABLE conversation_operations DROP COLUMN withdrawn_grant_id; ALTER TABLE conversation_operations DROP COLUMN delegation_policy_authority; ALTER TABLE conversation_operations DROP COLUMN suite_admission; ALTER TABLE conversation_queue_releases DROP COLUMN estimate_payer_revision; ALTER TABLE conversation_operations DROP COLUMN queue_meter_authority; PRAGMA user_version=23;",
        );
      } finally {
        db.close();
      }
      service = await ConversationService.open(settings);
      expect(service.nextQueueCheck()).toBe(0);
      queueReady = true;
      turnQuotaObservation = reading(75, true);
      expect(
        await service.dispatchQueue({
          operationId: "legacy-release",
          queueOperationId: "existing-queue",
          conversationId: send.conversationId,
        }),
      ).toMatchObject({ status: "accepted" });
      expect(
        calls.filter(({ name }) => name === "dispatch_conversation_queue"),
      ).toHaveLength(1);
    });

    it("classifies turns and queued releases from the retained launch without a quota probe", async () => {
      const legacy = await openService();
      await legacy.start(start);
      const file = join(root, "grants.json");
      vi.stubEnv("CONDUCTOR_SENTINEL_CONVERSATION_DATA_ROUTE_FILE", file);
      try {
        await expect(legacy.send(send)).rejects.toMatchObject({
          code: "policy_unavailable",
        });
        legacy.close();
        const owner = await ManagerHost.connect(descriptor);
        const scope = await openWorkspaceScope(workspace);
        const grant = (allowed: boolean) =>
          writeFile(
            file,
            JSON.stringify({
              workspaces: [
                {
                  projectId: "fixture-project",
                  workingDirectory: hash(scope.workspace),
                  classification: "internal",
                  destinations: allowed
                    ? [
                        {
                          ownerRoute: owner.routeId,
                          provider: start.provider,
                          environmentId: start.environmentId,
                        },
                      ]
                    : [],
                },
              ],
            }),
          );
        const authorize = vi.fn(async () => "fixture-decision");
        service = await ConversationService.open({
          owner,
          workspace,
          stateDirectory: join(root, "conductor"),
          policy: {
            enforcementProject: "fixture-project",
            enforcementIdentity: "fixture-actor",
            authorize,
          },
        });
        await grant(true);
        expect(await service.send(send)).toMatchObject({ status: "accepted" });
        expect(authorize).toHaveBeenCalledWith(
          expect.objectContaining({
            operation: "conversation.send",
            context: expect.objectContaining({
              environment_id: start.environmentId,
              provider: start.provider,
              working_directory: hash(scope.workspace),
              conversation_data: expect.objectContaining({
                classification: "internal",
                runtime: "local",
              }),
            }),
          }),
          undefined,
        );
        queueReady = true;
        await service.control({
          action: "queue",
          operationId: "classified-queue",
          conversationId: send.conversationId,
          turnId: "turn-1",
          text: "follow up",
          mode: "after_turn",
        });
        const release = {
          operationId: "classified-release",
          queueOperationId: "classified-queue",
          conversationId: send.conversationId,
        };
        expect(guardedQueue.required_turn_evidence).toBe("data_route");
        vi.stubEnv(
          "CONDUCTOR_SENTINEL_CONVERSATION_DATA_ROUTE_FILE",
          undefined,
        );
        await expect(service.dispatchQueue(release)).rejects.toMatchObject({
          code: "unauthorized",
        });
        vi.stubEnv("CONDUCTOR_SENTINEL_CONVERSATION_DATA_ROUTE_FILE", file);
        await grant(false);
        await expect(service.dispatchQueue(release)).rejects.toMatchObject({
          code: "data_classification_denied",
        });
        expect(
          calls.filter(({ name }) => name === "dispatch_conversation_queue"),
        ).toHaveLength(0);
        await grant(true);
        await service.dispatchQueue(release);
        expect(
          calls.filter(({ name }) => name === "dispatch_conversation_queue"),
        ).toHaveLength(1);
      } finally {
        vi.unstubAllEnvs();
      }
    });

    it("checks a queued turn's expiry before a longer funded provider wait ends", async () => {
      const local = await openService();
      await local.start(start);
      local.close();
      queueReady = true;
      const owner = await ManagerHost.connect(descriptor);
      const quota = vi
        .spyOn(owner, "inspectConversationTurnQuota")
        .mockResolvedValue({
          schema: "orchestration-mcp/funded-openrouter-wait-1",
          max_age_seconds: 60,
          retry_after_seconds: 120,
        });
      service = await ConversationService.open({
        owner,
        workspace,
        stateDirectory: join(root, "conductor"),
        quotaMaxAge: 60,
        policy: {
          enforcementIdentity: "fixture-actor",
          authorize: async () => "fixture-decision",
        },
      });
      const operationId = "expiring-queue";
      await service.control({
        action: "queue",
        operationId,
        conversationId: send.conversationId,
        turnId: "turn-1",
        text: "Expire during provider cooldown",
        mode: "after_turn",
      });
      const expires = Date.now() + 15_000;
      guardedQueue.expires_at = new Date(expires).toISOString();
      await service.reconcileQueue();
      expect(service.nextQueueCheck()).toBe(expires);
      expect(
        (await service.inspectOperation(operationId)).queueRelease,
      ).toMatchObject({
        state: "waiting",
        detail: "delegation_provider_retry_waiting",
      });
      guardedQueue.status = "expired";
      const clock = vi.spyOn(Date, "now").mockReturnValue(expires + 1);
      try {
        await service.reconcileQueue();
        expect(
          (await service.inspectOperation(operationId)).queueRelease,
        ).toMatchObject({
          state: "settled",
          detail: "queue_expired",
        });
        expect(service.nextQueueCheck()).toBeNull();
        expect(quota).toHaveBeenCalledTimes(1);
        expect(
          calls.filter(({ name }) => name === "dispatch_conversation_queue"),
        ).toHaveLength(0);
      } finally {
        clock.mockRestore();
      }
    });

    it("revalidates the originating supervision action after policy allows a queued turn", async () => {
      const local = await openService();
      await local.start(start);
      local.close();
      queueReady = true;
      turnQuotaObservation = reading(75, true);
      const supervised = {
        conversationId: send.conversationId,
        turnId: "turn-1",
        text: "Apply the supervisor's review",
      };
      let revoked = false;
      let changed = false;
      let revokeOnAllow = false;
      const authorize = vi.fn(async ({ operation }: { operation: string }) => {
        if (revokeOnAllow && operation === "conversation.queue_dispatch")
          revoked = true;
        return "fixture-decision";
      });
      const options = {
        owner: await ManagerHost.connect(descriptor),
        workspace,
        stateDirectory: join(root, "conductor"),
        quotaMaxAge: 60,
        policy: { enforcementIdentity: "fixture-actor", authorize },
      };
      service = await ConversationService.open({
        ...options,
        supervisedQueueAuthority: async () => {
          if (revoked)
            throw new ConversationError("authority_revoked", "Paused monitor");
          return {
            request: {
              ...supervised,
              mode: "after_turn",
              ...(changed ? { turnId: "other-turn" } : {}),
            },
            context: {
              followup_kind: "supervision",
              monitor_id: "monitor",
              generation: 3,
            },
          };
        },
      });
      const queueOperationId = `supervision:${hash("queue-action")}`;
      await service.control({
        ...supervised,
        action: "queue",
        mode: "after_turn",
        operationId: queueOperationId,
      });
      const release = {
        conversationId: supervised.conversationId,
        queueOperationId,
        operationId: "dispatched-after-approval",
      };
      const withoutAuthority = await ConversationService.open(options);
      try {
        expect(await withoutAuthority.reconcileQueue()).toEqual({ checked: 0 });
        expect(await withoutAuthority.reconcileSupervisedQueue()).toEqual({
          checked: 0,
        });
        expect(withoutAuthority.nextQueueCheck()).toBeNull();
        await expect(
          withoutAuthority.dispatchSupervisedQueue(release),
        ).rejects.toMatchObject({ code: "not_found" });
        await expect(
          withoutAuthority.dispatchQueue(release),
        ).rejects.toMatchObject({ code: "unsupported" });
      } finally {
        withoutAuthority.close();
      }

      expect(service.nextQueueCheck()).toBe(0);
      changed = true;
      await expect(
        service.dispatchSupervisedQueue(release),
      ).rejects.toMatchObject({
        code: "authority_revoked",
      });
      changed = false;
      revokeOnAllow = true;
      expect(await service.reconcileSupervisedQueue()).toEqual({ checked: 1 });
      expect(
        (await service.inspectOperation(queueOperationId)).queueRelease,
      ).toMatchObject({
        state: "settled",
        detail: "authority_revoked",
      });
      expect(service.nextQueueCheck()).toBeNull();
      const ordinary = "ordinary-queue";
      await service.control({
        ...supervised,
        action: "queue",
        mode: "after_turn",
        operationId: ordinary,
      });
      expect(service.nextQueueCheck()).toBe(0);
      await expect(
        service.dispatchSupervisedQueue({
          ...release,
          queueOperationId: ordinary,
        }),
      ).rejects.toMatchObject({ code: "not_found" });
      expect(await service.reconcileSupervisedQueue()).toEqual({ checked: 0 });
      expect(
        (await service.inspectOperation(ordinary)).queueRelease,
      ).toBeUndefined();
      expect(authorize).toHaveBeenCalledWith(
        expect.objectContaining({
          operation: "conversation.queue_dispatch",
          context: expect.objectContaining({
            followup_kind: "supervision",
            monitor_id: "monitor",
            generation: 3,
          }),
        }),
        undefined,
      );
      expect(
        calls.filter(({ name }) => name === "dispatch_conversation_queue"),
      ).toHaveLength(0);
    });

    it
      .skipIf(!sentinelPython)
      .each([
        "approved",
        "rejected",
        "edited",
        "payer changed",
        "reviewed handover",
      ] as const)(
      "recovers automatic queue review after %s",
      async (outcome) => {
        const sentinel = await startSentinel(root);
        const originalNow = Date.now.bind(Date);
        let elapsed = 0;
        const clock = vi
          .spyOn(Date, "now")
          .mockImplementation(() => originalNow() + elapsed);
        const local = await openService();
        const dispatches = () =>
          calls.filter(({ name }) => name === "dispatch_conversation_queue");
        const openReconciler = async () => {
          service?.close();
          service = await ConversationService.open({
            owner: await ManagerHost.connect(descriptor),
            workspace,
            stateDirectory: join(root, "conductor"),
            quotaMaxAge: 60,
            policy: new SentinelPolicy({
              url: sentinel.url,
              token: sentinel.client,
              project: "fixture-project",
              actor: "fixture-actor",
            }),
          });
          return service;
        };
        const queueOperationId = "automatically-dispatched";
        try {
          await local.start(start);
          const controller = await openReconciler();
          loseReply.add("queue_conversation_message");
          const enqueued = await controller.control({
            action: "queue",
            operationId: queueOperationId,
            conversationId: send.conversationId,
            turnId: "turn-1",
            text: "Release after quota and review",
            mode: "after_turn",
          });
          expect(enqueued.status).toBe("uncertain");
          await controller.reconcileQueue();
          expect(
            await controller.inspectOperation(queueOperationId),
          ).toMatchObject({
            status: "accepted",
            queueRelease: { state: "waiting", detail: "busy" },
          });
          queueReady = true;
          turnQuotaObservation = reading(20, true);
          elapsed += 10_100;
          await controller.reconcileQueue();
          expect(
            (await controller.inspectOperation(queueOperationId)).queueRelease,
          ).toMatchObject({
            state: "waiting",
            detail: "no_matching_allow",
          });
          expect(dispatches()).toHaveLength(0);

          const handover = outcome === "reviewed handover";
          if (handover) {
            // An ordinary headroom grant cannot release the queue to a new account.
            turnQuotaObservation = {
              ...reading(75, true),
              payer_state: "changed",
            };
            elapsed += 10_100;
            await controller.reconcileQueue();
            expect(
              (await controller.inspectOperation(queueOperationId))
                .queueRelease,
            ).toMatchObject({
              state: "waiting",
              detail: "independent_review_required",
            });
            expect(dispatches()).toHaveLength(0);
          }
          turnQuotaObservation = {
            ...reading(75, true),
            selected_model: "review-model",
            ...(handover && { payer_state: "changed" }),
          };
          elapsed += 10_100;
          await controller.reconcileQueue();
          const pending = (await controller.inspectOperation(queueOperationId))
            .queueRelease;
          if (!pending) throw new Error("The queue has no retained review");
          expect(pending.state).toBe("review");
          expect(typeof pending.approvalId).toBe("string");
          if (handover) {
            const response = await fetch(
              `${sentinel.url}/v1/approvals/${pending.approvalId}`,
              { headers: { authorization: `Bearer ${sentinel.operator}` } },
            );
            expect(response.status).toBe(200);
            const request = (await response.json()).request;
            expect(request).toMatchObject({
              operation: "conversation.queue_dispatch",
              context: {
                quota_payer_state: "changed",
                provider: "codex",
                model: "review-model",
                quota_allowance: { remaining: { percent: 75 } },
              },
            });
            expect(JSON.stringify(request)).not.toContain(
              "Release after quota and review",
            );
          }
          const afterRestart = await openReconciler();
          elapsed += 10_100;
          await afterRestart.reconcileQueue();
          expect(
            (await afterRestart.inspectOperation(queueOperationId))
              .queueRelease,
          ).toMatchObject({
            state: "review",
            approvalId: pending.approvalId,
            dispatchKey: pending.dispatchKey,
          });
          expect(dispatches()).toHaveLength(0);

          const review = async (
            approvalId: string | null,
            resolution: string,
          ) => {
            expect(typeof approvalId).toBe("string");
            const response = await fetch(
              `${sentinel.url}/v1/approvals/${approvalId}/review`,
              {
                method: "POST",
                headers: {
                  authorization: `Bearer ${sentinel.operator}`,
                  "content-type": "application/json",
                },
                body: JSON.stringify({ resolution }),
              },
            );
            expect(response.status).toBe(200);
          };
          await review(
            pending.approvalId,
            outcome === "rejected" ? "rejected" : "approved",
          );
          elapsed += 10_100;
          if (outcome === "rejected") {
            turnQuotaObservation = {
              ...reading(90, true),
              selected_model: "review-model",
            };
            await afterRestart.reconcileQueue();
            elapsed += 10_100;
            expect(await afterRestart.reconcileQueue()).toEqual({ checked: 0 });
            expect(
              (await afterRestart.inspectOperation(queueOperationId))
                .queueRelease,
            ).toMatchObject({
              state: "rejected",
              approvalId: pending.approvalId,
              nextCheckAt: null,
            });
            expect(dispatches()).toHaveLength(0);
            return;
          }
          if (outcome === "edited") {
            queueRevision += 1;
            await afterRestart.reconcileQueue();
            const stale = (
              await afterRestart.inspectOperation(queueOperationId)
            ).queueRelease;
            expect(stale).toMatchObject({
              state: "waiting",
              detail: "approval_request_mismatch",
              approvalId: null,
            });
            expect(stale?.dispatchKey).not.toBe(pending.dispatchKey);
            elapsed += 10_100;
            await afterRestart.reconcileQueue();
            const replacement = (
              await afterRestart.inspectOperation(queueOperationId)
            ).queueRelease;
            expect(replacement?.state).toBe("review");
            expect(typeof replacement?.approvalId).toBe("string");
            expect(replacement?.approvalId).not.toBe(pending.approvalId);
            expect(dispatches()).toHaveLength(0);
            return;
          }
          if (outcome === "payer changed") {
            refuseQueuedPayer = true;
            loseReply.add("dispatch_conversation_queue");
            await afterRestart.reconcileQueue();
            expect(
              (await afterRestart.inspectOperation(queueOperationId))
                .queueRelease,
            ).toMatchObject({
              state: "checking_receipt",
              dispatchKey: pending.dispatchKey,
            });
            const afterLoss = await openReconciler();
            loseReply.delete("dispatch_conversation_queue");
            elapsed += 10_100;
            await afterLoss.reconcileQueue();
            const stale = (await afterLoss.inspectOperation(queueOperationId))
              .queueRelease;
            expect(stale).toMatchObject({
              state: "waiting",
              detail: "quota_evidence_changed",
              approvalId: null,
            });
            expect(stale?.dispatchKey).not.toBe(pending.dispatchKey);
            expect(dispatches()).toHaveLength(1);
            turnQuotaObservation = {
              ...reading(75, true),
              selected_model: "review-model",
            };
            elapsed += 10_100;
            await afterLoss.reconcileQueue();
            const replacement = (
              await afterLoss.inspectOperation(queueOperationId)
            ).queueRelease;
            expect(replacement?.state).toBe("review");
            expect(replacement?.approvalId).not.toBe(pending.approvalId);
            expect(dispatches()).toHaveLength(1);
            await review(replacement?.approvalId ?? null, "approved");
            elapsed += 10_100;
            await afterLoss.reconcileQueue();
            const released = (
              await afterLoss.inspectOperation(queueOperationId)
            ).queueRelease;
            expect(released, JSON.stringify(released)).toMatchObject({
              state: "dispatched",
              dispatchKey: replacement?.dispatchKey,
            });
            expect(dispatches()).toHaveLength(2);
            expect(dispatches()[1]?.arguments.operation_id).not.toBe(
              dispatches()[0]?.arguments.operation_id,
            );
            return;
          }
          dropQueueBeforeReceipt = true;
          await afterRestart.reconcileQueue();
          expect(
            (await afterRestart.inspectOperation(queueOperationId))
              .queueRelease,
          ).toMatchObject({
            state: "checking_receipt",
            dispatchKey: pending.dispatchKey,
          });
          const afterLoss = await openReconciler();
          loseReply.add("dispatch_conversation_queue");
          elapsed += 10_100;
          await afterLoss.reconcileQueue();
          expect(
            (await afterLoss.inspectOperation(queueOperationId)).queueRelease,
          ).toMatchObject({
            state: "checking_receipt",
            dispatchKey: pending.dispatchKey,
          });
          elapsed += 10_100;
          await afterLoss.reconcileQueue();
          expect(
            (await afterLoss.inspectOperation(queueOperationId)).queueRelease,
          ).toMatchObject({
            state: "dispatched",
            dispatchKey: pending.dispatchKey,
            nextCheckAt: null,
          });
          expect(
            await afterLoss.inspectOperation(pending.dispatchKey),
          ).toMatchObject({
            status: "accepted",
            turnId: "queued-turn",
          });
          expect(dispatches()).toHaveLength(2);
          expect(dispatches()[0]?.arguments.operation_id).toBe(
            dispatches()[1]?.arguments.operation_id,
          );
        } finally {
          clock.mockRestore();
          await sentinel.close();
        }
      },
    );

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

      await symlink(root, join(workspace, "outside"), "junction");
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
        const executionId = (
          initial.structuredContent as { executionId?: unknown }
        )?.executionId;
        expect(executionId).toEqual(expect.any(String));
        expect(
          await client.callTool({
            name: "read_terminal_output",
            arguments: { executionId, fromOffset: 0, maxBytes: 2 },
          }),
        ).toMatchObject({ structuredContent: { next_offset: 2 } });
        expect(calls.at(-1)).toMatchObject({ arguments: { max_bytes: 2 } });
        expect(
          await client.callTool({
            name: "read_terminal_output",
            arguments: { executionId, maxBytes: 1 },
          }),
        ).toMatchObject({
          isError: true,
          structuredContent: { code: "invalid_terminal_page" },
        });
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

    it("keeps Suite supervisor startup keys scoped to Codex", async () => {
      const requirement = vi.fn().mockResolvedValue({ state: "unconfigured" });
      const authorizeDispatch = vi.fn(async () => true);
      const monitorId = "suite-supervisor";
      const operationId = `supervision:${hash([monitorId, "launch", "1"])}`;
      const local = await ConversationService.open({
        owner: await ManagerHost.connect(descriptor, 2_000),
        workspace,
        stateDirectory: join(root, "conductor"),
        scopedConversationOwner: true,
        suiteSupervisorStartupKey: () => "suite-create:unexpected",
        policy: {
          enforcementIdentity: "fixture-actor",
          conversationProviderRequirement: requirement,
          authorize: vi.fn().mockResolvedValue("fixture-policy"),
        },
      });
      service = local;
      expect(local.supportsSupervisedProviderStarts).toBe(true);
      await expect(async () =>
        local.startSupervised(
          { ...start, operationId, provider: "opencode" },
          {
            monitorId,
            ownerContext: "suite-monitor",
            evaluationId: "evaluation",
            revision: 1,
            generation: 1,
            lineageDigest: "lineage",
            canDispatch: () => true,
            authorizeDispatch,
          },
        ),
      ).rejects.toMatchObject({ code: "authority_required" });
      expect(requirement).not.toHaveBeenCalled();
      expect(authorizeDispatch).not.toHaveBeenCalled();
      expect(
        calls.filter(({ name }) => name === "start_conversation"),
      ).toHaveLength(0);
    });

    it.each(["codex", "opencode"] as const)(
      "retains legacy %s supervisor starts and unconfigured owner routing",
      async (provider) => {
        const local = await openService();
        const monitorId = "legacy-supervision-monitor";
        const supervisorKey = (generation: number) =>
          `supervision:${hash([monitorId, "launch", String(generation)])}`;
        const legacyInput = {
          ...start,
          provider,
          operationId: supervisorKey(1),
        };
        const retained = await local.start(legacyInput, undefined, () => true);
        expect(retained.status).toBe("completed");
        local.close();
        service = undefined;

        const requirement = vi
          .fn()
          .mockResolvedValue({ state: "unconfigured" });
        service = await ConversationService.open({
          owner: await ManagerHost.connect(descriptor, 2_000),
          workspace,
          stateDirectory: join(root, "conductor"),
          policy: {
            enforcementIdentity: "fixture-actor",
            conversationProviderRequirement: requirement,
            authorize: vi.fn().mockResolvedValue("fixture-policy"),
          },
        });
        const authorizeDispatch = vi.fn(async () => true);
        const authority = {
          monitorId,
          evaluationId: "legacy-evaluation",
          revision: 1,
          generation: 1,
          lineageDigest: "retained-lineage",
          canDispatch: () => true,
          authorizeDispatch,
        };
        expect(await service.startSupervised(legacyInput, authority)).toEqual(
          retained,
        );
        expect(authorizeDispatch).not.toHaveBeenCalled();
        expect(requirement).not.toHaveBeenCalled();

        const unconfigured = await service.startSupervised(
          { ...start, provider, operationId: supervisorKey(2) },
          { ...authority, evaluationId: "next-evaluation", generation: 2 },
        );
        expect(unconfigured.status).toBe("completed");
        expect(authorizeDispatch).toHaveBeenCalledTimes(1);
        expect(requirement).toHaveBeenCalledTimes(1);
      },
    );

    it("rechecks a changed batch limit before starting the next wave", async () => {
      let enforceNewLimit = true;
      const owner = await ManagerHost.connect(descriptor, 2_000);
      service = await ConversationService.open({
        owner,
        workspace,
        stateDirectory: join(root, "conductor"),
        policy: {
          enforcementIdentity: "fixture",
          verifyDecisionPrincipal: async (decision, owner) => {
            expect(decision).toBe("allowed");
            expect([
              "conversation.batch",
              "conversation.start",
              "conversation.native_start",
            ]).toContain(owner.operation);
          },
          authorize: async ({ operation }) => {
            if (
              operation === "conversation.batch" &&
              enforceNewLimit &&
              receipts.size > 0
            )
              throw new SentinelPolicyError(
                "policy_denied",
                "Batch no longer allowed.",
              );
            return "allowed";
          },
        },
      });
      const member = {
        mode: "conversation" as const,
        provider: "codex" as const,
        environmentId: "fixture",
        cwd: ".",
      };
      const request = {
        operationId: "policy-change",
        concurrency: 1,
        launches: [member, member],
      };
      await expect(service.startParallel(request)).rejects.toMatchObject({
        code: "policy_denied",
      });
      expect(receipts.size).toBe(1);
      enforceNewLimit = false;
      const done = await service.startParallel(request);
      expect(done.members.map((member) => member.status)).toEqual([
        "completed",
        "completed",
      ]);
      enforceNewLimit = true;
      expect(await service.startParallel(request)).toEqual(done);
      expect(receipts.size).toBe(2);
    });

    it("finishes the current batch wave before reporting an outage and binds retries without a payer window", async () => {
      const owner = await ManagerHost.connect(descriptor, 2_000);
      let unavailable = true;
      const open = (identity: string) =>
        ConversationService.open({
          owner,
          workspace,
          stateDirectory: join(root, "conductor"),
          policy: {
            enforcementIdentity: identity,
            verifyDecisionPrincipal: async (decision, owner) => {
              expect(decision).toBe("permitted");
              expect([
                "conversation.batch",
                "conversation.start",
                "conversation.native_start",
              ]).toContain(owner.operation);
            },
            authorize: async ({ operation }) => {
              if (operation === "conversation.native_start" && unavailable)
                throw new SentinelPolicyError(
                  "policy_unavailable",
                  "Retry after the outage.",
                );
              return "permitted";
            },
          },
        });
      service = await open("original");
      const request = {
        operationId: "mixed-outage",
        concurrency: 2,
        launches: [
          {
            mode: "native" as const,
            provider: "codex" as const,
            profile: "work",
            environmentId: "fixture",
            cwd: ".",
          },
          {
            mode: "conversation" as const,
            provider: "codex" as const,
            environmentId: "fixture",
            cwd: ".",
          },
        ],
      };
      await expect(service.startParallel(request)).rejects.toMatchObject({
        code: "policy_unavailable",
      });
      // The caller can close immediately after the failure. Its peer must
      // already have a recoverable receipt, with no dispatch still running.
      expect(activeLaunches).toBe(0);
      expect(receipts.size).toBe(1);
      service.close();
      unavailable = false;
      service = await open("other");
      await expect(service.startParallel(request)).rejects.toMatchObject({
        code: "authority_changed",
      });
      expect(receipts.size).toBe(1);
      service.close();
      service = await open("original");
      const completed = await service.startParallel(request);
      expect(completed.members.map((member) => member.status)).toEqual([
        "completed",
        "completed",
      ]);
      expect(receipts.size).toBe(2);
      expect(
        calls.filter(({ name }) => name === "start_conversation"),
      ).toHaveLength(1);
      expect(
        calls.filter(({ name }) => name === "start_terminal_execution"),
      ).toHaveLength(1);
    });

    it("keeps batch reviews and unavailable policy retryable while recording a terminal denial", async () => {
      const owner = await ManagerHost.connect(descriptor, 2_000);
      let attempt = 0;
      const authorize = vi.fn(async ({ operation }: { operation: string }) => {
        if (operation !== "conversation.native_start") return "admitted";
        if (++attempt === 1)
          throw new SentinelPolicyError(
            "policy_approval_required",
            "Review the launch.",
          );
        if (attempt === 2)
          throw new SentinelPolicyError(
            "policy_unavailable",
            "Retry the launch.",
          );
        throw new SentinelPolicyError("policy_denied", "No terminal grant.", {
          schema_version: 1,
          effect: "DENY",
          reason: "no_matching_allow",
          decision_id: "no-terminal",
        });
      });
      service = await ConversationService.open({
        owner,
        workspace,
        stateDirectory: join(root, "conductor"),
        policy: {
          authorize,
          enforcementIdentity: "fixture",
          verifyDecisionPrincipal: async (decision, owner) => {
            expect(decision).toBe("admitted");
            expect([
              "conversation.batch",
              "conversation.start",
              "conversation.native_start",
            ]).toContain(owner.operation);
          },
        },
      });
      const request = {
        operationId: "reviewed-batch",
        concurrency: 1,
        launches: [
          {
            mode: "native" as const,
            provider: "codex" as const,
            profile: "work",
            environmentId: "fixture",
            cwd: ".",
          },
          {
            mode: "conversation" as const,
            provider: "codex" as const,
            environmentId: "fixture",
            cwd: ".",
          },
        ],
      };
      for (const code of ["policy_approval_required", "policy_unavailable"]) {
        await expect(service.startParallel(request)).rejects.toMatchObject({
          code,
        });
        expect(peakLaunches).toBe(0);
      }
      const result = await service.startParallel(request);
      expect(result.members).toMatchObject([
        {
          status: "failed",
          kind: "native-start",
          policyDecisionId: "no-terminal",
          error: { code: "policy_denied" },
        },
        { status: "completed", kind: "start" },
      ]);
      expect(await service.startParallel(request)).toEqual(result);
      expect(attempt).toBe(3);
      expect(
        calls.filter(({ name }) => name === "start_terminal_execution"),
      ).toHaveLength(0);
      expect(
        calls.filter(({ name }) => name === "start_conversation"),
      ).toHaveLength(1);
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

      // Simulate opening a batch recorded before provider authority was stored.
      const oldJournal = new DatabaseSync(
        join(root, "conductor", "conversations.sqlite3"),
      );
      try {
        oldJournal.exec(`
          DROP TRIGGER conversation_operations_operation_insert;
          DROP TRIGGER conversation_operations_operation_update;
          ALTER TABLE conversation_operations DROP COLUMN withdrawn_grant_id; ALTER TABLE conversation_operations DROP COLUMN delegation_policy_authority; ALTER TABLE conversation_operations DROP COLUMN suite_admission; ALTER TABLE conversation_queue_releases DROP COLUMN estimate_payer_revision; ALTER TABLE conversation_operations DROP COLUMN queue_meter_authority;
          ALTER TABLE conversation_operations DROP COLUMN batch_policy_authority;
          ALTER TABLE conversation_operations DROP COLUMN close_session_id;
          ALTER TABLE conversation_operations DROP COLUMN delegation_route_authority;
          ALTER TABLE conversation_operations DROP COLUMN delegation_route_started;
          ALTER TABLE conversation_operations DROP COLUMN delegation_funded;
          ALTER TABLE conversation_queue_releases DROP COLUMN estimate_subject;
          ALTER TABLE conversation_operations DROP COLUMN automation_origin;
          ALTER TABLE conversation_operations DROP COLUMN delegation_handoff;
          ALTER TABLE conversation_operations DROP COLUMN batch_provider_authority;
          PRAGMA user_version = 16;
        `);
      } finally {
        oldJournal.close();
      }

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
