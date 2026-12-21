import { execFile, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdtemp, readFile, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { Client } from "@modelcontextprotocol/client";
import { StdioClientTransport } from "@modelcontextprotocol/client/stdio";
import { expect, test, vi } from "vitest";
import {
  SentinelPolicy,
  SentinelPolicyError,
} from "../packages/core/operations/dist/sentinel.js";
import {
  ManagerHost,
  ManagerHostError,
} from "../packages/integrations/manager-suite/dist/index.js";
import { ConversationService } from "../packages/orchestration/conversation/dist/index.js";
import { openLocalConversationService } from "../packages/orchestration/conversation/dist/local.js";
import {
  hash,
  openWorkspaceScope,
} from "../packages/orchestration/conversation/dist/scope.js";
import { ConversationTurnSpend } from "../packages/orchestration/conversation/dist/turn-spend.js";
import { verifyManagedTurnTransfer } from "./fixtures/managed-turn-transfer.js";
import {
  sentinelPython as fixtureSentinelPython,
  installSessionCloseReview,
  startSentinel,
  turnRejections,
} from "./fixtures/sentinel.js";

const python = process.env.CONDUCTOR_FIXTURE_PYTHON;
const suite = process.env.CONDUCTOR_SUITE_ROOT;
const codex = process.env.CONDUCTOR_MANAGED_CODEX_FIXTURE;
const execute = promisify(execFile);
const windows = process.platform === "win32";
const windowsLauncher = process.env.CM_TEST_COMMAND_LAUNCHER;

test("a payer handover needs a current independent review receipt", async () => {
  const policy = new SentinelPolicy({
    url: "http://127.0.0.1",
    token: "fixture",
    project: "fixture-project",
    actor: "fixture-actor",
  });
  const send = vi.spyOn(globalThis, "fetch");
  try {
    for (const operation of [
      "conversation.send",
      "conversation.steer",
      "conversation.queue_dispatch",
    ]) {
      const request = {
        operation,
        operationKey: "turn",
        target: "session",
        scope: "workspace",
        route: "a".repeat(64),
        intentDigest: "b".repeat(64),
        context: { quota_payer_state: "changed" },
      };
      for (const evidence of [
        {},
        { approval_id: "review" },
        { provider_handover_reviewed: true },
      ]) {
        send.mockResolvedValueOnce(
          Response.json({
            schema_version: 1,
            decision_id: "decision",
            effect: "ALLOW",
            reason: "allowed",
            ...evidence,
          }),
        );
        await expect(policy.authorize(request)).rejects.toMatchObject({
          code: "policy_unavailable",
        });
      }
    }
  } finally {
    send.mockRestore();
  }
});

test.each([
  ["claude", undefined, "completed"],
  ["copilot", undefined, "completed"],
  ["claude", "init", "completed"],
  ["claude", "init", "failed"],
  ["claude", undefined, "cancelled"],
] as const)(
  "%s Chat settles only complete SDK usage on its original thread and route (command %s, status %s)",
  async (sdkChat, commandName, status) => {
    const policy = new SentinelPolicy({
      url: "http://127.0.0.1:9876",
      token: "test",
      actor: "actor",
      project: "project",
      mode: "enforce",
    });
    const row = {
      conversation_id: randomUUID(),
      decision_id: randomUUID(),
      native_thread_id: randomUUID(),
      owner_operation_id: randomUUID(),
      state: "reserved" as const,
      ...(commandName && { command_name: commandName }),
    };
    vi.spyOn(policy, "pendingConversationTurns").mockResolvedValue({
      reservations: [row],
      next_after: "",
    });
    const settle = vi
      .spyOn(policy, "settleConversationTurn")
      .mockResolvedValue({ ...row, state: "settled" });
    const child = randomUUID();
    const turn = randomUUID();
    const operation = {
      operation_id: row.owner_operation_id,
      target_id: row.conversation_id,
      child_operation_id: child,
      tool: commandName
        ? "run_conversation_command"
        : "send_conversation_message",
      status: "completed",
      result: {
        operation_id: child,
        status: "accepted",
        result: { turn_id: turn, native_turn_id: null },
      },
    };
    const usage = {
      schema: `conversation-manager/${sdkChat}-turn-tokens-1`,
      native_thread_id: row.native_thread_id,
      native_turn_id: `${sdkChat}:${"b".repeat(64)}`,
      input_tokens: 16,
      output_tokens: 2,
    };
    const inspect = vi.fn();
    const owner = ManagerHost.embeddedOwner("worker", inspect);
    const options = {
      policy,
      estimateTokens: 40,
      meterActor: "meter",
      meterToken: "test",
    };
    const local = new ConversationTurnSpend(
      { ...options, sdkChat },
      owner,
      "scope",
    );
    const ordinary = new ConversationTurnSpend(options, owner, "scope");
    expect(local.queueAuthority).not.toBe(ordinary.queueAuthority);
    const reconcile = async (
      meter: ConversationTurnSpend,
      evidence: unknown,
    ) => {
      inspect.mockResolvedValueOnce({ operation }).mockResolvedValueOnce({
        schema: "conversation-manager/turn-result-1",
        operation_id: child,
        turn_id: turn,
        status,
        ...(status === "failed" && {
          provider_rejection: "provider_rate_limited",
        }),
        metered_usage: evidence,
      });
      await meter.reconcile({ after: "", limit: 8 });
    };
    for (const evidence of [
      undefined,
      { ...usage, native_thread_id: randomUUID() },
      { ...usage, native_turn_id: "other" },
      { ...usage, output_tokens: -1 },
      { ...usage, input_tokens: 0, output_tokens: 0 },
      { ...usage, input_tokens: Number.MAX_SAFE_INTEGER },
      { ...usage, schema: "conversation-manager/codex-first-turn-tokens-1" },
    ]) {
      await reconcile(local, evidence);
    }
    await reconcile(ordinary, usage);
    const other = new ConversationTurnSpend(
      { ...options, sdkChat: sdkChat === "claude" ? "copilot" : "claude" },
      owner,
      "scope",
    );
    expect(other.queueAuthority).not.toBe(local.queueAuthority);
    await reconcile(other, usage);
    expect(settle).not.toHaveBeenCalled();
    await reconcile(local, usage);
    expect(settle).toHaveBeenCalledExactlyOnceWith(
      "test",
      expect.objectContaining({
        decision_id: row.decision_id,
        owner_attempt_id: child,
        turn_id: turn,
        status,
        ...(status === "failed" && {
          provider_rejection: "provider_rate_limited",
        }),
        native_thread_id: row.native_thread_id,
        native_turn_id: usage.native_turn_id,
        input_tokens: 16,
        output_tokens: 2,
      }),
    );
  },
);

test("Claude Chat payer lookup requires the enrolled local SDK thread", async () => {
  const policy = new SentinelPolicy({
    url: "http://127.0.0.1:9876",
    token: "test",
    actor: "actor",
    project: "project",
    mode: "enforce",
  });
  const lookup = vi
    .spyOn(policy, "inspectConversationTurnPayer")
    .mockResolvedValue({ payer_revision: 2 });
  const inspect = vi.fn();
  const owner = ManagerHost.embeddedOwner("worker", inspect);
  const options = {
    policy,
    estimateTokens: 40,
    meterActor: "meter",
    meterToken: "test",
    sdkChat: "claude" as const,
  };
  const enrolled = new ConversationTurnSpend(
    { ...options, requirePayer: true },
    owner,
    "scope",
  );
  const ordinary = new ConversationTurnSpend(options, owner, "scope");
  const payer = {
    owner_id: "suite",
    conversation_id: "chat",
    native_thread_id: "sdk-thread",
  };
  const session = {
    turn_spend_binding_version: 1,
    session_ref: { adapter_id: "claude-sdk", native_session_id: "sdk-thread" },
    payer_binding: payer,
  };
  expect(enrolled.queueAuthority).not.toBe(ordinary.queueAuthority);
  for (const change of [
    { payer_binding: undefined },
    { payer_binding: { ...payer, conversation_id: "other" } },
    { payer_binding: { ...payer, native_thread_id: "other" } },
    { session_ref: { ...session.session_ref, adapter_id: "native-codex" } },
    {
      delegation_spend: {
        reservation_id: "r",
        assignment_id: "a",
        assignment_attempt_id: "b",
      },
    },
  ]) {
    inspect.mockResolvedValueOnce({ ...session, ...change });
    await expect(enrolled.inspectPayer("chat")).rejects.toBeDefined();
  }
  inspect.mockResolvedValueOnce(session);
  await expect(ordinary.capture("chat", "attempt")).rejects.toMatchObject({
    code: "turn_meter_unsupported",
  });
  expect(lookup).not.toHaveBeenCalled();
  inspect.mockResolvedValueOnce(session);
  await expect(enrolled.inspectPayer("chat")).resolves.toEqual({
    payer_revision: 2,
  });
  expect(lookup).toHaveBeenCalledWith({
    payer_owner_id: "suite",
    conversation_id: "chat",
    native_thread_id: "sdk-thread",
    scope: "scope",
  });
});

test("payer reads bind the owner, revision and exact estimate page before release", async () => {
  const policy = new SentinelPolicy({
    url: "http://127.0.0.1:9876",
    token: "test",
    actor: "actor",
    project: "project",
    mode: "enforce",
  });
  let revision = 2;
  vi.spyOn(policy, "inspectConversationTurnPayer").mockImplementation(
    async () => ({ payer_revision: revision }),
  );
  const binding = {
    owner_id: "private-owner",
    conversation_id: "chat",
    native_thread_id: "private-thread",
    project_id: "project",
    enrollment_ready: true,
  };
  const owner = ManagerHost.embeddedOwner(
    "worker",
    vi.fn(async () => ({
      turn_spend_binding_version: 1,
      session_ref: {
        adapter_id: "native-codex",
        native_session_id: binding.native_thread_id,
      },
      payer_binding: binding,
    })),
  );
  const meter = new ConversationTurnSpend(
    {
      policy,
      estimateTokens: 40,
      meterActor: "meter",
      meterToken: "test",
      requirePayer: true,
    },
    owner,
    "scope",
  );
  const authorize = vi.fn(async () => "grant");
  const access = { authorize };
  await expect(meter.describePayer("chat", access)).resolves.toMatchObject({
    owner_id: binding.owner_id,
  });
  expect(authorize).toHaveBeenLastCalledWith(
    expect.objectContaining({
      operation: "conversation.inspect_turn_payer_owner",
    }),
  );
  authorize.mockImplementationOnce(async () => {
    revision++;
    return "grant";
  });
  await expect(meter.readPayerStatus("chat", access)).rejects.toMatchObject({
    code: "state_changed",
  });
  expect(authorize).toHaveBeenLastCalledWith(
    expect.objectContaining({ operation: "conversation.inspect_turn_payer" }),
  );
  let nextAfter = "private-next";
  const readPage = () =>
    meter.readPayerEstimates("chat", access, "private-cursor", () => ({
      requests: [
        {
          operationId: "private-operation",
          estimateSubject: "private-subject",
        },
      ],
      nextAfter,
    }));
  await expect(readPage()).resolves.toMatchObject({ nextAfter });
  expect(authorize).toHaveBeenLastCalledWith(
    expect.objectContaining({
      operation: "conversation.list_turn_estimates",
      target: "chat",
      context: expect.objectContaining({
        cursor_digest: hash("private-cursor"),
        limit: 100,
        payer_view_revision: expect.any(String),
      }),
    }),
  );
  authorize.mockImplementationOnce(async () => {
    nextAfter = "private-new";
    return "grant";
  });
  await expect(readPage()).rejects.toMatchObject({ code: "state_changed" });
  authorize.mockImplementationOnce(async () => {
    binding.owner_id = "private-replacement";
    return "grant";
  });
  await expect(readPage()).rejects.toMatchObject({ code: "state_changed" });
  expect(JSON.stringify(authorize.mock.calls)).not.toContain("private-");
});

test("workflow stage refusal releases only a confirmed unsubmitted turn", async () => {
  const policy = new SentinelPolicy({
    url: "http://127.0.0.1:9876",
    token: "test",
    actor: "actor",
    project: "project",
    mode: "enforce",
  });
  const row = {
    conversation_id: randomUUID(),
    decision_id: randomUUID(),
    native_thread_id: randomUUID(),
    owner_operation_id: `turn-${"c".repeat(64)}`,
    state: "reserved" as const,
  };
  vi.spyOn(policy, "pendingConversationTurns").mockResolvedValue({
    reservations: [row],
    next_after: "",
  });
  const settle = vi
    .spyOn(policy, "settleConversationTurn")
    .mockResolvedValue({ ...row, state: "unsubmitted" });
  const operation = {
    operation_id: row.owner_operation_id,
    target_id: row.conversation_id,
    child_operation_id: randomUUID(),
    tool: "send_conversation_message",
    status: "failed",
    error: {
      code: "workflow_turn_required",
      message: "Start a separate metered workflow stage",
    },
  };
  const missing = {
    available: false,
    code: "not_found",
    message: "Operation not found",
  };
  const inspect = vi.fn();
  const owner = ManagerHost.embeddedOwner("worker", inspect);
  const meter = new ConversationTurnSpend(
    { policy, estimateTokens: 40, meterActor: "meter", meterToken: "test" },
    owner,
    "scope",
  );
  for (const evidence of [
    { operation },
    { operation, sdk_evidence: { ...missing, code: "unavailable" } },
    {
      operation,
      sdk_evidence: { ...missing, result: { turn_id: "accepted" } },
    },
    {
      operation,
      sdk_evidence: {
        operation_id: operation.child_operation_id,
        status: "accepted",
        result: { turn_id: "accepted" },
      },
    },
    ...[
      { status: "uncertain" },
      { status: "unsupported" },
      { result: {} },
      { child_operation_id: "invalid" },
      { target_id: randomUUID() },
      { operation_id: "other" },
      { tool: "steer_conversation" },
    ].map((change) => ({
      operation: { ...operation, ...change },
      sdk_evidence: missing,
    })),
  ]) {
    inspect.mockResolvedValueOnce(evidence);
    await meter.reconcile({ after: "", limit: 8 });
    expect(settle).not.toHaveBeenCalled();
  }
  inspect.mockResolvedValueOnce({ operation, sdk_evidence: missing });
  await meter.reconcile({ after: "", limit: 8 });
  expect(inspect).toHaveBeenLastCalledWith(
    "inspect_execution_operation",
    { operation_id: row.owner_operation_id },
    false,
    undefined,
  );
  expect(settle).toHaveBeenCalledExactlyOnceWith("test", {
    decision_id: row.decision_id,
    owner_operation_id: row.owner_operation_id,
    status: "unsubmitted",
    queue_id: undefined,
    queue_revision: undefined,
  });
});

test.each([false, true])(
  "captured OpenCode refusal requires the same unused worker attempt (queue %s)",
  async (queued) => {
    const policy = new SentinelPolicy({
      url: "http://127.0.0.1:9876",
      token: "test",
      actor: "actor",
      project: "project",
      mode: "enforce",
    });
    const row = {
      conversation_id: randomUUID(),
      decision_id: randomUUID(),
      native_thread_id: randomUUID(),
      owner_operation_id: `turn-${"e".repeat(64)}`,
      state: "reserved" as const,
      ...(queued && { queue_id: randomUUID(), queue_revision: 3 }),
    };
    vi.spyOn(policy, "pendingConversationTurns").mockResolvedValue({
      reservations: [row],
      next_after: "",
    });
    const settle = vi
      .spyOn(policy, "settleConversationTurn")
      .mockResolvedValue({ ...row, state: "unsubmitted" });
    const inspect = vi.fn();
    const meter = new ConversationTurnSpend(
      { policy, estimateTokens: 40, meterActor: "meter", meterToken: "test" },
      ManagerHost.embeddedOwner("worker", inspect),
      "scope",
    );
    const proof = `sha256:${"a".repeat(64)}`;
    const child = randomUUID();
    const operation = {
      operation_id: row.owner_operation_id,
      target_id: row.conversation_id,
      child_operation_id: child,
      tool: queued
        ? "dispatch_conversation_queue"
        : "send_conversation_message",
      status: "failed",
      capture_refusal: proof,
      error: {
        code: "resource_unavailable",
        message: "Report server unavailable",
      },
    };
    const recovery = {
      unsubmitted_capture: proof,
      ...(queued && { queue_handoff: "unsubmitted" }),
    };
    const sdk = {
      schema: "conversation-manager/operation-1",
      operation_id: child,
      status: "failed",
      result: null,
      recovery,
      error: {
        code: operation.error.code,
        operation_id: child,
        uncertain: false,
        recovery,
      },
    };
    for (const change of [
      { status: "uncertain" },
      { operation_id: randomUUID() },
      { result: { turn_id: "accepted" } },
      {
        recovery: {
          ...recovery,
          unsubmitted_capture: `sha256:${"b".repeat(64)}`,
        },
      },
      {
        recovery: {
          ...recovery,
          queue_handoff: queued ? undefined : "unsubmitted",
        },
      },
      { error: { ...sdk.error, uncertain: true } },
      { error: { ...sdk.error, recovery: {} } },
      { error: { ...sdk.error, operation_id: randomUUID() } },
    ]) {
      inspect.mockResolvedValueOnce({
        operation,
        sdk_evidence: { ...sdk, ...change },
      });
      await meter.reconcile({ after: "", limit: 8 });
      expect(settle).not.toHaveBeenCalled();
    }
    // Even a normally final code must not override contradictory evidence.
    inspect.mockResolvedValueOnce({
      operation: { ...operation, error: { ...operation.error, code: "busy" } },
      sdk_evidence: sdk,
    });
    await meter.reconcile({ after: "", limit: 8 });
    expect(settle).not.toHaveBeenCalled();
    inspect.mockResolvedValueOnce({ operation, sdk_evidence: sdk });
    await meter.reconcile({ after: "", limit: 8 });
    expect(settle).toHaveBeenCalledExactlyOnceWith("test", {
      decision_id: row.decision_id,
      owner_operation_id: row.owner_operation_id,
      status: "unsubmitted",
      queue_id: row.queue_id,
      queue_revision: row.queue_revision,
    });
  },
);

const modes = [
  ["shared close", "enrolled"],
  ["contradictory counters", "enrolled"],
  ["explicit", "legacy"],
  ["queued after-turn", "legacy"],
  ["explicit", "enrolled"],
  ["queued after-turn", "enrolled"],
  ["active steering", "legacy"],
  ["active steering", "enrolled"],
  ["finalized cost", "enrolled"],
  ["finite command", "enrolled"],
  ["attested estimate", "enrolled"],
  ["attested queue", "enrolled"],
  ["provider continuations", "enrolled"],
  ["rejected provider continuations", "enrolled"],
  ["late start reply and rejected provider continuations", "enrolled"],
  ["unmetered rejected provider continuations", "enrolled"],
  ["queued usage baseline recovery", "enrolled"],
  ["missing usage baseline", "enrolled"],
  ["provider rejection", "enrolled"],
  ["provider handover", "enrolled"],
  ["provider handover during history", "enrolled"],
  ["expired payer owner", "enrolled"],
  ["renewed payer owner", "enrolled"],
  ["revoked queued payer owner", "enrolled"],
  ["revoked launch grant", "legacy"],
] as const;
test
  .skipIf(
    !python ||
      !suite ||
      !fixtureSentinelPython ||
      !codex ||
      (windows && !windowsLauncher),
  )
  .each(
    modes.filter(
      ([kind]) =>
        kind !== "shared close" || process.env.CONDUCTOR_NATIVE_CODEX_BINARY,
    ),
  )(
  "reserves and settles the exact standalone Codex %s send under %s payer rules",
  async (kind, payerMode) => {
    const sharedClose = kind === "shared close";
    const binary = sharedClose
      ? process.env.CONDUCTOR_NATIVE_CODEX_BINARY
      : codex;
    const sentinelPython = fixtureSentinelPython;
    if (
      !python ||
      !suite ||
      !binary ||
      !sentinelPython ||
      (windows && !windowsLauncher)
    )
      throw new Error("Configure the native owner fixture.");
    const root = await realpath(
      await mkdtemp(join(tmpdir(), "conductor-turn-spend-")),
    );
    const releaseFirstTurn = () =>
      writeFile(join(root, "release-first-turn"), "");
    const steering = kind === "active steering";
    const cost = kind === "finalized cost";
    const transferCost = kind === "explicit" && payerMode === "enrolled";
    const queuedEstimate = kind === "attested queue";
    const attested = kind === "attested estimate" || queuedEstimate;
    const providerRejection = kind === "provider rejection";
    const automatic = kind.endsWith("provider continuations");
    const missingCounters =
      kind === "unmetered rejected provider continuations";
    const rejectedContinuation = kind.endsWith(
      "rejected provider continuations",
    );
    const duringHistory = kind === "provider handover during history";
    const providerHandover = kind === "provider handover" || duringHistory;
    const expireOwner = kind === "expired payer owner";
    const renewOwner = kind === "renewed payer owner";
    const revokeQueued = kind === "revoked queued payer owner";
    const queuedBaseline = kind === "queued usage baseline recovery";
    const afterTurn = kind === "queued after-turn";
    const autoQueue = afterTurn && payerMode === "enrolled";
    const before = new Date();
    const after = new Date(before.getTime() + (expireOwner ? 300_000 : 60_000));
    const advanceClock = join(root, "advance-clock");
    const sentinel = await startSentinel(
      root,
      cost ? 160 : steering || missingCounters ? 120 : 70,
      {
        conversationQueue: {
          limit: 2,
          // Both payer modes reopen the owner before dispatching guidance.
          timeout: 180,
        },
        ...(cost ? { dailyCostLimit: "0.10" } : {}),
        ...(transferCost ? { dailyCostLimit: "0.20" } : {}),
        ...(attested ? { estimateAgeSeconds: 30 } : {}),
        ...(attested || expireOwner
          ? {
              clock: {
                before: before.toISOString(),
                after: after.toISOString(),
                marker: advanceClock,
              },
            }
          : {}),
      },
    );
    let metered: ConversationService | undefined;
    let closeOwner: (() => Promise<void>) | undefined;
    try {
      const sentinelAdmin = async (...args: string[]) => {
        const { stdout } = await execute(sentinelPython, [
          "-m",
          "sentinel.cli",
          "--db",
          join(root, "sentinel.sqlite3"),
          ...args,
        ]);
        return JSON.parse(stdout);
      };
      const changeGrant = async (
        ownerId: string,
        action: "revoke-owner" | "renew-owner",
      ) => {
        const result = await sentinelAdmin(
          "budget",
          "turn-payer",
          action,
          "fixture-project",
          "--owner-id",
          ownerId,
          "--generation",
          "1",
          "--operator",
          "admin",
          "--reason",
          "Change the grant before native dispatch.",
        );
        expect(result.generation).toBe(action === "revoke-owner" ? 1 : 2);
      };
      let grantOwnerId: string | undefined;
      const requirePayer = payerMode === "enrolled";
      const payerConfig = join(root, "payer-owner.json");
      if (requirePayer) {
        const dispatcher = await sentinelAdmin(
          "credential",
          "issue",
          "--project",
          "fixture-project",
          "--actor",
          "fixture-dispatcher",
          "--role",
          "operator",
        );
        const writing = execute(python, [
          "-c",
          [
            "import json, sys",
            "sys.path.insert(0, sys.argv[1])",
            "from orchestration_mcp.broker import write_private",
            "write_private(sys.argv[2], json.load(sys.stdin))",
          ].join("\n"),
          join(suite, "mcps", "orchestration", "src"),
          payerConfig,
        ]);
        writing.child.stdin?.end(
          JSON.stringify({
            url: sentinel.url,
            token: dispatcher.token,
            strict: true,
            workspaces: { [join(root, "workspace")]: "fixture-project" },
          }),
        );
        await writing;
        await sentinelAdmin(
          "budget",
          "turn-payer",
          "enforcement",
          "required",
          "--reason",
          "Qualify owner-backed native thread payer enrollment.",
        );
      }
      if (sharedClose) {
        await installSessionCloseReview(root);
        await execute(sentinelPython, [
          "-c",
          `import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
saved = s.get_policy("conversation-send-model")
policy = saved["draft"]
rule, = [r for r in policy["rules"] if r["id"] == "verified-turn-model"]
rule["when"]["value"] = "gpt-5.4"
draft = s.save_draft(policy, expected_generation=saved["draft_generation"])
s.publish(policy["id"], expected_generation=draft["draft_generation"])`,
          join(root, "sentinel.sqlite3"),
        ]);
      }
      const ownerProcess = spawn(
        python,
        [
          fileURLToPath(
            new URL("./fixtures/turn-spend-owner.py", import.meta.url),
          ),
          root,
          suite,
          binary,
          ...(sharedClose
            ? [
                "--native-codex-binary",
                "--short-thread-unload",
                "--shared-process",
              ]
            : ["--hold-first-turn"]),
          ...(automatic ? ["--hold-provider-resume"] : []),
          ...(steering || cost ? ["--steering-spend"] : []),
          ...(kind === "finite command" ? ["--meter-command-turn"] : []),
        ],
        {
          stdio: ["pipe", "pipe", "inherit"],
          env: {
            ...process.env,
            ...(requirePayer
              ? { SUITE_CONDUCTOR_SENTINEL_PAYER_CONFIG: payerConfig }
              : {}),
          },
        },
      );
      const exited = new Promise((resolve) =>
        ownerProcess.once("close", resolve),
      );
      const lines = createInterface({ input: ownerProcess.stdout });
      closeOwner = async () => {
        lines.close();
        ownerProcess.stdin.end();
        await exited;
      };
      const first = await lines[Symbol.asyncIterator]().next();
      if (first.done)
        throw new Error("The native owner stopped during startup.");
      const { descriptor, workspace, environmentId, native } = JSON.parse(
        first.value,
      );
      const stateDirectory = join(root, "state");
      const owner = await ManagerHost.connect(descriptor);
      const pendingTurns = async (includeSteering = false) => {
        const { scope } = await openWorkspaceScope(workspace);
        const response = await fetch(
          `${sentinel.url}/v1/conversation-turn-spend/pending`,
          {
            method: "POST",
            headers: {
              authorization: `Bearer ${sentinel.client}`,
              "content-type": "application/json",
            },
            body: JSON.stringify({
              scope: hash(scope),
              route: owner.routeId,
              after: "",
              limit: 10,
              include_steering: includeSteering,
            }),
          },
        );
        expect(response.status).toBe(200);
        return response.json();
      };
      const revokeLaunch = kind === "revoked launch grant";
      if (revokeLaunch) {
        await execute(sentinelPython, [
          "-c",
          `import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
for key, operation in (("conversation-quota", "conversation.start"), ("fork-test", "conversation.fork")):
    rule = dict(id="allow", effect="ALLOW", reason="Verify the retained permission grant.",
                when=dict(field="resource_id", op="exists"))
    draft = s.save_draft(dict(schema_version=1, id=key, operation=operation,
        scope={"type":"project", "id":"fixture-project"}, rules=[rule]),
        expected_generation=s.get_policy(key)["draft_generation"] if key == "conversation-quota" else 0)
    s.publish(key, expected_generation=draft["draft_generation"])`,
          join(root, "sentinel.sqlite3"),
        ]);
      }
      const direct = await ConversationService.open({
        owner,
        workspace,
        stateDirectory,
        ...(revokeLaunch && {
          policy: new SentinelPolicy({
            url: sentinel.url,
            token: sentinel.client,
            project: "fixture-project",
            actor: "fixture-actor",
          }),
        }),
      });
      const started = await direct.start({
        operationId: "start",
        provider: "codex",
        model: sharedClose ? "gpt-5.4" : "fixture-model",
        ...(sharedClose && { codexServerMode: "shared" as const }),
        environmentId,
        cwd: workspace,
        ...(revokeLaunch && { permissionMode: "read-only" as const }),
      });
      if (revokeLaunch) {
        try {
          if (!started.conversationId) throw new Error(JSON.stringify(started));
          const conversationId = started.conversationId;
          const launch = (await sentinelAdmin("audit")).find(
            (event: {
              kind: string;
              payload: { request?: { operation?: string } };
            }) =>
              event.kind === "decision" &&
              event.payload.request?.operation === "conversation.start",
          );
          expect(launch.payload.decision.codex_permission_mode).toBe(
            "read-only",
          );
          const firstTurn = await direct.send({
            conversationId,
            operationId: "initial-turn",
            text: "Establish the fork boundary.",
          });
          expect(firstTurn.status).toBe("accepted");
          await vi.waitFor(
            async () =>
              expect(await owner.inspect(conversationId)).toMatchObject({
                active_turn: null,
              }),
            { timeout: 15_000 },
          );
          const fork = (operationId: string) =>
            direct.control({ action: "fork", conversationId, operationId });
          const child = await fork("before-revocation");
          expect(child, JSON.stringify(child)).toMatchObject({
            status: "completed",
            conversationId: expect.any(String),
          });
          if (!child.conversationId)
            throw new Error("Expected a fork receipt.");
          const branch = (await sentinelAdmin("audit")).find(
            (event: {
              kind: string;
              payload: { request?: { operation?: string } };
            }) =>
              event.kind === "decision" &&
              event.payload.request?.operation === "conversation.fork",
          );
          expect(branch.payload.decision.fork_launch_decision_id).toBe(
            launch.reference,
          );
          expect(
            await sentinelAdmin(
              "decision-grant",
              "revoke",
              "fixture-project",
              branch.reference,
              "--operator",
              "admin",
              "--reason",
              "Withdraw this branch.",
            ),
          ).toMatchObject({
            kind: "conversation_fork",
            state: "revoked",
          });
          const send = vi.spyOn(owner, "send");
          try {
            await expect(
              direct.send({
                conversationId: child.conversationId,
                operationId: "revoked-branch",
                text: "This branch must not receive a new prompt.",
              }),
            ).rejects.toMatchObject({
              code: "policy_denied",
              decision: { reason: "worker_grant_inactive" },
            });
            expect(send).not.toHaveBeenCalled();
          } finally {
            send.mockRestore();
          }
          expect(await fork("unaffected-sibling")).toMatchObject({
            status: "completed",
          });
          const revoked = await sentinelAdmin(
            "decision-grant",
            "revoke",
            "fixture-project",
            launch.reference,
            "--operator",
            "admin",
            "--reason",
            "Withdraw access to derived conversations.",
          );
          expect(revoked).toMatchObject({
            kind: "codex_access",
            state: "revoked",
          });
          const nativeControl = vi.spyOn(owner, "control");
          try {
            await expect(fork("after-revocation")).rejects.toMatchObject({
              code: "policy_denied",
              decision: { reason: "codex_access_grant_inactive" },
            });
            expect(nativeControl).not.toHaveBeenCalled();
          } finally {
            nativeControl.mockRestore();
          }
        } finally {
          direct.close();
        }
        return;
      }
      direct.close();
      const conversationId = started.conversationId;
      if (!conversationId)
        throw new Error("The native thread was not started.");
      expect(
        await owner.send({
          conversationId,
          operationId: "mismatched-thread",
          text: "metered:wrong-thread",
          expectedNativeThread: "some-other-thread",
        }),
      ).toMatchObject({
        status: "failed",
        error: { code: "native_thread_changed" },
      });
      vi.stubEnv("CONDUCTOR_MANAGER_DESCRIPTOR", descriptor);
      vi.stubEnv("CONDUCTOR_WORKSPACE", workspace);
      vi.stubEnv("CONDUCTOR_STATE_DIR", stateDirectory);
      vi.stubEnv("CONDUCTOR_AUTHORITY", "standalone");
      vi.stubEnv("CONDUCTOR_SENTINEL_URL", sentinel.url);
      vi.stubEnv("CONDUCTOR_SENTINEL_PROJECT", "fixture-project");
      vi.stubEnv("CONDUCTOR_SENTINEL_ACTOR", "fixture-actor");
      vi.stubEnv("CONDUCTOR_SENTINEL_TOKEN", sentinel.client);
      vi.stubEnv("CONDUCTOR_SENTINEL_TURN_TOKEN_ESTIMATE", "40");
      const retryAt = Math.floor(Date.now() / 1000) + 180;
      if (providerHandover || (steering && requirePayer)) {
        vi.stubEnv(
          "CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS",
          steering ? "60" : "300",
        );
        await execute(sentinelPython, [
          "-c",
          `import sys
from sentinel import Sentinel
sentinel = Sentinel(sys.argv[1])
rule = dict(id="review-payer-change", effect="REQUIRE_APPROVAL", independent_reviewer=True,
    reason="Review the provider allowance used by the saved conversation",
    when=dict(field="context.quota_payer_state", op="eq", value="changed"))
draft = sentinel.save_draft(dict(schema_version=1, id="provider-handover", operation=sys.argv[2],
    scope={"type": "project", "id": "fixture-project"}, rules=[rule]))
sentinel.publish("provider-handover", expected_generation=draft["draft_generation"])`,
          join(root, "sentinel.sqlite3"),
          steering ? "conversation.steer" : "conversation.send",
        ]);
      }
      if (providerRejection) {
        vi.stubEnv("CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS", "60");
        await writeFile(join(native, "provider-limit-next"), "");
        await writeFile(join(native, "retry-reset-at"), String(retryAt));
        await execute(sentinelPython, [
          "-c",
          `import sys
from sentinel import Sentinel
sentinel = Sentinel(sys.argv[1])
rule = dict(id="provider-reset-observed", effect="DENY", reason="Wait for the verified allowance reset",
    guard=dict(field="context.quota_state", op="eq", value="exhausted"),
    when=dict(field="context.quota_retry_at", op="eq", value=int(sys.argv[2])))
draft = sentinel.save_draft(dict(schema_version=1, id="provider-retry", operation="conversation.send",
    scope={"type": "project", "id": "fixture-project"}, rules=[rule]))
sentinel.publish("provider-retry", expected_generation=draft["draft_generation"])`,
          join(root, "sentinel.sqlite3"),
          String(retryAt),
        ]);
      }
      if (attested)
        vi.stubEnv("CONDUCTOR_SENTINEL_TURN_ESTIMATE_SOURCE", "plan");
      if (cost || transferCost) {
        vi.stubEnv("CONDUCTOR_SENTINEL_TURN_COST_ESTIMATE", "0.04");
        vi.stubEnv("CONDUCTOR_SENTINEL_TURN_COST_CURRENCY", "USD");
      }
      vi.stubEnv("CONDUCTOR_SENTINEL_TURN_METER_ACTOR", "fixture-meter");
      vi.stubEnv(
        "CONDUCTOR_SENTINEL_TURN_PAYER_REQUIRED",
        requirePayer ? "1" : "",
      );
      vi.stubEnv("CONDUCTOR_SENTINEL_TURN_METER_TOKEN", sentinel.client);
      metered = await openLocalConversationService();
      const rejectMeterChange = async (queueOperationId: string) => {
        const policy = new SentinelPolicy({
          url: sentinel.url,
          token: sentinel.client,
          project: "fixture-project",
          actor: "fixture-actor",
        });
        const original = {
          policy,
          estimateTokens: 40,
          meterActor: "fixture-meter",
          meterToken: sentinel.meter,
          requirePayer,
          ...(attested && { estimateSource: "plan" }),
        };
        for (const turnSpend of [
          undefined,
          { ...original, estimateTokens: 1 },
          { ...original, meterActor: "another-meter" },
          ...(requirePayer ? [{ ...original, requirePayer: false }] : []),
          ...(attested ? [{ ...original, estimateSource: undefined }] : []),
        ]) {
          const reduced = await ConversationService.open({
            owner,
            workspace,
            stateDirectory,
            policy,
            turnSpend,
          });
          try {
            await expect(
              reduced.dispatchQueue({
                conversationId,
                queueOperationId,
                operationId: "without-original-meter",
              }),
            ).rejects.toMatchObject({ code: "turn_budget_unavailable" });
            expect(await reduced.reconcileQueue()).toEqual({ checked: 0 });
            expect(reduced.nextQueueCheck()).toBeNull();
          } finally {
            reduced.close();
          }
        }
      };
      const input = {
        conversationId,
        operationId: "one",
        text: automatic ? "metered:provider-resume" : "metered:first",
      };
      if (
        kind === "explicit" ||
        afterTurn ||
        steering ||
        kind === "finite command"
      ) {
        await sentinelAdmin(
          "budget",
          "admission",
          "turn-meter",
          "fixture-project",
          "required",
        );
      }
      if (kind === "explicit" && !requirePayer) {
        const unmetered = await ConversationService.open({
          owner,
          workspace,
          stateDirectory,
          policy: new SentinelPolicy({
            url: sentinel.url,
            token: sentinel.client,
            project: "fixture-project",
            actor: "fixture-actor",
            mode: "enforce",
          }),
        });
        try {
          await expect(
            unmetered.send({ ...input, operationId: "without-meter" }),
          ).rejects.toMatchObject({ code: "policy_denied" });
          await expect(
            readFile(join(native, "turns.jsonl")),
          ).rejects.toMatchObject({ code: "ENOENT" });
        } finally {
          unmetered.close();
        }
      }
      await expect(metered.send(input)).rejects.toMatchObject({
        code: "policy_unavailable",
      });
      metered.close();
      vi.stubEnv("CONDUCTOR_SENTINEL_TURN_METER_TOKEN", sentinel.meter);
      metered = await openLocalConversationService();
      if (requirePayer) {
        await expect(metered.send(input)).rejects.toMatchObject({
          code: "turn_payer_unavailable",
        });
        const state = (await owner.inspect(conversationId)) as {
          payer_binding: { owner_id: string; native_thread_id: string };
        };
        const binding = state.payer_binding;
        grantOwnerId = binding.owner_id;
        expect(binding).toMatchObject({
          conversation_id: conversationId,
          project_id: "fixture-project",
          enrollment_ready: true,
        });
        await sentinelAdmin(
          "budget",
          "turn-payer",
          "grant-owner",
          "fixture-project",
          "--owner-id",
          binding.owner_id,
          "--operator",
          "fixture-reviewer",
          "--dispatch-operator",
          "fixture-dispatcher",
          "--reason",
          "Grant the actual isolated native owner.",
          ...(expireOwner ? ["--expires-at", after.toISOString()] : []),
        );
        const cli = fileURLToPath(
          new URL(
            "../packages/orchestration/conversation/dist/cli.js",
            import.meta.url,
          ),
        );
        const enroll = () =>
          new Promise<string>((resolve, reject) => {
            const child = execFile(
              process.execPath,
              [cli, "turn-payer-enroll"],
              {
                env: {
                  ...process.env,
                  CONDUCTOR_SENTINEL_TURN_PAYER_OPERATOR_TOKEN:
                    sentinel.operator,
                },
              },
              (error, stdout) => (error ? reject(error) : resolve(stdout)),
            );
            child.stdin?.end(JSON.stringify({ conversationId }));
          });
        expect(JSON.parse(await enroll())).toEqual({ payer_revision: 1 });
        expect(JSON.parse(await enroll())).toEqual({ payer_revision: 1 });
        const { scope } = await openWorkspaceScope(workspace);
        expect(
          await owner.send({
            conversationId,
            operationId: "no-matching-reservation",
            text: "metered:unfunded",
            expectedNativeThread: binding.native_thread_id,
            expectedTurnPayer: {
              payer_owner_id: binding.owner_id,
              native_thread_id: binding.native_thread_id,
              payer_revision: 1,
              scope: hash(scope),
            },
          }),
        ).toMatchObject({
          status: "failed",
          error: { code: "payer_binding_changed" },
        });
        if (expireOwner || renewOwner) {
          const send = ManagerHost.prototype.send;
          const intercept = vi
            .spyOn(ManagerHost.prototype, "send")
            .mockImplementationOnce(async function (
              this: ManagerHost,
              request,
            ) {
              expect(request.expectedTurnPayer).toMatchObject({
                payer_revision: 1,
              });
              if (expireOwner) {
                await writeFile(advanceClock, "");
              } else {
                await changeGrant(binding.owner_id, "revoke-owner");
                await changeGrant(binding.owner_id, "renew-owner");
              }
              return send.call(this, request);
            });
          const refused = await metered.send(input);
          intercept.mockRestore();
          expect(refused, JSON.stringify(refused)).toMatchObject({
            status: "failed",
            error: {
              code: expireOwner
                ? "payer_dispatch_denied"
                : "payer_binding_changed",
            },
          });
          await expect(
            readFile(join(native, "turns.jsonl")),
          ).rejects.toMatchObject({ code: "ENOENT" });
          await vi.waitFor(
            async () =>
              expect(await pendingTurns()).toMatchObject({ reservations: [] }),
            { timeout: 14_000 },
          );
          const fresh = { ...input, operationId: "under-current-owner" };
          if (expireOwner) {
            await expect(metered.send(fresh)).rejects.toMatchObject({
              code: "turn_payer_unavailable",
            });
            await expect(
              readFile(join(native, "turns.jsonl")),
            ).rejects.toMatchObject({ code: "ENOENT" });
          } else {
            expect(JSON.parse(await enroll())).toEqual({ payer_revision: 2 });
            const accepted = await metered.send(fresh);
            expect(accepted).toMatchObject({ status: "accepted" });
            await releaseFirstTurn();
            await vi.waitFor(
              async () =>
                expect(
                  (await readFile(join(native, "turns.jsonl"), "utf8"))
                    .trim()
                    .split("\n"),
                ).toHaveLength(1),
              { timeout: 8_000 },
            );
            expect(await metered.send(fresh)).toEqual(accepted);
          }
          return;
        }
        const issueForeign = (role: "client" | "meter") =>
          sentinelAdmin(
            "credential",
            "issue",
            "--project",
            "another-project",
            "--actor",
            `another-${role}`,
            "--role",
            role,
          );
        const [foreignClient, foreignMeter] = await Promise.all([
          issueForeign("client"),
          issueForeign("meter"),
        ]);
        const foreignPolicy = new SentinelPolicy({
          url: sentinel.url,
          project: "another-project",
          actor: "another-client",
          token: foreignClient.token,
        });
        const foreign = await ConversationService.open({
          owner,
          workspace,
          stateDirectory,
          policy: foreignPolicy,
          turnSpend: {
            policy: foreignPolicy,
            estimateTokens: 40,
            meterActor: "another-meter",
            meterToken: foreignMeter.token,
            requirePayer: true,
          },
        });
        try {
          await expect(
            foreign.send({
              ...input,
              operationId: "foreign-project",
            }),
          ).rejects.toMatchObject({ code: "turn_payer_unavailable" });
        } finally {
          foreign.close();
        }
        await expect(
          readFile(join(native, "turns.jsonl")),
        ).rejects.toMatchObject({
          code: "ENOENT",
        });
      }
      if (attested) {
        const service = metered;
        const post = async (path: string, token: string, body: object) => {
          const response = await fetch(`${sentinel.url}/v1/${path}`, {
            method: "POST",
            headers: {
              authorization: `Bearer ${token}`,
              "content-type": "application/json",
            },
            body: JSON.stringify(body),
          });
          return { status: response.status, body: await response.json() };
        };
        const missingSubject = async (turn: typeof input) => {
          try {
            await service.send(turn);
          } catch (error) {
            if (!(error instanceof SentinelPolicyError)) throw error;
            expect(error.decision).toMatchObject({
              reason: "budget_estimate_unverified",
              estimate_subject: {
                operation: "conversation.send",
                intent_digest: expect.any(String),
              },
            });
            if (error.decision?.estimate_subject)
              return error.decision.estimate_subject;
          }
          throw new Error("Expected a missing exact forecast.");
        };
        const subject = await missingSubject(input);
        const cli = fileURLToPath(
          new URL(
            "../packages/orchestration/conversation/dist/cli.js",
            import.meta.url,
          ),
        );
        const discovery = execute(process.execPath, [cli, "send"]);
        discovery.child.stdin?.end(JSON.stringify(input));
        await expect(discovery).rejects.toMatchObject({
          stderr: expect.stringContaining(JSON.stringify(subject)),
        });
        await expect(
          readFile(join(native, "turns.jsonl")),
        ).rejects.toMatchObject({ code: "ENOENT" });
        const attest = (id: string, forecast: typeof subject, when: Date) =>
          post("usage-estimates/attestations", sentinel.meter, {
            schema_version: 1,
            attestation_id: id,
            source_ref: "exact-turn-fixture",
            ...forecast,
            observed_at: when.toISOString(),
            estimate: { tokens: 40 },
          });
        if (queuedEstimate) {
          expect(await attest("first-send", subject, before)).toMatchObject({
            status: 200,
          });
          const firstTurn = await service.send(input);
          if (!firstTurn.turnId) throw new Error("Expected the first turn.");
          const operationId = "queued-forecast";
          const queued = await service.control({
            action: "queue",
            mode: "after_turn",
            turnId: firstTurn.turnId,
            conversationId,
            operationId,
            text: "metered:queued",
          });
          if (!queued.queueId) throw new Error("Expected a guarded queue.");
          const queueId = queued.queueId;
          const turns = async () =>
            (await readFile(join(native, "turns.jsonl"), "utf8"))
              .trim()
              .split("\n");
          await releaseFirstTurn();
          await vi.waitFor(
            async () =>
              expect(
                await owner.inspectQueueAdmission(conversationId, queueId),
              ).toMatchObject({ ready: true }),
            { timeout: 8_000 },
          );
          await rejectMeterChange(operationId);
          const pollRelease = async (detail: string | null) => {
            const host = metered;
            if (!host) throw new Error("The queue host is closed.");
            await vi.waitFor(
              async () => {
                await host.reconcileQueue();
                expect(
                  (await host.inspectOperation(operationId)).queueRelease,
                ).toMatchObject({ detail });
              },
              { timeout: windows ? 45_000 : 15_000, interval: 200 },
            );
            const release = (await host.inspectOperation(operationId))
              .queueRelease;
            if (!release) throw new Error("Expected a retained release.");
            return release;
          };
          const waiting = await pollRelease("budget_estimate_unverified");
          expect(waiting).toMatchObject({
            state: "waiting",
            estimateSubject: {
              operation: "conversation.queue_dispatch",
              intent_digest: expect.any(String),
            },
          });
          if (!waiting.estimateSubject)
            throw new Error("Expected the queued estimate subject.");
          expect(await turns()).toHaveLength(1);
          service.close();
          metered = await openLocalConversationService();
          const inspect = execute(process.execPath, [cli, "operation"]);
          inspect.child.stdin?.end(JSON.stringify({ operationId }));
          expect(JSON.parse((await inspect).stdout)).toMatchObject({
            queueRelease: waiting,
          });
          expect(
            await attest(
              "first-queue-forecast",
              waiting.estimateSubject,
              before,
            ),
          ).toMatchObject({ status: 200 });
          const dispatch = ManagerHost.prototype.dispatchQueue;
          const expire = vi
            .spyOn(ManagerHost.prototype, "dispatchQueue")
            .mockImplementationOnce(async function (
              this: ManagerHost,
              request,
            ) {
              if (!dispatch)
                throw new Error("Expected the queue owner method.");
              await writeFile(advanceClock, "");
              return dispatch.call(this, request);
            });
          const retrying = await pollRelease("budget_estimate_invalidated");
          expire.mockRestore();
          expect(retrying.dispatchKey).not.toBe(waiting.dispatchKey);
          expect(retrying.estimateSubject).toBeUndefined();
          expect(
            await metered.inspectOperation(waiting.dispatchKey),
          ).toMatchObject({
            status: "failed",
            error: { code: "budget_estimate_invalidated" },
          });
          expect(await turns()).toHaveLength(1);
          const held = await pollRelease("budget_estimate_unverified");
          expect(held.dispatchKey).toBe(retrying.dispatchKey);
          if (!held.estimateSubject)
            throw new Error("Expected the replacement queue estimate subject.");
          expect(held.estimateSubject.intent_digest).not.toBe(
            waiting.estimateSubject.intent_digest,
          );
          expect(
            await attest(
              "replacement-queue-forecast",
              held.estimateSubject,
              after,
            ),
          ).toMatchObject({ status: 200 });
          const delivered = await pollRelease(null);
          expect(delivered.state).toBe("dispatched");
          expect(delivered.estimateSubject).toBeUndefined();
          expect(delivered.dispatchKey).toBe(held.dispatchKey);
          await vi.waitFor(async () => expect(await turns()).toHaveLength(2), {
            timeout: 8_000,
          });
          expect(await metered.reconcileQueue()).toEqual({ checked: 0 });
          expect(
            await metered.dispatchQueue({
              conversationId,
              operationId: delivered.dispatchKey,
              queueOperationId: operationId,
            }),
          ).toMatchObject({ status: "accepted" });
          expect(await turns()).toHaveLength(2);
          return;
        }
        expect(
          await attest(
            "wrong-turn",
            { ...subject, intent_digest: "f".repeat(64) },
            before,
          ),
        ).toMatchObject({ status: 200 });
        expect(await missingSubject(input)).toEqual(subject);
        expect(
          await attest("original-estimate", subject, before),
        ).toMatchObject({ status: 200 });
        const send = ManagerHost.prototype.send;
        const stale = vi
          .spyOn(ManagerHost.prototype, "send")
          .mockImplementationOnce(async function (this: ManagerHost, request) {
            await writeFile(advanceClock, "");
            return send.call(this, request);
          });
        const denied = await service.send(input);
        stale.mockRestore();
        expect(denied, JSON.stringify(denied)).toMatchObject({
          status: "failed",
          error: { code: "budget_estimate_invalidated" },
        });
        await expect(
          readFile(join(native, "turns.jsonl")),
        ).rejects.toMatchObject({ code: "ENOENT" });
        await vi.waitFor(
          async () =>
            expect(
              await post("conversation-turn-spend/pending", sentinel.client, {
                scope: subject.scope,
                route: subject.owner_route,
                after: "",
                limit: 10,
              }),
            ).toMatchObject({ status: 200, body: { reservations: [] } }),
          { timeout: 14_000 },
        );
        const retry = { ...input, operationId: "after-estimate-expiry" };
        const freshSubject = await missingSubject(retry);
        expect(freshSubject.intent_digest).not.toBe(subject.intent_digest);
        expect(await attest("new-estimate", freshSubject, after)).toMatchObject(
          { status: 200 },
        );
        const accepted = await service.send(retry);
        expect(accepted, JSON.stringify(accepted)).toMatchObject({
          status: "accepted",
        });
        await releaseFirstTurn();
        await vi.waitFor(
          async () =>
            expect(
              (await readFile(join(native, "turns.jsonl"), "utf8"))
                .trim()
                .split("\n"),
            ).toHaveLength(1),
          { timeout: 8_000 },
        );
        expect(await service.send(retry)).toEqual(accepted);
        return;
      }
      // Keep the first reservation live until the denial is observed. The
      // native turn can finish to release the queued item during this pause.
      const pending = vi
        .spyOn(SentinelPolicy.prototype, "pendingConversationTurns")
        .mockResolvedValue(undefined);
      if (kind.startsWith("late start reply") || missingCounters)
        await writeFile(join(native, "late-start-reply"), "");
      const accepted = await metered.send(input);
      expect(accepted).toMatchObject({
        status: "accepted",
        turnId: expect.any(String),
      });
      const usage = async () => {
        const response = await fetch(`${sentinel.url}/v1/token-usage`, {
          headers: { authorization: `Bearer ${sentinel.operator}` },
        });
        expect(response.status).toBe(200);
        return response.json();
      };
      const nativeTurnCount = async () =>
        (await readFile(join(native, "turns.jsonl"), "utf8")).trim().split("\n")
          .length;
      if (kind === "contradictory counters") {
        await writeFile(join(native, "counter-conflict"), "total");
        const turn = accepted.turnId;
        if (!turn) throw new Error("Missing native turn.");
        await releaseFirstTurn();
        await vi.waitFor(
          async () => {
            const result = await owner.result(conversationId, turn);
            expect(result).toMatchObject({ status: "completed" });
            expect(result).not.toHaveProperty("metered_usage");
          },
          { timeout: 15_000 },
        );
        metered.close();
        pending.mockRestore();
        const read = vi.spyOn(ManagerHost.prototype, "result");
        metered = await openLocalConversationService();
        await vi.waitFor(
          () => expect(read).toHaveBeenCalledWith(conversationId, turn),
          { timeout: 15_000 },
        );
        read.mockRestore();
        expect(await metered.send(input)).toEqual(accepted);
        await expect(
          metered.send({ ...input, operationId: "after-conflict" }),
        ).rejects.toMatchObject({ code: "budget_usage_exhausted" });
        expect(await nativeTurnCount()).toBe(1);
        expect(await usage()).toMatchObject({ used_tokens: 0 });
        expect(await pendingTurns()).toMatchObject({
          reservations: [
            { state: "reserved", conversation_id: conversationId },
          ],
        });
        return;
      }
      if (sharedClose) {
        await expect(
          metered.send({ ...input, operationId: "over-budget" }),
        ).rejects.toMatchObject({ code: "budget_usage_exhausted" });
        const turn = accepted.turnId;
        if (!turn) throw new Error("Missing native turn.");
        await vi.waitFor(
          async () =>
            expect(await owner.result(conversationId, turn)).toMatchObject({
              status: "completed",
            }),
          { timeout: 15000 },
        );
        const close = {
          action: "close" as const,
          conversationId,
          operationId: "retire",
        };
        const review = await metered.control(close).catch((error) => error);
        expect(review).toMatchObject({ code: "policy_approval_required" });
        const approvalId = review.decision.approval_id;
        const response = await fetch(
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
        expect(response.status).toBe(200);
        expect(
          await metered.control(close, {
            recoverApproval: { approvalId, revalidate: true },
          }),
        ).toMatchObject({ status: "accepted" });
        const closed = await metered.waitOperation(close.operationId, 20000);
        expect(closed).toMatchObject({
          timedOut: false,
          observation: { status: "completed" },
        });
        expect(await pendingTurns()).toMatchObject({
          reservations: [
            { state: "reserved", conversation_id: conversationId },
          ],
        });
        metered.close();
        pending.mockRestore();
        for (let attempt = 0; attempt < 2; attempt++) {
          metered = await openLocalConversationService();
          await vi.waitFor(
            async () =>
              expect(await usage()).toMatchObject({
                used_tokens: 26,
                input_tokens: 20,
                output_tokens: 6,
              }),
            { timeout: 15000 },
          );
          expect(await pendingTurns()).toMatchObject({ reservations: [] });
          expect(await metered.control(close)).toEqual(closed.observation);
          expect(await metered.send(input)).toEqual(accepted);
          if (attempt === 0) metered.close();
        }
        expect(
          (await readFile(join(root, "model-requests.jsonl"), "utf8"))
            .trim()
            .split("\n"),
        ).toHaveLength(1);
        return;
      }
      if (automatic) {
        if (missingCounters)
          await writeFile(join(native, "omit-rejected-usage"), "");
        if (rejectedContinuation)
          await writeFile(
            join(native, "reject-last-continuation"),
            "usageLimitExceeded",
          );
        let lost = false;
        const settle = SentinelPolicy.prototype.settleConversationTurn;
        const delivery = vi
          .spyOn(SentinelPolicy.prototype, "settleConversationTurn")
          .mockImplementation(async function (
            this: SentinelPolicy,
            token,
            evidence,
          ) {
            const receipt = await settle.call(this, token, evidence);
            if (
              "external_index" in evidence &&
              evidence.external_index === 1 &&
              !lost
            ) {
              lost = true;
              throw new Error("Lost the provider continuation reply");
            }
            return receipt;
          });
        await releaseFirstTurn();
        pending.mockRestore();
        await vi.waitFor(() => expect(lost).toBe(true), { timeout: 18_000 });
        metered.close();
        delivery.mockRestore();
        metered = await openLocalConversationService();
        if (missingCounters) {
          await rm(join(native, "quota-rejected"));
          await vi.waitFor(
            async () =>
              expect(await usage()).toMatchObject({ used_tokens: 56 }),
            { timeout: 18_000 },
          );
          expect(await metered.send(input)).toEqual(accepted);
          expect(
            await metered.send({
              ...input,
              operationId: "after-gap",
              text: "metered:next",
            }),
          ).toMatchObject({
            status: "failed",
            error: { code: "usage_baseline_unavailable" },
          });
          await vi.waitFor(
            async () =>
              expect(await pendingTurns()).toMatchObject({ reservations: [] }),
            { timeout: 18_000 },
          );
          expect(
            await turnRejections(sentinel, accepted.policyDecisionId),
          ).toEqual([]);
          expect(await usage()).toMatchObject({
            used_tokens: 56,
            input_tokens: 46,
            output_tokens: 10,
          });
          expect(await nativeTurnCount()).toBe(1);
          return;
        }
        await vi.waitFor(
          async () => expect(await usage()).toMatchObject({ used_tokens: 84 }),
          { timeout: 18_000 },
        );
        expect(await metered.send(input)).toEqual(accepted);
        await expect(
          metered.send({ ...input, operationId: "after-overage" }),
        ).rejects.toMatchObject({ code: "budget_usage_exhausted" });
        expect(await nativeTurnCount()).toBe(1);
        expect(await usage()).toMatchObject({
          input_tokens: 69,
          output_tokens: 15,
        });
        const refusals = await turnRejections(
          sentinel,
          accepted.policyDecisionId,
        );
        if (rejectedContinuation)
          expect(refusals).toMatchObject([
            {
              kind: "conversation_external_turn_settled",
              payload: {
                status: "failed",
                external_index: 2,
                provider_rejection: "provider_quota_exhausted",
                input_tokens: 23,
                output_tokens: 5,
              },
            },
          ]);
        else expect(refusals).toEqual([]);
        return;
      }
      if (queuedBaseline) {
        if (!accepted.turnId) throw new Error("The first turn must be active.");
        const drift = join(native, "unknown-history-head");
        await writeFile(drift, "");
        const operationId = "metered-queue";
        const queued = await metered.control({
          conversationId,
          operationId,
          action: "queue",
          mode: "after_turn",
          turnId: accepted.turnId,
          text: "metered:queued",
        });
        if (!queued.queueId) throw new Error("Expected a retained message.");
        await releaseFirstTurn();
        pending.mockRestore();
        const poll = async (
          service: ConversationService,
          state: string,
          detail: string | null,
        ) => {
          await vi.waitFor(
            async () => {
              await service.reconcileQueue();
              expect(
                (await service.inspectOperation(operationId)).queueRelease,
              ).toMatchObject({ state, detail });
            },
            { timeout: 35_000, interval: 250 },
          );
          return (await service.inspectOperation(operationId)).queueRelease;
        };
        const waiting = await poll(
          metered,
          "waiting",
          "usage_baseline_unavailable",
        );
        expect(waiting).toMatchObject({
          dispatchKey: expect.any(String),
          approvalId: null,
        });
        expect(
          await owner.inspectQueueAdmission(conversationId, queued.queueId),
        ).toMatchObject({ ready: true, revision: 1 });
        await vi.waitFor(
          async () =>
            expect(await pendingTurns()).toMatchObject({ reservations: [] }),
          { timeout: 18_000 },
        );
        expect(await nativeTurnCount()).toBe(1);
        expect(await usage()).toMatchObject({ used_tokens: 28 });
        metered.close();
        await rm(drift);
        metered = await openLocalConversationService();
        const sent = await poll(metered, "dispatched", null);
        expect(sent?.dispatchKey).toBe(waiting?.dispatchKey);
        await vi.waitFor(
          async () => expect(await usage()).toMatchObject({ used_tokens: 56 }),
          { timeout: 18_000 },
        );
        expect(await nativeTurnCount()).toBe(2);
        expect(
          await owner.delivery(conversationId, queued.queueId),
        ).toMatchObject({
          outcome: "completed",
          item: { revision: 1, mode: "after_turn" },
        });
        return;
      }
      if (kind === "missing usage baseline") {
        await releaseFirstTurn();
        pending.mockRestore();
        await vi.waitFor(
          async () => expect(await usage()).toMatchObject({ used_tokens: 28 }),
          { timeout: 18_000 },
        );
        const drift = join(native, "unknown-history-head");
        await writeFile(drift, "");
        const next = { ...input, operationId: "gap", text: "metered:second" };
        const refused = await metered.send(next);
        expect(refused).toMatchObject({
          status: "failed",
          error: { code: "usage_baseline_unavailable" },
        });
        await vi.waitFor(
          async () =>
            expect(await pendingTurns()).toMatchObject({ reservations: [] }),
          { timeout: 18_000 },
        );
        expect(await nativeTurnCount()).toBe(1);
        expect(await usage()).toMatchObject({ used_tokens: 28 });
        metered.close();
        await rm(drift);
        metered = await openLocalConversationService();
        expect(await metered.send(next)).toEqual(refused);
        expect(await nativeTurnCount()).toBe(1);
        expect(
          await metered.send({ ...next, operationId: "recovered" }),
        ).toMatchObject({
          status: "accepted",
        });
        await vi.waitFor(
          async () => expect(await usage()).toMatchObject({ used_tokens: 56 }),
          { timeout: 18_000 },
        );
        expect(await nativeTurnCount()).toBe(2);
        return;
      }
      if (providerHandover) {
        await releaseFirstTurn();
        pending.mockRestore();
        await vi.waitFor(
          async () => {
            expect(await usage()).toMatchObject({ used_tokens: 28 });
          },
          { timeout: 8_000 },
        );
        expect(
          await owner.inspectConversationTurnQuota(conversationId, 300),
        ).toMatchObject({ observation: { payer_state: "unchanged" } });

        const payer = join(native, "next-payer");
        await writeFile(payer, "first-replacement-payer");
        await vi.waitFor(
          async () => {
            expect(
              await owner.inspectConversationTurnQuota(conversationId, 1),
            ).toMatchObject({ observation: { payer_state: "changed" } });
          },
          { timeout: 8_000 },
        );

        const requireReview = async (request: typeof input) => {
          const error: unknown = await metered
            ?.send(request)
            .catch((caught: unknown) => caught);
          expect(error).toMatchObject({
            code: "policy_approval_required",
            decision: { approval_id: expect.any(String) },
          });
          expect(await nativeTurnCount()).toBe(1);
          return (error as { decision: { approval_id: string } }).decision
            .approval_id;
        };
        const review = async (request: typeof input, approvalId: string) => {
          const response = await fetch(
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
          expect(response.status).toBe(200);
          metered?.close();
          vi.stubEnv(
            "CONDUCTOR_SENTINEL_APPROVAL_OPERATION",
            request.operationId,
          );
          vi.stubEnv("CONDUCTOR_SENTINEL_APPROVAL_ID", approvalId);
          metered = await openLocalConversationService();
          return metered;
        };
        const firstChange = {
          ...input,
          operationId: "review-first-payer",
          text: "metered:handover",
        };
        const destinations = join(root, "handover-destinations.json");
        const scope = await openWorkspaceScope(workspace);
        const grant = (destination: string) =>
          writeFile(
            destinations,
            JSON.stringify({
              workspaces: [
                {
                  projectId: "fixture-project",
                  workingDirectory: hash(scope.workspace),
                  classification: "internal",
                  destinations: [
                    {
                      provider: "codex",
                      environmentId: destination,
                      ownerRoute: owner.routeId,
                    },
                  ],
                },
              ],
            }),
          );
        await grant(environmentId);
        vi.stubEnv(
          "CONDUCTOR_SENTINEL_CONVERSATION_DATA_ROUTE_FILE",
          destinations,
        );
        const approval = await requireReview(firstChange);
        const summary = await fetch(
          `${sentinel.url}/v1/approvals/${approval}`,
          {
            headers: { authorization: `Bearer ${sentinel.operator}` },
          },
        );
        expect(summary.status).toBe(200);
        const shown = (await summary.json()).request.context;
        expect(shown).toMatchObject({
          provider: "codex",
          quota_payer_state: "changed",
          estimate_tokens: 40,
          conversation_data: { classification: "internal", runtime: "local" },
          model: "fixture-model",
          quota_state: "available",
          quota_ordinary_usage_allowed: true,
        });
        expect(shown).not.toHaveProperty("quota_buckets");
        expect(JSON.stringify(shown)).not.toContain("first-replacement-payer");
        const reviewed = await review(firstChange, approval);
        await grant("other-environment");
        await expect(reviewed.send(firstChange)).rejects.toMatchObject({
          code: "data_classification_denied",
        });
        expect(await nativeTurnCount()).toBe(1);
        await grant(environmentId);
        if (!duringHistory) {
          const changeBudget = (amount: number) =>
            execute(sentinelPython, [
              "-c",
              `import sys
from sentinel import Sentinel
Sentinel(sys.argv[1]).set_daily_token_budget("fixture-project", int(sys.argv[2]))`,
              join(root, "sentinel.sqlite3"),
              String(amount),
            ]);
          // The first delivery already used 28 tokens. The switched payer
          // needs headroom for the same 40-token estimate as a normal turn.
          await changeBudget(67);
          await expect(reviewed.send(firstChange)).rejects.toMatchObject({
            code: "policy_denied",
            decision: { reason: "budget_usage_exhausted" },
          });
          expect(await nativeTurnCount()).toBe(1);
          expect(await pendingTurns()).toMatchObject({ reservations: [] });
          await changeBudget(68);
        }
        const nativeSend = ManagerHost.prototype.send;
        const changedAfterReview = vi
          .spyOn(ManagerHost.prototype, "send")
          .mockImplementationOnce(async function (this: ManagerHost, request) {
            await writeFile(
              duringHistory ? join(native, "payer-on-history") : payer,
              "second-replacement-payer",
            );
            return nativeSend.call(this, request);
          });
        const failed = await reviewed.send(firstChange);
        expect(failed).toMatchObject({
          status: "failed",
          error: { code: "quota_evidence_changed" },
        });
        expect(changedAfterReview).toHaveBeenCalledOnce();
        changedAfterReview.mockRestore();
        expect(await readFile(payer, "utf8")).toBe("second-replacement-payer");
        expect(await nativeTurnCount()).toBe(1);
        expect(await usage()).toMatchObject({ used_tokens: 28 });
        expect(
          await owner.inspectConversationTurnQuota(conversationId, 300),
        ).toMatchObject({ observation: { payer_state: "changed" } });
        await vi.waitFor(
          async () => {
            const response = await fetch(
              `${sentinel.url}/v1/audit?reference=${failed.policyDecisionId}`,
              { headers: { authorization: `Bearer ${sentinel.operator}` } },
            );
            expect(response.status).toBe(200);
            expect(await response.json()).toContainEqual(
              expect.objectContaining({
                kind: "conversation_turn_tokens_settled",
                payload: expect.objectContaining({ status: "unsubmitted" }),
              }),
            );
          },
          { timeout: 10_000 },
        );

        const secondChange = {
          ...firstChange,
          operationId: "review-second-payer",
        };
        const newApproval = await requireReview(secondChange);
        expect(newApproval).not.toEqual(approval);
        const service = await review(secondChange, newApproval);
        const sent = await service.send(secondChange);
        expect(sent).toMatchObject({ status: "accepted" });
        await vi.waitFor(
          async () => {
            expect(await usage()).toMatchObject({ used_tokens: 56 });
          },
          { timeout: 8_000 },
        );
        expect(
          await owner.inspectConversationTurnQuota(conversationId, 300),
        ).toMatchObject({ observation: { payer_state: "unchanged" } });
        expect(await service.send(secondChange)).toEqual(sent);
        expect(await nativeTurnCount()).toBe(2);
        return;
      }
      if (providerRejection) {
        const { turnId } = accepted;
        if (!turnId) throw new Error("The owner did not return a turn ID.");
        await releaseFirstTurn();
        pending.mockRestore();
        await vi.waitFor(
          async () => {
            const result = await owner.result(conversationId, turnId);
            expect(result).toMatchObject({
              status: "failed",
              error: { code: "provider_rate_limited", uncertain: false },
              metered_usage: { input_tokens: 23, output_tokens: 5 },
            });
            expect(JSON.stringify(result)).not.toContain("private-provider-");
            expect(await usage()).toMatchObject({ used_tokens: 28 });
          },
          { timeout: 8_000 },
        );
        expect(await metered.send(input)).toEqual(accepted);

        expect(
          await turnRejections(sentinel, accepted.policyDecisionId),
        ).toMatchObject([
          {
            kind: "conversation_turn_tokens_settled",
            payload: {
              status: "failed",
              provider_rejection: "provider_rate_limited",
              input_tokens: 23,
              output_tokens: 5,
            },
          },
        ]);
        const retry = { ...input, text: "metered:retry" };
        const denial: unknown = await metered
          .send({ ...retry, operationId: "retry-exhausted" })
          .catch((error: unknown) => error);
        expect(denial).toMatchObject({
          code: "policy_denied",
          message: expect.stringContaining(
            new Date(retryAt * 1000).toISOString(),
          ),
          decision: { decision_id: expect.any(String) },
        });
        const { decision } = denial as { decision: { decision_id: string } };
        const audit = await fetch(
          `${sentinel.url}/v1/audit?reference=${decision.decision_id}`,
          { headers: { authorization: `Bearer ${sentinel.operator}` } },
        );
        expect(audit.status).toBe(200);
        expect(await audit.json()).toContainEqual(
          expect.objectContaining({
            payload: expect.objectContaining({
              decision: expect.objectContaining({
                matched_rules: expect.arrayContaining([
                  expect.objectContaining({
                    rule_id: "provider-reset-observed",
                  }),
                ]),
              }),
            }),
          }),
        );
        expect(await nativeTurnCount()).toBe(1);

        await rm(join(native, "quota-rejected"));
        await vi.waitFor(
          async () => {
            expect(
              await owner.inspectConversationTurnQuota(conversationId, 1),
            ).toMatchObject({
              observation: { buckets: [{ remaining_percent: 75 }] },
            });
          },
          { timeout: 8_000 },
        );
        expect(
          await metered.send({ ...retry, operationId: "retry-fresh" }),
        ).toMatchObject({ status: "accepted" });
        await vi.waitFor(
          async () =>
            expect(await usage()).toMatchObject({
              used_tokens: 56,
              input_tokens: 46,
              output_tokens: 10,
            }),
          { timeout: 8_000 },
        );
        expect(await nativeTurnCount()).toBe(2);
        return;
      }
      if (kind === "finite command") {
        await releaseFirstTurn();
        pending.mockRestore();
        await vi.waitFor(
          async () => expect(await usage()).toMatchObject({ used_tokens: 28 }),
          { timeout: 8_000 },
        );
        const command = {
          action: "command" as const,
          conversationId,
          operationId: "metered-recap",
          commandName: "recap",
        };
        await expect(
          metered.control({
            ...command,
            operationId: "automatic-goal",
            commandName: "goal",
            arguments: "resume",
          }),
        ).rejects.toMatchObject({ code: "turn_meter_unsupported" });
        expect(
          await owner.control(conversationId, "unfunded-command", {
            action: "command",
            commandName: "recap",
          }),
        ).toMatchObject({
          status: "failed",
          error: { code: "payer_dispatch_denied" },
        });
        const holdCommand = vi
          .spyOn(SentinelPolicy.prototype, "pendingConversationTurns")
          .mockResolvedValue(undefined);
        const recap = await metered.control(command);
        expect(recap, JSON.stringify(recap)).toMatchObject({
          status: "accepted",
          turnId: expect.any(String),
        });
        await expect(
          metered.send({
            ...input,
            operationId: "blocked-by-command",
            text: "metered:unaffordable",
          }),
        ).rejects.toMatchObject({ code: "budget_usage_exhausted" });
        holdCommand.mockRestore();
        metered.close();
        metered = await openLocalConversationService();
        await vi.waitFor(
          async () =>
            expect(await usage()).toMatchObject({
              used_tokens: 56,
              input_tokens: 46,
              output_tokens: 10,
            }),
          { timeout: 8_000 },
        );
        const cli = fileURLToPath(
          new URL(
            "../packages/orchestration/conversation/dist/cli.js",
            import.meta.url,
          ),
        );
        const replay = execute(process.execPath, [cli, "command"]);
        const { action: _, ...intent } = command;
        replay.child.stdin?.end(JSON.stringify(intent));
        expect(JSON.parse((await replay).stdout)).toEqual(recap);
        const mcp = new Client({
          name: "finite-command-fixture",
          version: "1.0.0",
        });
        try {
          await mcp.connect(
            new StdioClientTransport({
              command: process.execPath,
              args: [
                fileURLToPath(
                  new URL("../packages/mcps/dist/index.js", import.meta.url),
                ),
              ],
              env: Object.fromEntries(
                Object.entries(process.env).filter(
                  (pair): pair is [string, string] => pair[1] !== undefined,
                ),
              ),
            }),
          );
          expect(
            await mcp.callTool({
              name: "run_conversation_command",
              arguments: intent,
            }),
          ).toMatchObject({ structuredContent: recap });
        } finally {
          await mcp.close();
        }
        const turns = (await readFile(join(native, "turns.jsonl"), "utf8"))
          .trim()
          .split("\n");
        expect(turns).toHaveLength(2);
        if (!turns[1]) throw new Error("Expected the recorded command turn.");
        expect(JSON.parse(turns[1]).input[0].text).toMatch(
          /^Summarize this conversation,/,
        );
        return;
      }
      if (cost) {
        if (!accepted.turnId)
          throw new Error("Expected the first native turn.");
        const turnId = accepted.turnId;
        expect(
          await metered.control({
            action: "steer",
            turnId,
            conversationId,
            operationId: "billable-steering",
            text: "Include this guidance in the original turn.",
          }),
        ).toMatchObject({ status: "completed" });
        const followup = {
          ...input,
          operationId: "after-billing",
          text: "metered:after-finalized-charge",
        };
        await expect(metered.send(followup)).rejects.toMatchObject({
          code: "budget_usage_exhausted",
        });
        await releaseFirstTurn();
        let coordinates:
          | { native_thread_id: string; native_turn_id: string }
          | undefined;
        await vi.waitFor(
          async () => {
            const result = (await owner.result(conversationId, turnId)) as {
              metered_usage?: {
                native_thread_id: string;
                native_turn_id: string;
              };
            };
            expect(result.metered_usage).toBeDefined();
            if (result.metered_usage) {
              const { native_thread_id, native_turn_id } = result.metered_usage;
              coordinates = { native_thread_id, native_turn_id };
            }
          },
          { timeout: 8_000 },
        );
        if (!coordinates) throw new Error("Missing the retained native turn.");
        const bill = {
          schema_version: 1,
          receipt_id: "statement-turn-one",
          ...coordinates,
          currency: "USD",
          amount: "0.04",
        };
        const post = async (
          path: string,
          value: object,
          token = sentinel.meter,
        ) => {
          const response = await fetch(`${sentinel.url}/v1/${path}`, {
            method: "POST",
            headers: {
              authorization: `Bearer ${token}`,
              "content-type": "application/json",
            },
            body: JSON.stringify(value),
          });
          return { status: response.status, body: await response.json() };
        };
        const finalized = (value = bill) =>
          post("conversation-turn-spend/cost", value);
        expect(await finalized()).toMatchObject({ status: 404 });
        expect(
          await post(
            "events",
            {
              schema_version: 1,
              event_id: "unrelated-lifecycle-start",
              kind: "started",
              sequence: 1,
              decision_id: accepted.policyDecisionId,
            },
            sentinel.client,
          ),
        ).toMatchObject({ status: 409 });
        expect(
          await post(
            "evaluate",
            {
              request: {
                schema_version: 1,
                resource_id: "competing-workflow",
                operation: "job.run",
                context: { conductor_operation: "workflow.submit" },
                usage_estimate: { cost: { amount: "0.04", currency: "USD" } },
              },
            },
            sentinel.client,
          ),
        ).toMatchObject({
          status: 200,
          body: { effect: "DENY", reason: "budget_usage_exhausted" },
        });
        pending.mockRestore();
        metered.close();
        metered = await openLocalConversationService();
        await vi.waitFor(
          async () => expect(await usage()).toMatchObject({ used_tokens: 35 }),
          { timeout: 8_000 },
        );
        await expect(metered.send(followup)).rejects.toMatchObject({
          code: "budget_usage_exhausted",
        });
        expect(
          await finalized({ ...bill, native_turn_id: "different-native-turn" }),
        ).toMatchObject({ status: 404 });
        expect(
          await post("conversation-turn-spend/cost", bill, sentinel.client),
        ).toMatchObject({ status: 403 });
        const acceptedBill = await finalized();
        expect(acceptedBill).toMatchObject({
          status: 200,
          body: { decision_id: accepted.policyDecisionId, amount: "0.04" },
        });
        expect(await finalized()).toEqual(acceptedBill);
        expect(
          await finalized({ ...bill, receipt_id: "duplicate-native-turn" }),
        ).toMatchObject({ status: 409 });
        const correction = {
          schema_version: 1,
          receipt_id: bill.receipt_id,
          decision_id: acceptedBill.body.decision_id,
          currency: "USD",
          correction_id: "statement-revision-1",
          expected_revision: 0,
          source_ref: "invoice-revision-1",
          reason: "The statement updated the total for this turn.",
          amount: "0.08",
        };
        const send = ManagerHost.prototype.send;
        let changed: Awaited<ReturnType<typeof post>> | undefined;
        const adjustBeforeSend = vi
          .spyOn(ManagerHost.prototype, "send")
          .mockImplementationOnce(async function (this: ManagerHost, request) {
            changed = await post("cost-usage/corrections", correction);
            return send.call(this, request);
          });
        const refused = await metered.send(followup);
        adjustBeforeSend.mockRestore();
        expect(refused).toMatchObject({
          status: "failed",
          error: { code: "turn_budget_changed" },
        });
        expect(changed).toMatchObject({
          status: 200,
          body: { revision: 1, previous_amount: "0.04", amount: "0.08" },
        });
        expect(await post("cost-usage/corrections", correction)).toEqual(
          changed,
        );
        const activePolicy = new SentinelPolicy({
          url: sentinel.url,
          project: "fixture-project",
          actor: "fixture-actor",
          token: sentinel.client,
        });
        const { scope } = await openWorkspaceScope(workspace);
        await vi.waitFor(
          async () =>
            expect(
              await activePolicy.pendingConversationTurns(
                hash(scope),
                owner.routeId,
                "",
              ),
            ).toMatchObject({ reservations: [] }),
          { timeout: 12_000 },
        );
        expect(
          (await readFile(join(native, "turns.jsonl"), "utf8"))
            .trim()
            .split("\n"),
        ).toHaveLength(1);
        metered.close();
        metered = await openLocalConversationService();
        expect(await metered.send(followup)).toEqual(refused);
        const next = {
          ...input,
          operationId: "after-correction",
          text: "metered:after-correction",
        };
        await expect(metered.send(next)).rejects.toMatchObject({
          code: "budget_usage_exhausted",
        });
        const refund = await post("cost-usage/corrections", {
          ...correction,
          correction_id: "statement-revision-2",
          expected_revision: 1,
          source_ref: "invoice-revision-2",
          amount: "0.01",
        });
        expect(refund).toMatchObject({
          status: 200,
          body: { revision: 2, amount: "0.01" },
        });
        expect(await metered.send(next)).toMatchObject({ status: "accepted" });
        await vi.waitFor(
          async () => expect(await usage()).toMatchObject({ used_tokens: 63 }),
          { timeout: 8_000 },
        );
        const costUsage = await fetch(`${sentinel.url}/v1/cost-usage`, {
          headers: { authorization: `Bearer ${sentinel.operator}` },
        });
        expect(await costUsage.json()).toMatchObject({
          spent_amount: "0.01",
          limit_amount: "0.10",
        });
        expect(await finalized()).toEqual(acceptedBill);
        return;
      }
      if (steering) {
        if (!accepted.turnId)
          throw new Error("Expected a running native turn.");
        const steer = {
          action: "steer" as const,
          conversationId,
          turnId: accepted.turnId,
          operationId: "direct-steering",
          text: "Keep the direct guidance in this turn.",
        };
        if (requirePayer) {
          expect(
            await owner.control(conversationId, "unfunded-steering", {
              action: "steer",
              turnId: accepted.turnId,
              text: "Unfunded owner bypass.",
            }),
          ).toMatchObject({
            status: "failed",
            error: { code: "payer_dispatch_denied" },
          });
          expect(
            await owner.control(conversationId, "unfunded-enqueue", {
              action: "queue",
              mode: "next_tool_completion",
              turnId: accepted.turnId,
              text: "Unfunded queued guidance.",
            }),
          ).toMatchObject({
            status: "failed",
            error: { code: "payer_dispatch_denied" },
          });
        }
        pending.mockRestore();
        if (!requirePayer) {
          const stale = vi
            .spyOn(ManagerHost.prototype, "inspectConversationTurnModel")
            .mockResolvedValueOnce({ model: "previous-model" });
          try {
            const refused = await metered.control({
              ...steer,
              operationId: "stale-direct-model",
            });
            expect(refused, JSON.stringify(refused)).toMatchObject({
              status: "failed",
              error: { code: "model_changed" },
            });
            await expect(
              readFile(join(native, "steering.jsonl")),
            ).rejects.toMatchObject({ code: "ENOENT" });
            await vi.waitFor(
              async () =>
                expect((await pendingTurns(true)).reservations).toHaveLength(1),
              { timeout: 18_000 },
            );
          } finally {
            stale.mockRestore();
          }
        }
        if (requirePayer) {
          // Lose the reviewed allowance after admission but before the native write.
          metered.close();
          vi.stubEnv("CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS", "60");
          metered = await openLocalConversationService();
          const control = ManagerHost.prototype.control;
          const low = join(native, "low-allowance");
          const race = vi
            .spyOn(ManagerHost.prototype, "control")
            .mockImplementationOnce(async function (
              this: ManagerHost,
              ...args
            ) {
              expect(args[2]).toMatchObject({
                action: "steer",
                expectedModel: "fixture-model",
                expectedQuota: {
                  fingerprint: expect.any(String),
                  max_age_seconds: 60,
                },
              });
              await writeFile(low, "");
              return control.call(this, ...args);
            });
          const attempt = {
            ...steer,
            operationId: "steering-allowance-changed",
          };
          const changed = await metered.control(attempt);
          race.mockRestore();
          expect(changed, JSON.stringify(changed)).toMatchObject({
            status: "failed",
            error: { code: "quota_evidence_changed" },
          });
          expect(await metered.control(attempt)).toEqual(changed);
          await expect(
            readFile(join(native, "steering.jsonl")),
          ).rejects.toMatchObject({ code: "ENOENT" });
          await vi.waitFor(
            async () =>
              expect((await pendingTurns(true)).reservations).toHaveLength(1),
            { timeout: 12000 },
          );
          await rm(low);
          const payer = join(native, "next-payer");
          await writeFile(payer, "replacement-while-active");
          await vi.waitFor(
            async () => {
              expect(
                await owner.inspectConversationTurnQuota(conversationId, 1),
              ).toMatchObject({ observation: { payer_state: "changed" } });
            },
            { timeout: 8000 },
          );
          const review = await metered
            .control(steer)
            .catch((error: unknown) => error);
          expect(review).toMatchObject({
            code: "policy_approval_required",
            decision: { approval_id: expect.any(String) },
          });
          const approval = (review as { decision: { approval_id: string } })
            .decision.approval_id;
          const url = `${sentinel.url}/v1/approvals/${approval}`;
          const headers = {
            authorization: `Bearer ${sentinel.operator}`,
            "content-type": "application/json",
          };
          const shown = (await (await fetch(url, { headers })).json()).request
            .context;
          expect(shown).toMatchObject({
            turn_id: steer.turnId,
            quota_payer_state: "changed",
            estimate_tokens: 40,
            steering_text_digest: expect.stringMatching(
              /^sha256:[0-9a-f]{64}$/,
            ),
          });
          expect(JSON.stringify(shown)).not.toContain(steer.text);
          expect(JSON.stringify(shown)).not.toContain(
            "replacement-while-active",
          );
          expect((await pendingTurns(true)).reservations).toHaveLength(1);
          const resolved = await fetch(url + "/review", {
            method: "POST",
            headers,
            body: JSON.stringify({ resolution: "approved" }),
          });
          expect(resolved.status).toBe(200);
          metered.close();
          vi.stubEnv(
            "CONDUCTOR_SENTINEL_APPROVAL_OPERATION",
            steer.operationId,
          );
          vi.stubEnv("CONDUCTOR_SENTINEL_APPROVAL_ID", approval);
          metered = await openLocalConversationService();
        }
        const missingDelivery = vi
          .spyOn(ManagerHost.prototype, "control")
          .mockRejectedValueOnce(
            new ManagerHostError(
              "host_unavailable",
              "Fixture lost the owner before submission.",
              true,
            ),
          );
        const uncertain = await metered.control(steer);
        missingDelivery.mockRestore();
        expect(uncertain).toMatchObject({ status: "uncertain" });
        const directed = await metered.control(steer);
        expect(directed, JSON.stringify(directed)).toMatchObject({
          status: "completed",
          policyDecisionId: expect.any(String),
          ownerOperationId: uncertain.ownerOperationId,
        });
        expect(await metered.control(steer)).toEqual(directed);
        if (requirePayer) {
          await rm(join(native, "next-payer"));
          await vi.waitFor(
            async () => {
              expect(
                await owner.inspectConversationTurnQuota(conversationId, 1),
              ).toMatchObject({ observation: { payer_state: "unchanged" } });
            },
            { timeout: 8000 },
          );
        }
        await vi.waitFor(
          async () => {
            expect(await owner.inspect(conversationId)).toMatchObject({
              active_turn: { turn_id: accepted.turnId },
              queue: { running_tools: [expect.anything()] },
            });
          },
          { timeout: 8_000 },
        );
        const queued = await metered.control({
          action: "queue",
          mode: "next_tool_completion",
          turnId: accepted.turnId,
          conversationId,
          operationId: "enqueue-steering",
          text: "Keep the queued guidance in this turn.",
        });
        expect(queued, JSON.stringify(queued)).toMatchObject({
          status: "accepted",
          queueId: expect.any(String),
        });
        if (!queued.queueId) throw new Error("Expected a guarded queue item.");
        const queueId = queued.queueId;
        const delivery = {
          conversationId,
          operationId: "queue-steering",
          queueOperationId: "enqueue-steering",
        };
        await rejectMeterChange("enqueue-steering");
        await expect(metered.dispatchQueue(delivery)).rejects.toMatchObject({
          code: "queue_waiting_tools",
        });
        await writeFile(join(root, "complete-first-tool"), "");
        await vi.waitFor(
          async () =>
            expect(
              await owner.inspectQueueAdmission(conversationId, queueId),
            ).toMatchObject({
              ready: true,
              tool_completion: { turn_id: accepted.turnId },
            }),
          { timeout: 8_000 },
        );
        if (!requirePayer) {
          const stale = vi
            .spyOn(ManagerHost.prototype, "inspectConversationTurnModel")
            .mockResolvedValueOnce({ model: "previous-model" });
          const refused = await metered.dispatchQueue({
            ...delivery,
            operationId: "queue-stale-steering",
          });
          stale.mockRestore();
          expect(refused, JSON.stringify(refused)).toMatchObject({
            status: "failed",
            error: { code: "model_changed" },
          });
          expect(
            await owner.inspectQueueAdmission(conversationId, queueId),
          ).toMatchObject({
            ready: true,
            tool_completion: { turn_id: accepted.turnId },
          });
          // Keep the original turn and its direct guidance funded. Only the
          // definitively unsubmitted queue attempt can release its hold.
          await vi.waitFor(
            async () =>
              expect((await pendingTurns(true)).reservations).toHaveLength(2),
            { timeout: 18_000 },
          );
        }
        await execute(sentinelPython, [
          "-c",
          `import json, sys
from importlib.resources import files
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
policy = json.loads(files("sentinel").joinpath("examples", "conversation-guidance-model.json").read_text())
policy["scope"]["id"] = "fixture-project"
policy["rules"][0]["when"]["not"]["value"] = "fixture-model"
draft = s.save_draft(policy, expected_generation=0)
s.publish(policy["id"], expected_generation=draft["draft_generation"])`,
          join(root, "sentinel.sqlite3"),
        ]);
        const dispatch = vi.spyOn(ManagerHost.prototype, "dispatchQueue");
        if (!requirePayer) {
          const denied = vi
            .spyOn(ManagerHost.prototype, "inspectConversationTurnModel")
            .mockResolvedValueOnce({ model: "outside-project" });
          await expect(
            metered.dispatchQueue({
              ...delivery,
              operationId: "queue-denied-model",
            }),
          ).rejects.toMatchObject({ code: "policy_denied" });
          denied.mockRestore();
          expect(dispatch).not.toHaveBeenCalled();
          expect((await pendingTurns(true)).reservations).toHaveLength(2);
        }
        const delivered = await metered.dispatchQueue(delivery);
        expect(dispatch).toHaveBeenCalledWith(
          expect.objectContaining({
            expectedModel: "fixture-model",
            toolCompletion: expect.objectContaining({
              turn_id: accepted.turnId,
            }),
          }),
        );
        dispatch.mockRestore();
        expect(delivered, JSON.stringify(delivered)).toMatchObject({
          status: "accepted",
          turnId: accepted.turnId,
        });
        expect(await metered.dispatchQueue(delivery)).toEqual(delivered);
        await expect(
          metered.control({ ...steer, operationId: "over-budget-steering" }),
        ).rejects.toMatchObject({ code: "budget_usage_exhausted" });
        const logs = async (name: string) =>
          (await readFile(join(native, `${name}.jsonl`), "utf8"))
            .trim()
            .split("\n")
            .map((line) => JSON.parse(line));
        const [base] = await logs("turns");
        const nativeSteers = await logs("steering");
        expect(
          nativeSteers.map(({ threadId, input }) => [threadId, input[0].text]),
        ).toEqual([
          [base.threadId, steer.text],
          [base.threadId, "Keep the queued guidance in this turn."],
        ]);
        expect(nativeSteers[0].expectedTurnId).toBe(
          nativeSteers[1].expectedTurnId,
        );
        expect(await usage()).toMatchObject({ used_tokens: 0 });
        await releaseFirstTurn();
        metered.close();
        metered = await openLocalConversationService();
        await vi.waitFor(
          async () =>
            expect(await usage()).toMatchObject({
              used_tokens: 42,
              input_tokens: 37,
              output_tokens: 5,
            }),
          { timeout: 8_000 },
        );
        expect(await metered.control(steer)).toEqual(directed);
        expect(await metered.dispatchQueue(delivery)).toEqual(delivered);
        expect(await logs("turns")).toHaveLength(1);
        expect(await logs("steering")).toHaveLength(2);
        const next = await metered.send({
          ...input,
          operationId: "after-steering-settlement",
          text: "metered:next",
        });
        expect(next).toMatchObject({ status: "accepted" });
        await vi.waitFor(
          async () => expect(await usage()).toMatchObject({ used_tokens: 70 }),
          { timeout: 8_000 },
        );
        return;
      }
      const second = {
        conversationId,
        operationId: "two",
        text: autoQueue ? "metered:provider-resume" : "metered:second",
      };
      let queueId: string | undefined;
      if (afterTurn || revokeQueued) {
        if (!accepted.turnId)
          throw new Error("Expected the preceding native turn.");
        const queued = await metered.control({
          action: "queue",
          mode: "after_turn",
          turnId: accepted.turnId,
          conversationId,
          operationId: "enqueue-next",
          text: second.text,
        });
        expect(queued, JSON.stringify(queued)).toMatchObject({
          status: "accepted",
          queueId: expect.any(String),
        });
        queueId = queued.queueId;
        if (!queueId) throw new Error("The guarded queue has no retained ID.");
        const id = queueId;
        await releaseFirstTurn();
        await vi.waitFor(
          async () =>
            expect(
              await owner.inspectQueueAdmission(conversationId, id),
            ).toMatchObject({ ready: true }),
          { timeout: 8_000 },
        );
      }
      const sendSecond = (service: ConversationService) =>
        kind === "explicit"
          ? service.send(second)
          : service.dispatchQueue({
              conversationId,
              operationId: second.operationId,
              queueOperationId: "enqueue-next",
            });
      if (queueId) await rejectMeterChange("enqueue-next");
      await expect(sendSecond(metered)).rejects.toMatchObject({
        code: "budget_usage_exhausted",
      });
      await releaseFirstTurn();
      pending.mockRestore();
      const nativeTurns = async () =>
        (await readFile(join(native, "turns.jsonl"), "utf8"))
          .trim()
          .split("\n")
          .map((line) => JSON.parse(line));
      await vi.waitFor(async () => expect(await nativeTurns()).toHaveLength(1));
      metered.close();
      metered = await openLocalConversationService();
      await vi.waitFor(
        async () => expect(await usage()).toMatchObject({ used_tokens: 28 }),
        { timeout: 8_000 },
      );
      expect(await metered.send(input)).toEqual(accepted);
      if (queueId && afterTurn) {
        // Simulate an observation that is already stale when the native worker
        // receives the reviewed delivery. The cancelled hold must be reusable.
        const stale = vi
          .spyOn(ManagerHost.prototype, "inspectConversationTurnModel")
          .mockResolvedValueOnce({ model: "previous-model" });
        const refused = await metered.dispatchQueue({
          conversationId,
          operationId: "queue-stale-model",
          queueOperationId: "enqueue-next",
        });
        stale.mockRestore();
        expect(refused, JSON.stringify(refused)).toMatchObject({
          status: "failed",
          error: { code: "model_changed" },
        });
        expect(
          await owner.inspectQueueAdmission(conversationId, queueId),
        ).toMatchObject({ ready: true });
        expect(await nativeTurns()).toHaveLength(1);
        await vi.waitFor(
          async () =>
            expect(await pendingTurns()).toMatchObject({ reservations: [] }),
          { timeout: 18_000 },
        );
        expect(await usage()).toMatchObject({ used_tokens: 28 });
      }
      if (revokeQueued) {
        if (!grantOwnerId || !queueId)
          throw new Error("Expected a queued payer binding.");
        await changeGrant(grantOwnerId, "revoke-owner");
        await expect(sendSecond(metered)).rejects.toMatchObject({
          code: "turn_payer_unavailable",
        });
        expect(
          await owner.inspectQueueAdmission(conversationId, queueId),
        ).toMatchObject({ ready: true });
        expect(await nativeTurns()).toHaveLength(1);
        expect(await usage()).toMatchObject({ used_tokens: 28 });
        await changeGrant(grantOwnerId, "renew-owner");
      }
      let changed = false;
      const read = ManagerHost.prototype.continuationUsage;
      const proof = autoQueue
        ? vi
            .spyOn(ManagerHost.prototype, "continuationUsage")
            .mockImplementation(async function (this: ManagerHost, ...args) {
              const value = await read.apply(this, args);
              if (
                value &&
                typeof value === "object" &&
                "native_turn_id" in value
              ) {
                changed = true;
                if (
                  "queue" in value &&
                  value.queue &&
                  typeof value.queue === "object"
                )
                  return {
                    ...value,
                    queue: {
                      ...value.queue,
                      admission_decision_id: "different",
                    },
                  };
              }
              return value;
            })
        : undefined;
      const delivered = await sendSecond(metered);
      expect(delivered).toMatchObject({ status: "accepted" });
      if (proof)
        await vi.waitFor(() => expect(changed).toBe(true), { timeout: 18000 });
      await vi.waitFor(
        async () => expect(await usage()).toMatchObject({ used_tokens: 56 }),
        { timeout: 8_000 },
      );
      expect(await nativeTurns()).toHaveLength(2);
      expect(await usage()).toMatchObject({
        input_tokens: 46,
        output_tokens: 10,
      });
      if (queueId) {
        expect(await owner.delivery(conversationId, queueId)).toMatchObject({
          outcome: "completed",
          item: { mode: "after_turn", turn_id: delivered.turnId },
          receipt: {
            operation_id: delivered.ownerAttemptId,
            result: { turn_id: delivered.turnId },
          },
          turn_result: {
            operation_id: delivered.ownerAttemptId,
            turn_id: delivered.turnId,
          },
        });
        expect(await sendSecond(metered)).toEqual(delivered);
        if (proof) {
          metered.close();
          proof.mockRestore();
          // Age the delivery out of the worker's visible queue while the
          // meter is offline. None of the later messages may reach Codex.
          await execute(python, [
            "-c",
            `
import asyncio, sys
from conversation_manager import Client

async def run():
    client = Client(sys.argv[1])
    session, = [s["session_ref"] for s in client.store.all("session")]
    chat = await client.attach_conversation(session)
    try:
        for i in range(20):
            queue_id = f"discard-{i}"
            queued = await chat.enqueue_followup("unused", operation_id=queue_id, admission_scope="test-queue")
            assert queued["status"] == "completed", queued
            removed = await chat.remove_queued(queue_id, operation_id=f"remove-{i}", expected_revision=1)
            assert removed["status"] == "completed", removed
        recent = (await chat.queue_state())["items"]
        assert len(recent) == 20 and all(row["queue_id"] != sys.argv[2] for row in recent)
    finally:
        await chat.disconnect()

asyncio.run(run())
`,
            join(root, "orchestration", "conversations"),
            queueId,
          ]);
          metered = await openLocalConversationService();
          await vi.waitFor(
            async () =>
              expect(await usage()).toMatchObject({
                used_tokens: 112,
                input_tokens: 92,
                output_tokens: 20,
              }),
            { timeout: 18000 },
          );
          expect(await sendSecond(metered)).toEqual(delivered);
          await expect(
            metered.send({ ...second, operationId: "over-budget" }),
          ).rejects.toMatchObject({
            code: "budget_usage_exhausted",
          });
          expect(await usage()).toMatchObject({ used_tokens: 112 });
        }
        expect(await nativeTurns()).toHaveLength(2);
      }
      if (requirePayer && kind === "explicit") {
        await verifyManagedTurnTransfer({
          root,
          sentinel,
          sentinelAdmin,
          owner,
          source: metered,
          workspace,
          stateDirectory,
          conversationId,
          sourceTurnId: accepted.turnId,
          sourceMeter: sentinel.meter,
        });
        expect(await metered.send(input)).toEqual(accepted);
        expect(await nativeTurns()).toHaveLength(3);
      }
    } finally {
      vi.restoreAllMocks();
      vi.unstubAllEnvs();
      metered?.close();
      await releaseFirstTurn();
      await closeOwner?.();
      await sentinel.close();
      await rm(root, { recursive: true, force: true });
    }
  },
  // A full payer replay can include several independent owner processes.
  windows ? 300_000 : 60_000,
);
