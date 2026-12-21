import { execFile, spawn } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import {
  mkdtemp,
  readdir,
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
import { expect, it, vi } from "vitest";
import { SentinelPolicy } from "../packages/core/operations/dist/sentinel.js";
import {
  ConnectConversationOwner,
  type ConnectRpc,
} from "../packages/integrations/connect/dist/index.js";
import { ConversationJournal } from "../packages/orchestration/conversation/dist/journal.js";
import { ConversationTurnSpend } from "../packages/orchestration/conversation/dist/turn-spend.js";
import {
  sentinelPython as fixtureSentinelPython,
  startSentinel,
  turnRejections,
} from "./fixtures/sentinel.js";
import { configureSuiteTransfer } from "./fixtures/suite-transfer.js";

const execute = promisify(execFile);
const windows = process.platform === "win32";
const fixturePath = (name: string) =>
  fileURLToPath(new URL(`./fixtures/${name}`, import.meta.url));

it("leases one opted-in paired queue across restarts without blocking other conversations", async () => {
  const directory = await mkdtemp(join(tmpdir(), "queue-lease-"));
  const first = new ConversationJournal(directory);
  const peer = new ConversationJournal(directory);
  try {
    const key = ["scope", "route", "admission"] as const;
    const operation = (id: string) => ({
      scope: key[0],
      routeId: key[1],
      operationId: id,
      kind: "queue" as const,
      conversationId: randomUUID(),
      ownerOperationId: randomUUID(),
      digest: id,
      status: "accepted" as const,
      policyDecisionId: randomUUID(),
      ownerAttemptId: randomUUID(),
    });
    const manual = operation("manual");
    first.claim(manual);
    expect(
      first.claimProjectQueue(manual, key[2], "project-release:never").created,
    ).toBe(false);
    for (const id of ["one", "two"])
      first.claimProjectQueue(operation(id), key[2], `project-release:${id}`);
    expect(peer.nextProjectQueue("scope", "other", key[2], 1)).toBeUndefined();
    expect(peer.nextProjectQueue("scope", "route", "other", 1)).toBeUndefined();
    first.claimProjectQueue(
      { ...operation("protected"), queueMeterAuthority: "original" },
      key[2],
      "project-release:protected",
    );
    expect(peer.nextProjectQueue(...key, 1, "added-meter")).toBeUndefined();
    const old = first.nextProjectQueue(...key, 1);
    if (!old) throw new Error("Missing initial claim");
    expect(old.queueOperationId).toBe("one");
    expect(peer.nextProjectQueue(...key, 1)?.queueOperationId).toBe("two");
    expect(first.nextProjectQueue(...key, 2)).toBeUndefined();
    expect(first.nextProjectQueue(...key, 2, "changed")).toBeUndefined();
    const authorized = first.nextProjectQueue(...key, 2, "original");
    if (!authorized) throw new Error("Expected a metered lease");
    expect(authorized.queueOperationId).toBe("protected");
    const authorize = (meter?: string) =>
      peer.claimQueueRelease(...key, 3, 60003, randomUUID(), {
        delegation: false,
        supervision: false,
        project: authorized,
        meter,
      });
    expect(authorize()).toBeUndefined();
    expect(authorize("changed")).toBeUndefined();
    expect(authorize("original")?.dispatchKey).toBe(
      "project-release:protected",
    );
    const current = peer.nextProjectQueue(...key, 60002);
    if (!current) throw new Error("Missing replacement claim");
    const claim = (project: typeof current, meter?: string) =>
      first.claimQueueRelease(...key, 60003, 120003, randomUUID(), {
        project,
        meter,
        delegation: false,
        supervision: false,
      });
    expect(claim(old)).toBeUndefined();
    expect(claim(current, "added-meter")).toBeUndefined();
    expect(claim({ ...current, conversationId: randomUUID() })).toBeUndefined();
    expect(claim(current)?.dispatchKey).toBe("project-release:one");
    expect(claim(current)).toBeUndefined();
  } finally {
    peer.close();
    first.close();
    await rm(directory, { recursive: true, force: true });
  }
});

it("only advertises idle close with matching provider and worker evidence", async () => {
  const route = {
    deviceId: randomUUID(),
    deviceInstanceId: randomUUID(),
    profile: "work",
    environmentId: "project-env",
    cwd: "/project",
  };
  for (const [openCode, version, supported, unload, enabled] of [
    [false, 1, true, 1, false],
    [false, 2, true, 0, false],
    [false, 2, false, 1, false],
    [false, 2, true, 1, true],
    [true, 0, true, 0, false],
    [true, 1, false, 0, false],
    [true, 1, true, 0, true],
  ] as const) {
    const rpc = vi.fn<ConnectRpc>(async () => ({
      project_close_version: version,
      operations: {
        close_session: { supported, thread_unload_version: unload },
      },
    }));
    const owner = new ConnectConversationOwner(
      openCode
        ? { ...route, provider: "opencode", model: "openrouter/fixture" }
        : route,
      rpc,
      false,
      true,
      true,
    );
    const view = await owner.capabilities(randomUUID());
    expect(view).toMatchObject({
      operations: { close_session: { supported: enabled } },
    });
    if (enabled) expect(view).toHaveProperty("project_close_version", version);
    else expect(view).not.toHaveProperty("project_close_version");
  }
});

it("only advertises paired interrupts with a compatible companion and worker", async () => {
  const route = {
    deviceId: randomUUID(),
    deviceInstanceId: randomUUID(),
    profile: "work",
    environmentId: "codex-env",
    cwd: "/project",
  };
  for (const [version, supported] of [
    [0, true],
    [1, false],
    [1, true],
  ] as const) {
    const rpc = vi.fn<ConnectRpc>(async () => ({
      operations: { cancel: { supported } },
      ...(version && { project_interrupt_version: version }),
    }));
    const owner = new ConnectConversationOwner(route, rpc);
    const view = await owner.capabilities(randomUUID());
    const enabled = version === 1 && supported;
    expect(view).toMatchObject({
      operations: { cancel: { supported: enabled } },
    });
    if (enabled) expect(view).toHaveProperty("project_interrupt_version", 1);
    else expect(view).not.toHaveProperty("project_interrupt_version");
  }
});

it("only advertises paired steering for a metered worker and compatible companion", async () => {
  const route = {
    deviceId: randomUUID(),
    deviceInstanceId: randomUUID(),
    profile: "work",
    environmentId: "codex-env",
    cwd: "/project",
  };
  for (const [metered, version, supported] of [
    [false, 1, true],
    [true, 0, true],
    [true, 1, false],
    [true, 1, true],
  ] as const) {
    const rpc = vi.fn<ConnectRpc>(async () => ({
      operations: { steer: { supported } },
      project_steering_version: version,
    }));
    const owner = new ConnectConversationOwner(
      route,
      rpc,
      false,
      false,
      false,
      metered,
    );
    const view = await owner.capabilities(randomUUID());
    const enabled = metered && version === 1 && supported;
    expect(view).toMatchObject({
      operations: { steer: { supported: enabled } },
    });
    if (enabled) expect(view).toHaveProperty("project_steering_version", 1);
    else expect(view).not.toHaveProperty("project_steering_version");
  }
});

it("only advertises a paired Codex queue matching the launch accounting mode", async () => {
  const route = {
    deviceId: randomUUID(),
    deviceInstanceId: randomUUID(),
    profile: "work",
    environmentId: "codex-env",
    cwd: "/project",
  };
  const id = randomUUID();
  for (const [quota, metered, version, quotaVersion] of [
    [false, true, 1, 0],
    [false, false, 0, 1],
    [true, false, 1, 0],
    [true, false, 0, 1],
    [true, true, 0, 1],
    [true, true, 1, 0],
  ] as const) {
    const rpc = vi.fn<ConnectRpc>(async () => ({
      operations: { queue_update: { supported: true } },
      project_queue_version: version,
      project_quota_queue_version: quotaVersion,
      queue_modes: { after_turn: { supported: true } },
    }));
    const owner = new ConnectConversationOwner(
      route,
      rpc,
      false,
      quota,
      true,
      metered,
    );
    const view = await owner.capabilities(id);
    expect(view).not.toHaveProperty("project_quota_queue_version");
    if (quota && (metered ? version : quotaVersion) === 1) {
      expect(view).toMatchObject({
        project_queue_version: 1,
        queue_modes: { after_turn: { supported: true } },
        operations: { queue_update: { supported: true, actions: ["enqueue"] } },
      });
    } else {
      expect(view).not.toHaveProperty("project_queue_version");
      expect(view).toMatchObject({
        queue_modes: {},
        operations: { queue_update: { supported: false } },
      });
    }
  }
});

it("checks the journaled project pin on direct and reserved startup recovery", async () => {
  const route = {
    deviceId: randomUUID(),
    deviceInstanceId: randomUUID(),
    profile: "work",
    environmentId: "codex-env",
    cwd: "/project",
  };
  const id = randomUUID();
  const sessionRef = {
    adapter_id: "native-codex",
    session_id: "sdk",
    native_session_id: "thread",
    cwd: route.cwd,
  };
  const receipt = {
    id,
    environmentId: route.environmentId,
    cwd: route.cwd,
    status: "ready",
    permissionMode: "read-only",
    profileSelection: { mode: "specific", profile: route.profile },
    sessionRef,
    projectStart: true,
    providerStart: true,
  };
  const pinned = { ...receipt, requireCodexAccess: "read-only" };
  const rpc = vi.fn<ConnectRpc>(async () => pinned);
  const owner = new ConnectConversationOwner(route, rpc);
  await expect(
    owner.start({
      provider: "codex",
      environmentId: route.environmentId,
      cwd: route.cwd,
      operationId: id,
      permissionMode: "workspace-write",
    }),
  ).rejects.toMatchObject({ code: "unsupported" });
  expect(rpc).not.toHaveBeenCalled();
  const entry = {
    kind: "start",
    conversationId: null,
    launch: { permissionMode: "read-only" },
  };
  for (const key of [id, `connect-create:${id}`]) {
    for (const invalid of [
      receipt,
      { ...pinned, requireCodexAccess: "workspace-write" },
      { ...pinned, permissionMode: "full-access" },
      { ...pinned, profileSelection: { mode: "specific", profile: "other" } },
      { ...pinned, sessionRef: { ...sessionRef, native_session_id: "" } },
      { ...pinned, sessionRef: { ...sessionRef, cwd: "/elsewhere" } },
      { ...pinned, sessionRef: { ...sessionRef, adapter_id: "other" } },
    ]) {
      rpc.mockResolvedValueOnce(invalid);
      await expect(owner.lookup(key, entry)).rejects.toMatchObject({
        code: "receipt_mismatch",
        uncertain: true,
      });
    }
    await expect(owner.lookup(key, entry)).resolves.toMatchObject({
      operation: { status: "completed", result: { conversation_id: id } },
    });
    for (const permissionMode of [undefined, "read-only"]) {
      const limited = {
        ...entry,
        launch: { permissionMode, maxBackgroundAgents: 0 },
      };
      const original = permissionMode ? pinned : receipt;
      for (const changed of [
        original,
        { ...original, maxBackgroundAgents: false },
        { ...original, maxBackgroundAgents: 1 },
        {
          ...original,
          maxBackgroundAgents: 0,
          sessionRef: { ...sessionRef, native_session_id: "" },
        },
      ]) {
        rpc.mockResolvedValueOnce(changed);
        await expect(owner.lookup(key, limited)).rejects.toMatchObject({
          code: "receipt_mismatch",
          uncertain: true,
        });
      }
      rpc.mockResolvedValueOnce({ ...original, maxBackgroundAgents: 0 });
      await expect(owner.lookup(key, limited)).resolves.toMatchObject({
        operation: { status: "completed", result: { conversation_id: id } },
      });
    }
    rpc.mockResolvedValueOnce(receipt);
    await expect(
      owner.lookup(key, { ...entry, launch: null }),
    ).resolves.toMatchObject({ operation: { status: "completed" } });
  }
});

it("resumes paired project sweeps past unavailable receipts and rechecks the head", async () => {
  const policy = new SentinelPolicy({
    url: "http://127.0.0.1:9876",
    token: "test",
    actor: "actor",
    project: "project",
    mode: "enforce",
  });
  const rows = Array.from({ length: 9 }, (_, i) => ({
    conversation_id: randomUUID(),
    decision_id: randomUUID(),
    native_thread_id: randomUUID(),
    owner_operation_id: `turn-${String(i).padStart(64, "0")}`,
    state: "reserved" as const,
  }));
  const pending = vi
    .spyOn(policy, "pendingConversationTurns")
    .mockImplementation(async (_scope, _route, after) => ({
      reservations: rows.filter((row) => row.owner_operation_id > after),
      next_after: "",
    }));
  const rpc = vi.fn(async () => {
    throw new Error("companion disconnected");
  });
  const owner = new ConnectConversationOwner(
    {
      deviceId: randomUUID(),
      deviceInstanceId: randomUUID(),
      profile: "work",
      environmentId: "test",
      cwd: "/project",
    },
    rpc,
    false,
    false,
    false,
    true,
  );
  const run = (after = "") =>
    new ConversationTurnSpend(
      { policy, estimateTokens: 40, meterActor: "meter", meterToken: "test" },
      owner,
      "scope",
    ).reconcile({ after, limit: 8 });
  const eighth = rows[7],
    ninth = rows[8];
  if (!eighth || !ninth) throw new Error("The fixture needs two pages.");
  const cursor = eighth.owner_operation_id;
  expect(await run()).toEqual({ pending: true, after: cursor });
  expect(rpc).toHaveBeenCalledTimes(8);
  expect(await run(cursor)).toEqual({ pending: true });
  expect(rpc).toHaveBeenLastCalledWith(
    ninth.conversation_id,
    "inspect_project_turn_usage",
    { operationId: `suite-send:${ninth.owner_operation_id}` },
  );
  pending.mockResolvedValue({ reservations: [], next_after: "" });
  expect(await run(cursor)).toEqual({ pending: true });
  expect(await run()).toEqual({ pending: false });

  const settled = rows.map((row) => ({
    ...row,
    state: "settled" as const,
    meter_actor_id: "meter",
    owner_attempt_id: randomUUID(),
    turn_id: randomUUID(),
    root_native_turn_id: randomUUID(),
    baseline_native_turn_id: randomUUID(),
    external_index: 1,
  }));
  const first = settled[0],
    second = settled[1];
  if (!first || !second)
    throw new Error("The fixture needs two settled sends.");
  vi.spyOn(policy, "conversationContinuations").mockImplementation(
    async (_scope, _route, after) => ({
      reservations: [first, second].filter(
        (row) => row.owner_operation_id > after,
      ),
      next_after: "",
    }),
  );
  const meter = new ConversationTurnSpend(
    { policy, estimateTokens: 40, meterActor: "meter", meterToken: "test" },
    owner,
    "scope",
  );
  rpc.mockClear();
  const clock = vi
    .spyOn(performance, "now")
    .mockReturnValueOnce(0)
    .mockReturnValue(11_000);
  try {
    expect(await meter.reconcileProjectContinuations("")).toEqual({
      after: first.owner_operation_id,
    });
    expect(rpc).toHaveBeenCalledTimes(1);
  } finally {
    clock.mockRestore();
  }
  expect(
    await meter.reconcileProjectContinuations(first.owner_operation_id),
  ).toEqual({ after: "" });
  expect(rpc).toHaveBeenLastCalledWith(
    second.conversation_id,
    "inspect_project_successor",
    { turnId: second.turn_id, baseline: second.baseline_native_turn_id },
  );
});

it("matches each automatic charge to the original paired queue admission", async () => {
  const policy = new SentinelPolicy({
    url: "http://127.0.0.1:9876",
    token: "test",
    actor: "actor",
    project: "project",
    mode: "enforce",
  });
  const root = {
    conversation_id: randomUUID(),
    decision_id: randomUUID(),
    native_thread_id: randomUUID(),
    owner_operation_id: `turn-${"c".repeat(64)}`,
    owner_attempt_id: randomUUID(),
    turn_id: randomUUID(),
    root_native_turn_id: randomUUID(),
    baseline_native_turn_id: randomUUID(),
    meter_actor_id: "meter",
    state: "settled" as const,
    external_index: 2,
    queue_id: randomUUID(),
    queue_revision: 3,
  };
  vi.spyOn(policy, "conversationContinuations").mockResolvedValue({
    reservations: [root],
    next_after: "",
  });
  const settle = vi
    .spyOn(policy, "settleConversationTurn")
    .mockResolvedValue(root);
  const item = {
    mode: "after_turn",
    queue_id: root.queue_id,
    revision: root.queue_revision,
    delivery_operation_id: root.owner_attempt_id,
    admission_decision_id: root.decision_id,
  };
  const delta = {
    schema: "orchestration-mcp/conversation-continuation-1",
    conversation_id: root.conversation_id,
    owner_attempt_id: root.owner_attempt_id,
    root_turn_id: root.turn_id,
    root_native_turn_id: root.root_native_turn_id,
    baseline_native_turn_id: root.baseline_native_turn_id,
    native_thread_id: root.native_thread_id,
    native_turn_id: randomUUID(),
    turn_id: randomUUID(),
    status: "completed",
    input_tokens: 23,
    output_tokens: 5,
  };
  const rpc = vi.fn<ConnectRpc>(async () => ({ status: "pending" }));
  const owner = new ConnectConversationOwner(
    {
      deviceId: randomUUID(),
      deviceInstanceId: randomUUID(),
      profile: "work",
      environmentId: "test",
      cwd: "/project",
    },
    rpc,
    false,
    true,
    true,
    true,
  );
  const meter = new ConversationTurnSpend(
    { policy, estimateTokens: 40, meterActor: "meter", meterToken: "test" },
    owner,
    "scope",
  );
  for (const proof of [
    delta,
    { ...delta, queue: item, provider_rejection: "provider_rate_limited" },
    { ...delta, queue: item, status: "failed", provider_rejection: "private" },
    { ...delta, queue: item, status: "failed", provider_rejection: null },
    ...[
      { queue_id: randomUUID() },
      { revision: 4 },
      { mode: "next_tool_completion" },
      { delivery_operation_id: randomUUID() },
      { admission_decision_id: randomUUID() },
      { text: "private" },
    ].map((change) => ({ ...delta, queue: { ...item, ...change } })),
  ]) {
    rpc.mockResolvedValueOnce(proof);
    await meter.reconcileProjectContinuations("");
    expect(settle).not.toHaveBeenCalled();
  }
  rpc.mockResolvedValueOnce({
    ...delta,
    queue: item,
    status: "failed",
    provider_rejection: "provider_quota_exhausted",
  });
  await meter.reconcileProjectContinuations("");
  expect(settle).toHaveBeenCalledExactlyOnceWith(
    "test",
    expect.objectContaining({
      external_index: 2,
      status: "failed",
      provider_rejection: "provider_quota_exhausted",
      decision_id: root.decision_id,
      queue_id: root.queue_id,
      queue_revision: root.queue_revision,
    }),
  );
});

it.for([
  "quota only",
  "quota with queue and inventory",
  "quota with automatic queue",
  "paired resources",
  "paired resources and start window",
  "paired resources on native Codex",
  "paired Chat resources",
  "paired Chat resources and start window",
  "paired Chat resources on native Codex",
  "paired Chat resources and queued delivery",
  "quota and inventory",
  "turn budget and inventory",
  "turn budget with enrolled payer and inventory",
  "turn budget with enrolled payer, missing usage baseline and inventory",
  "turn budget with enrolled payer, automatic turns and inventory",
  "turn budget with enrolled payer, rejected automatic turns and inventory",
  "turn budget with reviewed interrupt and inventory",
  "turn budget with reviewed background reads and inventory",
  "turn budget with enrolled payer, reviewed close and inventory",
  "turn budget with enrolled payer, steering and inventory",
  "turn budget with enrolled payer, tool guidance and inventory",
  "turn budget with enrolled payer, queue and inventory",
  "turn budget with enrolled payer, guided queue and inventory",
  "turn budget with enrolled payer, automatic queue and inventory",
  "turn budget with enrolled payer, reviewed payer transfer and inventory",
  "turn budget with enrolled payer, estimates and inventory",
  "turn budget with enrolled payer, guidance estimates and inventory",
  "turn budget with enrolled payer, estimate round trip and inventory",
  "turn budget with enrolled payer, queue estimate round trip and inventory",
  "turn budget only",
])(
  "guards paired project launches and sends with %s",
  {
    timeout: windows
      ? 540_000
      : process.platform === "darwin"
        ? 240_000
        : 120_000,
  },
  async (checks, context) => {
    const sentinelPython = fixtureSentinelPython;
    const chatResources = checks.startsWith("paired Chat resources");
    const queuedChat = checks.endsWith("queued delivery");
    const resourceCase = chatResources || checks.startsWith("paired resources");
    const inventory = checks.endsWith("inventory") || resourceCase;
    const windowed = checks.endsWith("start window");
    const enrolled = checks.includes("enrolled payer");
    const interrupt = checks.includes("reviewed interrupt");
    const background = checks.includes("reviewed background reads");
    const closing = checks.includes("reviewed close");
    const toolGuidance = checks.includes("tool guidance");
    const steering = toolGuidance || checks.includes("steering");
    const queued = checks.includes("queue and inventory");
    const quotaQueue = checks.startsWith("quota with");
    const guidedQueue = checks.includes("guided queue");
    const autoQueue = checks.includes("automatic queue");
    const automatic = checks.includes("automatic turns");
    const queueRoundTrip = checks.includes("queue estimate round trip");
    const roundTrip = checks.includes("estimate round trip");
    const transfers = roundTrip || checks.includes("reviewed payer transfer");
    const forecasts = roundTrip || checks.includes("estimates");
    const guidanceForecast = checks.includes("guidance estimates");
    const metered = checks.startsWith("turn budget");
    const pinned =
      checks === "turn budget with enrolled payer and inventory" ||
      checks === "quota and inventory";
    const python = process.env.CONDUCTOR_FIXTURE_PYTHON;
    const suite = process.env.CONDUCTOR_SUITE_ROOT;
    const real = checks.endsWith("on native Codex");
    const provider = real
      ? process.env.CONDUCTOR_NATIVE_CODEX_BINARY
      : process.env.CONDUCTOR_MANAGED_CODEX_FIXTURE;
    let companionEnvironment: NodeJS.ProcessEnv | undefined;
    if (
      !python ||
      !suite ||
      !provider ||
      !sentinelPython ||
      (windows && !process.env.CM_TEST_COMMAND_LAUNCHER)
    )
      return context.skip();
    const root = await mkdtemp(join(await realpath(tmpdir()), "cpq-"));
    const sentinel = metered
      ? await startSentinel(root, inventory ? 70 : 200, {
          dailyCostLimit: "0.10",
          ...((queued || toolGuidance || queueRoundTrip) && {
            conversationQueue: { limit: 1, timeout: 600 },
          }),
          ...(forecasts && { estimateAgeSeconds: 600 }),
        })
      : await startSentinel(
          root,
          undefined,
          queuedChat || quotaQueue
            ? { conversationQueue: { limit: 1, timeout: 600 } }
            : undefined,
        );
    let destinationOperator = "";
    let destinationReviewer = "";
    const projectsFile = join(root, "turn-projects.json");
    const fixture = spawn(
      python,
      [
        fixturePath("turn-spend-owner.py"),
        root,
        suite,
        provider,
        ...(real ? ["--native-codex-binary", "--offline-companion"] : []),
        ...(metered || queuedChat || quotaQueue ? ["--hold-first-turn"] : []),
        ...(automatic ? ["--hold-provider-resume"] : []),
        ...(steering ? ["--steering-spend"] : []),
      ],
      {
        stdio: ["pipe", "pipe", "inherit"],
      },
    );
    const exited = new Promise((resolve) => fixture.once("close", resolve));
    const lines = createInterface({ input: fixture.stdout });
    const command = async (
      action: string,
      args: Record<string, unknown>,
      // The guided release crosses several bridge restarts before steering.
      // Keep one allowance window for the queue's 600-second lifetime.
      age = guidedQueue ? "600" : "180",
    ) => {
      const { stdout } = await execute(
        python,
        [
          fixturePath("suite-embedded-chat-owner.py"),
          root,
          suite,
          action,
          JSON.stringify(
            chatResources
              ? Object.fromEntries(
                  Object.entries(args).filter(
                    ([key]) => !["stripSnapshot", "loseReply"].includes(key),
                  ),
                )
              : args,
          ),
        ],
        {
          signal: action === "paired-cleanup" ? undefined : context.signal,
          env: {
            ...(companionEnvironment ?? process.env),
            ...(real && { CONDUCTOR_FIXTURE_COMPANION_CODEX: provider }),
            SUITE_CONDUCTOR_NODE: process.execPath,
            SUITE_CONDUCTOR_PROJECT_AUTO_RELEASE: args.noAuto ? "0" : "1",
            CONDUCTOR_FIXTURE_CHANGED_BACKGROUND: args.replaceProcess
              ? "1"
              : "0",
            SUITE_CONDUCTOR_CLI: fileURLToPath(
              new URL(
                "../packages/orchestration/conversation/dist/cli.js",
                import.meta.url,
              ),
            ),
            SUITE_CONDUCTOR_PIN_PROJECT_CODEX_ACCESS: pinned ? "1" : "0",
            ...(resourceCase && {
              SUITE_CONDUCTOR_PAIRED_CHAT_ROUTE: chatResources ? "1" : "0",
              CONVERSATION_MANAGER_RUNTIME_CAPABILITIES: "1",
              AIXAND_CONNECT_PROJECT_PROMPT_STORE: join(
                root,
                "workspace",
                "private-store",
              ),
              AIXAND_CONNECT_PROJECT_SKILL_STORE: join(root, "private-skills"),
              CONDUCTOR_FIXTURE_DROP_COMPANION_START_REPLY: args.loseReply
                ? "1"
                : "0",
              CONDUCTOR_FIXTURE_STRIP_PROJECT_SNAPSHOT: args.stripSnapshot
                ? "1"
                : "0",
            }),
            CONDUCTOR_STATE_DIR: join(root, "project-state"),
            CONDUCTOR_SENTINEL_URL: sentinel.url,
            CONDUCTOR_SENTINEL_MODE: "enforce",
            CONDUCTOR_SENTINEL_PROJECT: "fixture-project",
            CONDUCTOR_SENTINEL_ACTOR: "fixture-actor",
            CONDUCTOR_SENTINEL_TOKEN: sentinel.client,
            CONDUCTOR_SENTINEL_QUOTA_MAX_AGE_SECONDS:
              real || checks === "turn budget only"
                ? undefined
                : age || undefined,
            CONDUCTOR_SENTINEL_MCP_TOOL_INVENTORY: inventory ? "1" : "0",
            CONDUCTOR_SENTINEL_CONVERSATION_ACCESS: background ? "1" : "0",
            ...(forecasts && {
              CONDUCTOR_SENTINEL_TURN_ESTIMATE_SOURCE: args.disableSource
                ? undefined
                : "plan",
            }),
            ...(enrolled && {
              CONDUCTOR_SENTINEL_TURN_PAYER_REQUIRED: "1",
              AIXAND_CONNECT_SENTINEL_PROJECT_PAYER_CONFIG: join(
                root,
                "project-payer.json",
              ),
              SUITE_CONDUCTOR_SENTINEL_TURN_PROJECTS:
                transfers && !args.withoutProjects ? projectsFile : undefined,
              CONDUCTOR_FIXTURE_DROP_PAYER_APPLY: args.dropApply
                ? "1"
                : undefined,
              CONDUCTOR_SENTINEL_TURN_PAYER_OPERATOR_TOKEN: args.accept
                ? destinationOperator
                : args.enroll
                  ? sentinel.operator
                  : undefined,
            }),
            ...((metered || args.enableMeter) && !args.disableMeter
              ? {
                  CONDUCTOR_SENTINEL_TURN_METER_ACTOR: "fixture-meter",
                  CONDUCTOR_SENTINEL_TURN_METER_TOKEN: args.wrongMeter
                    ? sentinel.client
                    : sentinel.meter,
                  CONDUCTOR_SENTINEL_TURN_TOKEN_ESTIMATE: args.lowerEstimate
                    ? "1"
                    : "40",
                  CONDUCTOR_SENTINEL_TURN_COST_ESTIMATE: inventory
                    ? "0.04"
                    : "0.06",
                  CONDUCTOR_SENTINEL_TURN_COST_CURRENCY: "USD",
                }
              : {}),
          },
        },
      );
      return JSON.parse(stdout);
    };
    const relay = (request: object, options: object = {}, age?: string) =>
      command("project-relay", { command: request, ...options }, age);
    const approve = async (held: Awaited<ReturnType<typeof relay>>) => {
      expect(held).toMatchObject({
        error: { code: "policy_approval_required" },
      });
      return review(held.recovery.sentinel.approvalId);
    };
    const review = async (approval: string, operator = sentinel.operator) => {
      const result = await fetch(
        `${sentinel.url}/v1/approvals/${approval}/review`,
        {
          method: "POST",
          headers: {
            authorization: `Bearer ${operator}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({ resolution: "approved" }),
        },
      );
      expect(result.status).toBe(200);
      await result.body?.cancel();
      return { approval };
    };
    // A timed-out test can still be awaiting the bridge when Vitest finishes it.
    // Keep cleanup independent of the aborted request and wait for it exactly once.
    let shutdown: Promise<void> | undefined;
    const close = () =>
      (shutdown ??= (async () => {
        try {
          await command("paired-cleanup", {});
        } finally {
          lines.close();
          fixture.stdin.end();
          await exited;
          await sentinel.close();
          await rm(root, { recursive: true, force: true });
        }
      })());
    context.onTestFinished(close, 90000);
    try {
      const ready = await lines[Symbol.asyncIterator]().next();
      if (ready.done)
        throw new Error("The offline provider stopped during setup.");
      const { native, workspace, environmentId, offlineEnvironment } =
        JSON.parse(ready.value);
      if (real) {
        if (!offlineEnvironment?.HOME)
          throw new Error("Missing isolated companion home");
        companionEnvironment = offlineEnvironment;
      }
      await writeFile(join(workspace, ".fixture-model"), "fixture-model");
      if (resourceCase) {
        await writeFile(join(native, "fixture-catalog.json"), "[]");
        await writeFile(join(native, "fixture-instruction-sources.json"), "[]");
        const setup = JSON.parse(
          (
            await execute(sentinelPython, [
              fixturePath("managed-launch-resources.py"),
              root,
              native,
              "setup",
            ])
          ).stdout,
        );
        if (windowed)
          await execute(sentinelPython, [
            "-c",
            "import sys; from sentinel import Sentinel; Sentinel(sys.argv[1]).set_delegation_provider_starts('fixture-project',window_seconds=300,max_starts=1,reason='Verify prepared paired selection.')",
            join(root, "sentinel.sqlite3"),
          ]);
        const projectResources = {
          instructions: {
            publisher: "local",
            package: "review",
            prompt: "review",
            revision: setup.revision,
          },
          skills: [
            {
              name: "audit",
              publisher: "example",
              skill_id: "security-review",
              revision: setup.skillTarget.revision,
              digest: setup.skill.digest,
            },
          ],
        };
        const start = {
          name: "start",
          provider: "codex",
          environmentId,
          operationId: "paired-selection",
          projectResources,
        };
        const chat = {
          key: randomUUID(),
          provider: "codex",
          remoteProfile: "work",
          mode: "chat",
          cwd: workspace,
          permissionMode: "read-only",
          projectResources,
        };
        const pending = chatResources
          ? await command("paired-create", {
              ...chat,
              fixtureRefreshQuota: !real,
            })
          : await relay(start, { refreshQuota: !real });
        expect(pending, JSON.stringify(pending)).toMatchObject({
          error: { code: "policy_approval_required" },
        });
        const details = await fetch(
          `${sentinel.url}/v1/approvals/${chatResources ? pending.approval : pending.recovery.sentinel.approvalId}`,
          {
            headers: { authorization: `Bearer ${sentinel.operator}` },
          },
        );
        expect(details.status).toBe(200);
        const summary = (await details.json()).request.context
          .managed_resources;
        expect(summary).toMatchObject({
          instructions: [projectResources.instructions],
          skills: projectResources.skills,
          instruction_count: 1,
          skill_count: 1,
          skipped_count: 0,
        });
        expect(JSON.stringify([summary, pending])).not.toMatch(
          /private-instructions|private-store|private-skill|SKILL\.md/u,
        );
        const approval = chatResources
          ? await review(pending.approval)
          : await approve(pending);
        if (chatResources) {
          expect(pending).toMatchObject({
            ownerStatus: "prepared",
            snapshot: summary.snapshot_digest,
          });
          expect(
            await command("paired-create", {
              ...chat,
              projectResources: { skills: projectResources.skills },
            }),
          ).toMatchObject({ error: { code: "conflict" } });
        }
        if (!chatResources && !real && !windowed) {
          for (const subset of [
            { instructions: projectResources.instructions },
            { skills: projectResources.skills },
          ]) {
            const changed = await relay(
              { ...start, projectResources: subset },
              approval,
            );
            expect(changed, JSON.stringify(changed)).toMatchObject({
              error: {
                code: "policy_denied",
                message: expect.stringContaining("approval_request_mismatch"),
              },
              recovery: { sentinel: { approvalId: approval.approval } },
            });
          }
        }
        expect(await readdir(native)).not.toContain("creations.jsonl");
        const prompt = join(setup.skill.export, "SKILL.md");
        const original = await readFile(prompt);
        let id: string;
        let approvedSnapshot: string;
        if (chatResources) {
          const receipt = await command("paired-create", {
            ...chat,
            loseReply: windowed,
          });
          if (windowed) {
            expect(receipt, JSON.stringify(receipt)).toMatchObject({
              ownerStatus: "ready",
              error: { uncertain: true },
            });
            const stripped = await command("paired-status", {
              key: chat.key,
              stripSnapshot: true,
            });
            expect(stripped, JSON.stringify(stripped)).not.toMatchObject({
              response: { sessionConfirmed: true },
            });
          }
          const accepted = windowed
            ? await command("paired-status", { key: chat.key })
            : receipt;
          expect(accepted, JSON.stringify(accepted)).toMatchObject({
            response: { sessionConfirmed: true },
            snapshot: summary.snapshot_digest,
          });
          expect((await command("paired-create", chat)).remoteSessionId).toBe(
            accepted.remoteSessionId,
          );
          id = chat.key;
          approvedSnapshot = accepted.snapshot;
        } else {
          await writeFile(prompt, "drifted skill");
          const drifted = await relay(start, approval);
          expect(drifted, JSON.stringify(drifted)).toMatchObject({
            error: { code: "resource_changed" },
          });
          expect(await readdir(native)).not.toContain("creations.jsonl");
          await writeFile(prompt, original);
          const receipt = await relay(start, {
            ...approval,
            loseReply: windowed,
          });
          const inspect = { name: "operation", operationId: start.operationId };
          if (windowed) {
            expect(receipt, JSON.stringify(receipt)).toMatchObject({
              response: { status: "uncertain" },
            });
            expect(await relay(inspect, { stripSnapshot: true })).toMatchObject(
              {
                error: { code: "receipt_mismatch" },
              },
            );
          }
          const accepted = windowed ? await relay(inspect) : receipt;
          expect(accepted, JSON.stringify(accepted)).toMatchObject({
            response: {
              status: "completed",
              conversationId: expect.any(String),
              resourceSnapshotRef: expect.stringMatching(/^sha256:/u),
            },
          });
          expect((await relay(start)).response).toEqual(accepted.response);
          id = accepted.response.conversationId;
          approvedSnapshot = accepted.response.resourceSnapshotRef;
        }
        if (!real)
          expect(
            (
              await readFile(join(native, "instruction-digests"), "utf8")
            ).trim(),
          ).toBe(
            createHash("sha256")
              .update("[user]\nprivate-instructions\n")
              .digest("hex"),
          );
        const owner = JSON.parse(
          await readFile(
            join(root, "companion", "managed-chats", `${id}.json`),
            "utf8",
          ),
        );
        expect(owner.settings.instructions.text).toContain(
          "private-instructions",
        );
        expect(owner.settings.skills[0].digest).toBe(setup.skill.digest);
        expect(owner.projectResourceSnapshot).toBe(approvedSnapshot);
        await execute(sentinelPython, [
          "-c",
          `import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
key = "paired-project-runtime"
draft = s.save_draft(dict(schema_version=1, id=key, operation="conversation.send",
    scope=dict(type="project",id="fixture-project"), rules=[
        dict(id="require-reviewed-snapshot",effect="DENY",reason="Keep the original paired resources.",
             when={"not":dict(field="context.runtime_launch_snapshot",op="eq",value=sys.argv[2])})]))
s.publish(key, expected_generation=draft["draft_generation"])
if sys.argv[3] == "queue":
    key = "conversation-queue-dispatch-quota"
    match = dict(field="context.runtime_launch_snapshot",op="eq",value=sys.argv[2])
    draft = s.save_draft(dict(schema_version=1, id=key, operation="conversation.queue_dispatch",
        scope=dict(type="project",id="fixture-project"), rules=[
            dict(id="deny-changed",effect="DENY",reason="Restore the approved Chat.",when={"not":match}),
            dict(id="review",effect="REQUIRE_APPROVAL",independent_reviewer=True,
                 reason="Review this delivery against the original launch.",when=match)]),
        expected_generation=s.get_policy(key)["draft_generation"])
    s.publish(key, expected_generation=draft["draft_generation"])`,
          join(root, "sentinel.sqlite3"),
          owner.projectResourceSnapshot,
          queuedChat ? "queue" : "send",
        ]);
        const send = {
          name: "send",
          operationId: "send-paired",
          conversationId: id,
          text: queuedChat ? "metered:first" : "Check project status.",
        };
        expect(owner.projectResourceSnapshot).toBe(summary.snapshot_digest);
        await writeFile(prompt, "changed after launch");
        const chatSend = () =>
          command("chat-send", {
            chatId: id,
            key: randomUUID(),
            text: send.text,
          });
        const blocked = chatResources
          ? await chatSend()
          : await relay({ ...send, operationId: "skill-changed" });
        expect(blocked, JSON.stringify(blocked)).toMatchObject({
          error: { code: "mcp_inventory_unavailable" },
        });
        expect(await readdir(workspace)).not.toContain("project-deliveries");
        await writeFile(prompt, original);
        const delivered = chatResources ? await chatSend() : await relay(send);
        expect(delivered, JSON.stringify(delivered)).toMatchObject(
          chatResources
            ? { turn: expect.any(String) }
            : { response: { status: "accepted" } },
        );
        if (queuedChat) {
          const followup = {
            chatId: id,
            key: randomUUID(),
            text: "Deliver this after the reviewed turn.",
          };
          try {
            const queued = await command("chat-queue", followup);
            expect(queued, JSON.stringify(queued)).toMatchObject({
              queue: { messages: [{ text: followup.text }] },
            });
          } finally {
            await writeFile(join(root, "release-first-turn"), "");
          }
          const sweep = () => command("catalog-sweep", { chatId: id });
          const queueReview = async () =>
            (await sweep()).reviews?.[0]?.approvalId;
          await expect
            .poll(queueReview, { timeout: 40000 })
            .toEqual(expect.any(String));
          const token = await queueReview();
          const detail = await fetch(`${sentinel.url}/v1/approvals/${token}`, {
            headers: { authorization: `Bearer ${sentinel.operator}` },
          });
          expect(
            (await detail.json()).request.context.runtime_launch_snapshot,
          ).toBe(summary.snapshot_digest);
          await review(token);
          await writeFile(prompt, "changed while the message was queued");
          await sweep();
          expect(await command("chat-open", { chatId: id })).toMatchObject({
            queue: { messages: [{ text: followup.text }] },
          });
          expect(
            (await readFile(join(native, "turns.jsonl"), "utf8"))
              .trim()
              .split("\n"),
          ).toHaveLength(1);
          await writeFile(prompt, original);
          await sweep();
          await expect
            .poll(() => command("chat-open", { chatId: id }), {
              timeout: 30000,
            })
            .toMatchObject({ queue: { messages: [] } });
          await sweep();
          expect(
            (await readFile(join(native, "turns.jsonl"), "utf8"))
              .trim()
              .split("\n"),
          ).toHaveLength(2);
        }
        if (real) {
          await vi.waitFor(
            async () => {
              const log = (
                await readFile(join(root, "model-requests.jsonl"), "utf8")
              )
                .trim()
                .split("\n");
              expect(JSON.parse(log[0] ?? "{}")).toMatchObject({
                instructions: true,
                skill: true,
              });
            },
            { timeout: 20000 },
          );
          return;
        }
        expect(JSON.stringify([pending, delivered])).not.toMatch(
          /private-instructions|private-store|private-skill/u,
        );
        expect(
          (await readFile(join(native, "creations.jsonl"), "utf8"))
            .trim()
            .split("\n"),
        ).toHaveLength(1);
        return;
      }
      const catalog = join(native, "fixture-catalog.json");
      const definition = (field: string) =>
        JSON.stringify([
          {
            name: "fixture",
            runtimeStatus: "connected",
            serverCapabilities: { tools: {} },
            tools: {
              read: {
                name: "read",
                inputSchema: { type: "object", required: [field] },
              },
            },
          },
        ]);
      if (inventory) await writeFile(catalog, definition("path"));
      if (pinned) {
        await execute(sentinelPython, [
          "-c",
          `
from importlib.resources import files
import json, sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
review = json.loads(files("sentinel").joinpath("examples", "codex-workspace-review.json").read_text())
review["scope"]["id"] = "fixture-project"
draft = s.save_draft(review)
s.publish(review["id"], expected_generation=draft["draft_generation"])
`,
          join(root, "sentinel.sqlite3"),
        ]);
      }
      if (metered) {
        const admin = async (...args: string[]) =>
          JSON.parse(
            (
              await execute(sentinelPython, [
                "-m",
                "sentinel.cli",
                "--db",
                join(root, "sentinel.sqlite3"),
                ...args,
              ])
            ).stdout,
          );
        await admin(
          "budget",
          "admission",
          "turn-meter",
          "fixture-project",
          "required",
        );
        if (enrolled) {
          const dispatcher = await admin(
            "credential",
            "issue",
            "--project",
            "fixture-project",
            "--actor",
            "project-dispatcher",
            "--role",
            "operator",
          );
          const privateFile = async (file: string, data: object) => {
            const writing = execute(python, [
              "-c",
              `
import json, sys
sys.path.insert(0,sys.argv[1])
from orchestration_mcp.broker import write_private
write_private(sys.argv[2],json.load(sys.stdin))
`,
              join(suite, "mcps", "orchestration", "src"),
              file,
            ]);
            writing.child.stdin?.end(JSON.stringify(data));
            await writing;
          };
          await privateFile(join(root, "project-payer.json"), {
            url: sentinel.url,
            token: dispatcher.token,
            strict: true,
            workspaces: { [workspace]: "fixture-project" },
          });
          if (transfers) {
            const incoming = await configureSuiteTransfer(
              admin,
              privateFile,
              root,
              projectsFile,
              sentinel.url,
              sentinelPython,
            );
            destinationOperator = incoming.operator;
            destinationReviewer = incoming.reviewer;
          }
          await admin(
            "budget",
            "turn-payer",
            "enforcement",
            "required",
            "--reason",
            "Require verified project payers.",
          );
        }
        if (!inventory) {
          await execute(sentinelPython, [
            "-c",
            `
from sentinel import Sentinel
import sys
s = Sentinel(sys.argv[1])
key = "conversation-quota"
draft = s.save_draft(dict(schema_version=1,id=key,operation="conversation.start",
    scope=dict(type="project",id="fixture-project"),
    rules=[dict(id="paired",effect="ALLOW",reason="Test the turn budget independently of quota.",
                when=dict(field="context.source",op="eq",value="suite_connect_project"))]),
    expected_generation=s.get_policy(key)["draft_generation"])
s.publish(key,expected_generation=draft["draft_generation"])
key = "conversation-send-model"
draft = s.save_draft(dict(schema_version=1,id=key,operation="conversation.send",
    scope=dict(type="project",id="fixture-project"),
    rules=[dict(id="project-budget",effect="ALLOW",reason="Reserve the verified project thread.",
                when={"all":[dict(field="context.source",op="eq",value="suite_connect_project"),
                             dict(field="context.conversation_turn_basis.native_thread_id",op="exists"),
                             dict(field="context.conversation_turn_basis.estimate_tokens",op="eq",value=40)]})]),
    expected_generation=s.get_policy(key)["draft_generation"])
s.publish(key,expected_generation=draft["draft_generation"])
`,
            join(root, "sentinel.sqlite3"),
          ]);
        }
        if (closing) {
          await execute(sentinelPython, [
            "-c",
            `
import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
policy = s.save_draft(dict(schema_version=1,id="paired-close",operation="conversation.close",
    scope=dict(type="project",id="fixture-project"), rules=[dict(id="review",effect="REQUIRE_APPROVAL",
    independent_reviewer=True, reason="Close the reviewed paired Codex session.",
    when={"all":[dict(field="context.source",op="eq",value="suite_connect_project"),
                 dict(field="context.provider",op="eq",value="codex")]})]))
s.publish("paired-close", expected_generation=policy["draft_generation"])
`,
            join(root, "sentinel.sqlite3"),
          ]);
        }
        if (interrupt) {
          await execute(sentinelPython, [
            "-c",
            `
import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
policy = s.save_draft(dict(schema_version=1,id="paired-interrupt",operation="conversation.interrupt",
    scope=dict(type="project",id="fixture-project"), rules=[dict(id="review",effect="REQUIRE_APPROVAL",
    independent_reviewer=True, reason="Interrupt the reviewed project turn.",
    when={"all":[dict(field="context.source",op="eq",value="suite_connect_project"),
                 dict(field="context.turn_id",op="exists")]})]))
s.publish("paired-interrupt", expected_generation=policy["draft_generation"])
`,
            join(root, "sentinel.sqlite3"),
          ]);
        }
        const start = {
          name: "start",
          provider: "codex",
          environmentId,
          operationId: "metered-project",
        };
        const launch = await relay(start, { refreshQuota: true });
        expect(launch, JSON.stringify(launch)).toMatchObject({
          response: { status: "completed" },
        });
        if (background) {
          await execute(sentinelPython, [
            "-c",
            `
import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
import json
from importlib.resources import files
receipt = s.save_draft(dict(schema_version=1, id="project-stop-receipt", operation="conversation.inspect_operation",
    scope=dict(type="project", id="fixture-project"), rules=[dict(id="read", effect="ALLOW",
    reason="Inspect the exact stop receipt.", when=dict(field="context.operation_kind", op="eq", value="background-stop"))]))
s.publish("project-stop-receipt", expected_generation=receipt["draft_generation"])
for name in ("inventory", "agent", "process", "stop"):
    policy = json.loads(files("sentinel").joinpath("examples", f"paired-project-background-{name}.json").read_text())
    policy["scope"]["id"] = "fixture-project"
    draft = s.save_draft(policy, expected_generation=0)
    s.publish(policy["id"], expected_generation=draft["draft_generation"])
`,
            join(root, "sentinel.sqlite3"),
          ]);
          const conversationId = launch.response.conversationId;
          const activity = { name: "background", conversationId };
          const agent = {
            name: "background-agent",
            conversationId,
            agentId: "child",
          };
          const processRead = {
            name: "background-process",
            conversationId,
            processId: "process-1",
          };
          await writeFile(
            join(native, "background-fixture.json"),
            JSON.stringify({
              reply: "private-reply",
              output: "private-output",
            }),
          );
          const granted = async (request: object) => {
            const pending = await relay(request);
            expect(JSON.stringify(pending)).not.toContain("private-");
            return approve(pending);
          };
          const inventoryGrant = await granted(activity);
          expect(await relay(activity, inventoryGrant)).toMatchObject({
            response: {
              agents: [{ id: "child" }],
              processes: [{ id: "process-1", canStop: true }],
            },
          });
          const agentGrant = await granted(agent);
          expect(
            await relay({ ...agent, agentId: "foreign" }, agentGrant),
          ).toHaveProperty("error");
          expect(
            await relay(agent, { ...agentGrant, newInstance: true }),
          ).toMatchObject({ error: { code: "pairing_changed" } });
          expect(await readdir(native)).not.toContain("background-reads");
          expect(
            JSON.stringify((await relay(agent, agentGrant)).response),
          ).toContain("private-reply");
          const outputGrant = await granted(processRead);
          expect(
            await relay({ ...processRead, processId: "another" }, outputGrant),
          ).toHaveProperty("error");
          expect(await relay(processRead, outputGrant)).toMatchObject({
            response: { text: "private-output" },
          });
          const foreign = { ...agent, agentId: "foreign" };
          expect(await relay(foreign, await granted(foreign))).toHaveProperty(
            "error",
          );
          const reads = (
            await readFile(join(native, "background-reads"), "utf8")
          )
            .trim()
            .split(/\r?\n/u);
          expect(reads).toHaveLength(2);
          expect(reads[0]).toBe("child");
          const stop = {
            ...processRead,
            name: "background-stop",
            operationId: "stop-replaced",
          };
          const stale = await granted(stop);
          expect(
            await relay(stop, { ...stale, newInstance: true }),
          ).toMatchObject({ error: { code: "pairing_changed" } });
          const changed = await relay(stop, { ...stale, replaceProcess: true });
          expect(changed, JSON.stringify(changed)).toMatchObject({
            response: { status: "failed", error: { code: "conflict" } },
          });
          expect(await readdir(native)).not.toContain("background-stops");
          const retry = { ...stop, operationId: "stop-current" };
          const grant = await granted(retry);
          const lost = await relay(retry, { ...grant, loseReply: true });
          expect(lost, JSON.stringify(lost)).toMatchObject({
            response: {
              status: "uncertain",
              policyDecisionId: expect.any(String),
            },
          });
          const lookup = { name: "operation", operationId: retry.operationId };
          expect(await relay(lookup, { changeUsage: true })).toMatchObject({
            error: { code: "receipt_mismatch" },
            usageChanged: true,
          });
          const receipt = await relay(lookup);
          expect(receipt, JSON.stringify(receipt)).toMatchObject({
            response: {
              status: "completed",
              conversationId,
              policyDecisionId: lost.response.policyDecisionId,
              ownerAttemptId: `suite-project-stop:${lost.response.ownerOperationId}`,
            },
          });
          expect((await relay(retry)).response).toEqual(receipt.response);
          expect(await relay({ ...retry, processId: "other" })).toHaveProperty(
            "error",
          );
          expect(
            (await readFile(join(native, "background-stops"), "utf8"))
              .trim()
              .split(/\r?\n/u),
          ).toEqual(["replacement"]);
          return;
        }
        const sibling = await relay({
          ...start,
          operationId: "metered-sibling",
        });
        expect(sibling).toMatchObject({ response: { status: "completed" } });
        const first = {
          name: "send",
          conversationId: launch.response.conversationId,
          operationId: "metered-first",
          text: automatic ? "metered:provider-resume" : "metered:first",
        };
        const second = {
          ...first,
          conversationId: sibling.response.conversationId,
          operationId: "metered-second",
          text: "metered:second",
        };
        const transferPayer = (
          action: string,
          transfer?: object,
          options: object = {},
          conversationId = first.conversationId,
        ) =>
          relay(
            { name: "project-payer", action, conversationId, transfer },
            options,
          );
        const totals = async (operator = sentinel.operator) => {
          const response = await fetch(`${sentinel.url}/v1/token-usage`, {
            headers: { authorization: `Bearer ${operator}` },
          });
          expect(response.status).toBe(200);
          return response.json();
        };
        if (enrolled) {
          const payer = (conversationId: string, action: string) =>
            relay(
              { name: "project-payer", conversationId, action },
              { enroll: action === "enroll" },
            );
          expect(await relay(first)).toMatchObject({
            error: { code: "turn_payer_unavailable" },
          });
          expect(
            await relay({
              name: "suite-project-payer",
              conversationId: first.conversationId,
              action: "enroll",
            }),
          ).toMatchObject({ error: { code: "unsupported" } });
          const owner = await payer(first.conversationId, "owner");
          expect(owner).toEqual({
            owner_id: expect.any(String),
            project_id: "fixture-project",
            enrollment_ready: true,
          });
          await admin(
            "budget",
            "turn-payer",
            "grant-owner",
            "fixture-project",
            "--owner-id",
            owner.owner_id,
            "--operator",
            "fixture-reviewer",
            "--dispatch-operator",
            "project-dispatcher",
            "--reason",
            "Grant the paired project owner.",
          );
          for (const send of [first, second]) {
            expect(await payer(send.conversationId, "status")).toMatchObject({
              error: { code: "turn_payer_unavailable" },
            });
            for (const action of ["enroll", "enroll", "status"])
              expect(await payer(send.conversationId, action)).toEqual({
                payer_revision: 1,
              });
          }
          if (forecasts) {
            expect(await relay(first, { disableSource: true })).toHaveProperty(
              "error",
            );
            expect(await readdir(native)).not.toContain("turns.jsonl");
            const blocked = await relay(first);
            expect(blocked).toHaveProperty("error");
            expect(JSON.stringify(blocked)).not.toContain("intent_digest");
            const pending = () => payer(first.conversationId, "estimates");
            const requests = await pending();
            expect(requests).toEqual({
              requests: [
                {
                  operationId: first.operationId,
                  estimateSubject: expect.objectContaining({
                    operation: "conversation.send",
                    source: "plan",
                    consumer_actor_id: "fixture-actor",
                    intent_digest: expect.stringMatching(/^[0-9a-f]{64}$/u),
                    estimate: {
                      tokens: 40,
                      cost: { amount: "0.04", currency: "USD" },
                    },
                  }),
                },
              ],
            });
            expect(JSON.stringify(requests)).not.toContain(first.text);
            expect(await payer(second.conversationId, "estimates")).toEqual({
              requests: [],
            });
            const subject = requests.requests[0].estimateSubject;
            const attest = async (digest: string, basis = subject) => {
              const reply = await fetch(
                `${sentinel.url}/v1/usage-estimates/attestations`,
                {
                  method: "POST",
                  headers: {
                    authorization: `Bearer ${sentinel.meter}`,
                    "content-type": "application/json",
                  },
                  body: JSON.stringify({
                    ...basis,
                    schema_version: 1,
                    attestation_id: randomUUID(),
                    source_ref: "project-plan",
                    intent_digest: digest,
                    observed_at: new Date().toISOString(),
                  }),
                },
              );
              expect(reply.status).toBe(200);
              await reply.body?.cancel();
            };
            await attest("f".repeat(64));
            expect(await relay(first)).toHaveProperty("error");
            expect(await readdir(native)).not.toContain("turns.jsonl");
            await attest(subject.intent_digest);
            if (guidanceForecast) {
              await execute(sentinelPython, [
                "-c",
                "import sys; from sentinel import Sentinel; Sentinel(sys.argv[1]).set_daily_token_budget('fixture-project',100)",
                join(root, "sentinel.sqlite3"),
              ]);
              const accepted = await relay(first);
              expect(accepted, JSON.stringify(accepted)).toMatchObject({
                response: { status: "accepted", turnId: expect.any(String) },
              });
              const turnId = accepted.response.turnId;
              const steer = {
                name: "steer",
                operationId: "estimated-guidance",
                conversationId: first.conversationId,
                turnId,
                text: "Summarize the pending changes.",
              };
              try {
                const denied = await relay(steer);
                expect(denied, JSON.stringify(denied)).toHaveProperty("error");
                expect(JSON.stringify(denied)).not.toContain("intent_digest");
                const estimate = await pending();
                expect(estimate, JSON.stringify(estimate)).toEqual({
                  requests: [
                    {
                      operationId: steer.operationId,
                      estimateSubject: expect.objectContaining({
                        operation: "conversation.steer",
                        source: "plan",
                        estimate: subject.estimate,
                      }),
                    },
                  ],
                });
                expect(JSON.stringify(estimate)).not.toContain(steer.text);
                const basis = estimate.requests[0].estimateSubject;
                expect(basis.intent_digest).not.toEqual(subject.intent_digest);
                await attest(subject.intent_digest, basis);
                expect(await relay(steer)).toHaveProperty("error");
                expect(await readdir(native)).not.toContain("steering.jsonl");
                await attest(basis.intent_digest, basis);
                const sent = await relay(steer);
                expect(sent, JSON.stringify(sent)).toMatchObject({
                  response: { status: "completed", turnId },
                });
                expect(await pending()).toEqual({ requests: [] });
                expect((await relay(steer)).response).toEqual(sent.response);
              } finally {
                await writeFile(join(root, "release-first-turn"), "");
              }
              await expect
                .poll(
                  async () => {
                    await relay({ name: "project-meter-step" });
                    return totals();
                  },
                  { timeout: 30000, interval: 300 },
                )
                .toMatchObject({
                  used_tokens: 35,
                  input_tokens: 30,
                  output_tokens: 5,
                });
              return;
            }
            if (roundTrip) {
              const move = async (
                payerRevision: number,
                destinationProjectId: string,
                reviewer: string,
              ) => {
                const proposal = await transferPayer("transfer-propose", {
                  destinationProjectId,
                  payerRevision,
                  requestKey: randomUUID(),
                  reason: "Change payer before retrying an estimate.",
                });
                expect(proposal).toMatchObject({
                  state: "pending",
                  payer_revision: payerRevision,
                });
                await review(proposal.approval_id, reviewer);
                const grant = {
                  transferId: proposal.transfer_id,
                  proposalDigest: proposal.proposal_digest,
                };
                const consent = await transferPayer(
                  "transfer-accept",
                  grant,
                  payerRevision === 1 ? { accept: true } : { enroll: true },
                );
                if (payerRevision === 1) {
                  expect(consent).toMatchObject({ state: "pending_review" });
                  await review(consent.approval_id, destinationReviewer);
                } else expect(consent).toMatchObject({ state: "accepted" });
                expect(
                  await transferPayer(
                    "transfer-apply",
                    { ...grant, payerRevision },
                    { enroll: true },
                  ),
                ).toMatchObject({
                  state: "applied",
                  payer_revision: payerRevision + 1,
                });
              };
              if (queueRoundTrip) {
                const start = await relay(first);
                expect(start, JSON.stringify(start)).toMatchObject({
                  response: { status: "accepted", turnId: expect.any(String) },
                });
                const enqueue = {
                  name: "queue",
                  operationId: "queue-before-transfer",
                  mode: "after_turn",
                  autoRelease: true,
                  conversationId: first.conversationId,
                  turnId: start.response.turnId,
                  text: "metered:provider-resume",
                };
                const queued = await relay(enqueue);
                expect(queued, JSON.stringify(queued)).toMatchObject({
                  response: { status: "accepted" },
                });
                await writeFile(join(root, "release-first-turn"), "");
                await expect
                  .poll(
                    async () => {
                      await relay({ name: "project-meter-step" });
                      return totals();
                    },
                    { timeout: 30000, interval: 350 },
                  )
                  .toMatchObject({ used_tokens: 28 });
                const scan = { name: "project-queue-scan" };
                const forecast = async () => {
                  await expect
                    .poll(
                      async () => {
                        await relay(scan);
                        return pending();
                      },
                      { timeout: 35000, interval: 650 },
                    )
                    .toMatchObject({
                      requests: [
                        {
                          operationId: enqueue.operationId,
                          estimateSubject: {
                            operation: "conversation.queue_dispatch",
                            source: "plan",
                          },
                        },
                      ],
                    });
                  return (await pending()).requests[0].estimateSubject;
                };
                const inspect = async () =>
                  (
                    await relay({
                      name: "operation",
                      operationId: enqueue.operationId,
                    })
                  ).response.queueRelease;
                const original = await forecast();
                const waiting = await inspect();
                expect(waiting).not.toHaveProperty("estimateSubject");
                expect(waiting).toMatchObject({
                  state: "waiting",
                  detail: "budget_estimate_unverified",
                });
                await move(1, "destination", sentinel.operator);
                expect(await pending()).toEqual({ requests: [] });
                await move(2, "fixture-project", destinationOperator);
                expect(await pending()).toEqual({ requests: [] });
                expect(await inspect()).not.toHaveProperty("estimateSubject");
                const revised = await forecast();
                expect(await pending()).toEqual({
                  requests: [
                    {
                      operationId: enqueue.operationId,
                      estimateSubject: revised,
                    },
                  ],
                });
                expect(revised.intent_digest).not.toBe(original.intent_digest);
                await attest(revised.intent_digest, revised);
                await expect
                  .poll(
                    async () => {
                      await relay(scan);
                      await relay({ name: "project-meter-step" });
                      return totals();
                    },
                    { timeout: 35000, interval: 650 },
                  )
                  .toMatchObject({ used_tokens: 56 });
                expect(await pending()).toEqual({ requests: [] });
                expect(await totals(destinationOperator)).toMatchObject({
                  used_tokens: 0,
                });
                return;
              }
              await move(1, "destination", sentinel.operator);
              expect(await pending()).toEqual({ requests: [] });
              await move(2, "fixture-project", destinationOperator);
              expect(await pending()).toEqual({ requests: [] });
              expect(await relay(first)).toHaveProperty("error");
              const replacement = await pending();
              const next = replacement.requests[0].estimateSubject;
              expect(next.intent_digest).not.toBe(subject.intent_digest);
              expect(await readdir(native)).not.toContain("turns.jsonl");
              await attest(next.intent_digest);
            }
            await writeFile(join(root, "release-first-turn"), "");
            const accepted = await relay(first);
            expect(accepted, JSON.stringify(accepted)).toMatchObject({
              response: { status: "accepted" },
            });
            expect(await pending()).toEqual({ requests: [] });
            expect((await relay(first)).response).toEqual(accepted.response);
            expect(await totals()).toMatchObject({ used_tokens: 28 });
            return;
          }
          const refused = {
            ...first,
            operationId: "project-reduced-before-dispatch",
          };
          const rejection = await relay(refused, { reduceProjectBudget: true });
          expect(rejection).toMatchObject({
            response: {
              status: "failed",
              error: { code: "turn_budget_changed" },
            },
          });
          await execute(sentinelPython, [
            "-c",
            "import sys; from sentinel import Sentinel; Sentinel(sys.argv[1]).set_daily_token_budget('fixture-project',70)",
            join(root, "sentinel.sqlite3"),
          ]);
          expect((await relay(refused)).response).toEqual(rejection.response);
          expect(await totals()).toMatchObject({ used_tokens: 0 });
          expect(await readdir(native)).not.toContain("turns.jsonl");
        }
        expect(await relay(first, { wrongMeter: true })).toMatchObject({
          error: { code: "policy_unavailable" },
        });
        expect(await readdir(native)).not.toContain("turns.jsonl");
        if (inventory) {
          const stale = await relay(
            { ...first, operationId: "metered-stale-catalog" },
            { changeCatalog: true },
          );
          expect(stale).toMatchObject({
            catalogChangedAtHandoff: true,
            response: {
              status: "failed",
              error: { code: "mcp_inventory_changed" },
            },
          });
          expect(await readdir(native)).not.toContain("turns.jsonl");
          await writeFile(catalog, definition("path"));
        }
        expect(await relay(first, { loseReply: true })).toMatchObject({
          response: { status: "uncertain" },
        });
        const recovered = await relay({
          name: "operation",
          operationId: first.operationId,
        });
        expect(recovered).toMatchObject({
          usageReads: 0,
          response: { status: "accepted", turnId: expect.any(String) },
        });
        expect(await relay(second)).toMatchObject({
          error: { code: "budget_usage_exhausted" },
        });
        expect(await totals()).toMatchObject({ used_tokens: 0 });
        const settleCost = async (
          usage: { native_thread_id: string; native_turn_id: string },
          decisionId: string,
          receiptId: string,
          amount: string,
        ) => {
          const bill = async () => {
            const answer = await fetch(
              `${sentinel.url}/v1/conversation-turn-spend/cost`,
              {
                method: "POST",
                headers: {
                  authorization: `Bearer ${sentinel.meter}`,
                  "content-type": "application/json",
                },
                body: JSON.stringify({
                  schema_version: 1,
                  receipt_id: receiptId,
                  currency: "USD",
                  amount,
                  native_thread_id: usage.native_thread_id,
                  native_turn_id: usage.native_turn_id,
                }),
              },
            );
            expect(answer.status).toBe(200);
            return answer.json();
          };
          const invoice = await bill();
          expect(invoice).toMatchObject({
            decision_id: decisionId,
            amount,
          });
          expect(await bill()).toEqual(invoice);
        };
        if (closing) {
          const turnId = recovered.response.turnId;
          const conversationId = first.conversationId;
          const request = {
            name: "close",
            conversationId,
            operationId: "close-after-turn",
          };
          const busy = { ...request, operationId: "close-while-active" };
          const capabilities = await relay({
            name: "capabilities",
            conversationId,
          });
          expect(capabilities, JSON.stringify(capabilities)).toMatchObject({
            response: {
              project_close_version: 2,
              operations: {
                close_session: { supported: true, thread_unload_version: 1 },
              },
            },
          });
          const refused = await relay(busy, await approve(await relay(busy)));
          expect(refused, JSON.stringify(refused)).toMatchObject({
            response: { status: "failed", error: { code: "busy" } },
          });
          expect(await readdir(native)).not.toContain("unsubscribed.jsonl");
          await writeFile(join(root, "release-first-turn"), "");
          const result = { name: "result", conversationId, turnId };
          await context.expect
            .poll(async () => (await relay(result)).response?.status, {
              timeout: 30000,
              interval: 250,
            })
            .toBe("completed");
          const review = await approve(await relay(request));
          expect(
            await relay(
              { ...request, conversationId: second.conversationId },
              review,
            ),
          ).toMatchObject({
            error: { code: "policy_denied" },
          });
          const hold = join(native, "hold-unload");
          await writeFile(hold, "");
          const lookup = {
            name: "operation",
            operationId: request.operationId,
          };
          try {
            const lost = await relay(request, { ...review, loseReply: true });
            expect(lost, JSON.stringify(lost)).toMatchObject({
              response: { status: "uncertain" },
            });
            const wrong = await relay(lookup, { changeUsage: true });
            expect(wrong, JSON.stringify(wrong)).toMatchObject({
              response: { status: "uncertain" },
              catalogChangedAtHandoff: true,
            });
            const pending = await relay(lookup);
            expect(pending, JSON.stringify(pending)).toMatchObject({
              response: { status: "accepted", conversationId },
            });
            expect(
              await relay({ name: "inspect", conversationId }),
            ).toMatchObject({ response: { closed: false, closing: true } });
            expect(await relay(request)).toMatchObject({
              response: { status: "accepted" },
            });
          } finally {
            await rm(hold, { force: true });
          }
          await context.expect
            .poll(async () => (await relay(lookup)).response?.status, {
              timeout: 30000,
              interval: 350,
            })
            .toBe("completed");
          expect(await relay(request)).toMatchObject({
            response: { status: "completed", conversationId },
          });
          expect(
            await relay({ name: "inspect", conversationId }),
          ).toMatchObject({ response: { closed: true } });
          const final = await relay(result);
          expect(final).toMatchObject({ response: { status: "completed" } });
          const usage = final.response.metered_usage;
          expect(
            (await readFile(join(native, "unsubscribed.jsonl"), "utf8"))
              .trim()
              .split("\n")
              .map((line) => JSON.parse(line)),
          ).toEqual([{ threadId: usage.native_thread_id }]);
          for (let i = 0; i < 2; i++) {
            expect(await relay({ name: "project-meter-restore" })).toEqual({
              settled: true,
            });
            expect(await totals()).toMatchObject({
              used_tokens: 28,
              input_tokens: 23,
              output_tokens: 5,
            });
          }
          await settleCost(
            usage,
            recovered.response.policyDecisionId,
            "closed-turn",
            "0.03",
          );
          expect(
            await relay({ ...second, operationId: "after-close" }),
          ).toMatchObject({ response: { status: "accepted" } });
          return;
        }
        if (steering) {
          const turnId = recovered.response.turnId;
          const steer = {
            name: "steer",
            conversationId: first.conversationId,
            turnId,
            operationId: "project-steer",
            text: "Check the pending result.",
          };
          const capabilities = await relay({
            name: "capabilities",
            conversationId: first.conversationId,
          });
          expect(capabilities, JSON.stringify(capabilities)).toMatchObject({
            response: {
              project_steering_version: 1,
              operations: { steer: { supported: true } },
            },
          });
          const raiseBudget = () =>
            execute(sentinelPython, [
              "-c",
              "import sys; from sentinel import Sentinel; Sentinel(sys.argv[1]).set_daily_token_budget('fixture-project',100)",
              join(root, "sentinel.sqlite3"),
            ]);
          if (toolGuidance) {
            expect(capabilities.response).toMatchObject({
              project_guidance_version: 1,
              queue_modes: { next_tool_completion: { supported: true } },
            });
            const queue = {
              ...steer,
              name: "queue",
              mode: "next_tool_completion",
              operationId: "enqueue-guidance",
            };
            const wrong = await relay({
              ...queue,
              operationId: "wrong-turn",
              turnId: "other",
            });
            expect(wrong, JSON.stringify(wrong)).toMatchObject({
              response: { status: "failed", error: { code: "conflict" } },
            });
            const retained = await relay(queue);
            expect(retained, JSON.stringify(retained)).toMatchObject({
              response: { status: "accepted", queueId: expect.any(String) },
            });
            const release = {
              name: "queue-dispatch",
              conversationId: first.conversationId,
              operationId: "dispatch-guidance",
              queueOperationId: queue.operationId,
            };
            const early = await relay(release);
            expect(early, JSON.stringify(early)).toHaveProperty(
              "error.code",
              "queue_waiting_tools",
            );
            await writeFile(join(root, "complete-first-tool"), "");
            const denied = await relay({
              ...release,
              operationId: "over-budget",
            });
            expect(denied, JSON.stringify(denied)).toHaveProperty(
              "error.code",
              "budget_usage_exhausted",
            );
            expect(await readdir(native)).not.toContain("steering.jsonl");
            await raiseBudget();
            const lost = await relay(release, { loseReply: true });
            expect(lost, JSON.stringify(lost)).toMatchObject({
              response: { status: "uncertain" },
            });
            const delivered = await relay({
              name: "operation",
              operationId: release.operationId,
            });
            expect(delivered, JSON.stringify(delivered)).toMatchObject({
              response: { status: "accepted", turnId },
            });
            expect((await relay(release)).response).toEqual(delivered.response);
          } else {
            const denied = await relay({
              ...steer,
              operationId: "over-budget",
            });
            expect(denied, JSON.stringify(denied)).toMatchObject({
              error: { code: "budget_usage_exhausted" },
            });
            await raiseBudget();
            const wrong = await relay({
              ...steer,
              turnId: "another",
              operationId: "changed-target",
            });
            expect(wrong, JSON.stringify(wrong)).toHaveProperty("error");
            const refused = await relay(
              { ...steer, operationId: "changed-cap" },
              { reduceProjectBudget: true },
            );
            expect(refused, JSON.stringify(refused)).toMatchObject({
              response: {
                status: "failed",
                error: { code: "turn_budget_changed" },
              },
            });
            await raiseBudget();
            // Scan both the active send and the refused supplement regardless of key ordering.
            expect(await relay({ name: "project-meter-step" })).toMatchObject({
              usageReads: 2,
            });
            expect(await readdir(native)).not.toContain("steering.jsonl");
            const lost = await relay(steer, { loseReply: true });
            expect(lost, JSON.stringify(lost)).toMatchObject({
              response: { status: "uncertain" },
            });
            const lookup = {
              name: "operation",
              operationId: steer.operationId,
            };
            expect(await relay(lookup, { changeUsage: true })).toMatchObject({
              catalogChangedAtHandoff: true,
              response: { status: "uncertain" },
            });
            const sent = await relay(lookup);
            expect(sent, JSON.stringify(sent)).toMatchObject({
              response: { status: "completed", turnId },
            });
            expect((await relay(steer)).response).toEqual(sent.response);
            expect(await relay({ ...steer, text: "changed" })).toMatchObject({
              error: { code: "conflict" },
            });
          }
          expect(await relay({ ...steer, operationId: "extra" })).toMatchObject(
            { error: { code: "budget_usage_exhausted" } },
          );
          const records = (
            await readFile(join(native, "steering.jsonl"), "utf8")
          )
            .trim()
            .split("\n");
          expect(records).toHaveLength(1);
          expect(JSON.parse(records[0] ?? "")).toMatchObject({
            input: [{ text: steer.text }],
          });
          await writeFile(join(root, "release-first-turn"), "");
          await expect
            .poll(
              async () => {
                await relay({ name: "project-meter-step" });
                // Both cost holds must remain until billing.
                expect(
                  await relay({ ...second, operationId: "before-invoice" }),
                ).toMatchObject({ error: { code: "budget_usage_exhausted" } });
                return totals();
              },
              { timeout: 30000, interval: 300 },
            )
            .toMatchObject({
              used_tokens: 35,
              input_tokens: 30,
              output_tokens: 5,
            });
          const result = await relay({
            name: "result",
            conversationId: first.conversationId,
            turnId,
          });
          await settleCost(
            result.response.metered_usage,
            recovered.response.policyDecisionId,
            "steered-turn",
            "0.05",
          );
          expect(await relay({ name: "project-meter-restore" })).toEqual({
            settled: true,
          });
          expect(await totals()).toMatchObject({ used_tokens: 35 });
          expect(
            (await readFile(join(native, "turns.jsonl"), "utf8"))
              .trim()
              .split("\n"),
          ).toHaveLength(1);
          expect(
            await relay({ ...second, operationId: "after-invoice" }),
          ).toMatchObject({ response: { status: "accepted" } });
          return;
        }
        if (interrupt) {
          const turnId = recovered.response.turnId;
          expect(
            await relay({
              name: "capabilities",
              conversationId: first.conversationId,
            }),
          ).toMatchObject({
            response: {
              project_interrupt_version: 1,
              operations: { cancel: { supported: true } },
            },
          });
          const stop = {
            name: "interrupt",
            conversationId: first.conversationId,
            turnId,
            operationId: "reviewed-interrupt",
          };
          const review = await approve(await relay(stop));
          expect(
            await relay({ ...stop, turnId: "changed-turn" }, review),
          ).toMatchObject({ error: { code: "policy_denied" } });
          expect(await readdir(native)).not.toContain("interrupts.jsonl");
          await writeFile(join(native, "meter-interrupt"), "");
          const lost = await relay(stop, { ...review, loseReply: true });
          expect(lost, JSON.stringify(lost)).toMatchObject({
            response: { status: "uncertain", turnId },
          });
          const lookup = { name: "operation", operationId: stop.operationId };
          await expect
            .poll(async () => (await relay(lookup)).response, {
              timeout: 30000,
              interval: 300,
            })
            .toMatchObject({ status: "completed", turnId });
          expect(await relay(stop)).toMatchObject({
            response: { status: "completed", turnId },
          });
          const result = await relay({
            name: "result",
            conversationId: first.conversationId,
            turnId,
          });
          expect(result).toMatchObject({ response: { status: "cancelled" } });
          for (let i = 0; i < 2; i++) {
            expect(await relay({ name: "project-meter-restore" })).toEqual({
              settled: true,
            });
            expect(await totals()).toMatchObject({
              used_tokens: 13,
              input_tokens: 11,
              output_tokens: 2,
            });
          }
          expect(
            await relay({ ...second, operationId: "after-interrupt" }),
          ).toMatchObject({ response: { status: "accepted" } });
          expect(
            (await readFile(join(native, "interrupts.jsonl"), "utf8"))
              .trim()
              .split("\n"),
          ).toHaveLength(1);
          expect(
            await relay({ ...stop, turnId: "changed-turn" }),
          ).toMatchObject({ error: { code: "conflict" } });
          return;
        }
        if (checks.includes("missing usage baseline")) {
          await writeFile(join(root, "release-first-turn"), "");
          const restore = { name: "project-meter-restore" };
          expect(await relay(restore)).toEqual({ settled: true });
          expect(await totals()).toMatchObject({ used_tokens: 28 });
          const drift = join(native, "unknown-history-head");
          await writeFile(drift, "");
          const next = {
            ...second,
            operationId: "unverified-history",
            conversationId: first.conversationId,
          };
          const refused = await relay(next);
          expect(refused).toMatchObject({
            response: {
              status: "failed",
              error: { code: "usage_baseline_unavailable" },
            },
          });
          expect(await relay(restore)).toEqual({ settled: true });
          expect(await totals()).toMatchObject({ used_tokens: 28 });
          await rm(drift);
          expect((await relay(next)).response).toEqual(refused.response);
          expect(
            await relay({ ...next, operationId: "retry-verified-history" }),
          ).toMatchObject({
            response: { status: "accepted" },
          });
          expect(await relay(restore)).toEqual({ settled: true });
          expect(await totals()).toMatchObject({ used_tokens: 56 });
          expect(
            (await readFile(join(native, "turns.jsonl"), "utf8"))
              .trim()
              .split("\n"),
          ).toHaveLength(2);
          return;
        }
        if (automatic) {
          const rejected = checks.includes("rejected automatic turns");
          if (rejected)
            await writeFile(
              join(native, "reject-last-continuation"),
              "rateLimitExceeded",
            );
          await writeFile(join(root, "release-first-turn"), "");
          expect(await relay({ name: "project-meter-restore" })).toEqual({
            settled: true,
          });
          expect(await totals()).toMatchObject({ used_tokens: 28 });
          expect(
            await relay(
              { name: "project-meter-restore", continuations: true },
              { changeUsage: true },
            ),
          ).toEqual({ settled: true, usageChanged: true });
          expect(await totals()).toMatchObject({ used_tokens: 28 });
          for (let i = 0; i < 2; i++) {
            expect(
              await relay({
                name: "project-meter-restore",
                continuations: true,
              }),
            ).toEqual({ settled: true });
            expect(await totals()).toMatchObject({
              used_tokens: 84,
              input_tokens: 69,
              output_tokens: 15,
            });
          }
          const refusals = await turnRejections(
            sentinel,
            recovered.response.policyDecisionId,
          );
          if (rejected) {
            expect(refusals).toMatchObject([
              {
                kind: "conversation_external_turn_settled",
                payload: {
                  status: "failed",
                  external_index: 2,
                  provider_rejection: "provider_rate_limited",
                  input_tokens: 23,
                  output_tokens: 5,
                },
              },
            ]);
            await rm(join(native, "quota-rejected"));
          } else expect(refusals).toEqual([]);
          expect(
            await relay({ ...second, operationId: "over-budget" }),
          ).toMatchObject({ error: { code: "budget_usage_exhausted" } });
          expect(
            (await readFile(join(native, "turns.jsonl"), "utf8"))
              .trim()
              .split("\n"),
          ).toHaveLength(1);
          return;
        }
        if (queued) {
          const conversationId = first.conversationId;
          const capabilities = await relay({
            name: "capabilities",
            conversationId,
          });
          expect(capabilities, JSON.stringify(capabilities)).toMatchObject({
            response: {
              operations: {
                queue_update: { supported: true, actions: ["enqueue"] },
              },
            },
          });
          const followup = {
            name: "queue",
            operationId: "project-next",
            ...(autoQueue && { autoRelease: true }),
            mode: "after_turn",
            conversationId,
            turnId: recovered.response.turnId,
            text: guidedQueue
              ? "metered:wait-for-queue"
              : "metered:provider-resume",
          };
          if (autoQueue)
            expect(await relay(followup, { noAuto: true })).toHaveProperty(
              "error.code",
              "configuration",
            );
          const lost = await relay(followup, { loseReply: true });
          expect(lost, JSON.stringify(lost)).toMatchObject({
            response: { status: "uncertain" },
          });
          const retained = await relay({
            name: "operation",
            operationId: followup.operationId,
          });
          expect(retained, JSON.stringify(retained)).toMatchObject({
            response: { status: "accepted", queueId: expect.any(String) },
          });
          const { queueRelease, ...enqueueReceipt } = retained.response;
          expect(Boolean(queueRelease)).toBe(autoQueue);
          expect((await relay(followup)).response).toEqual(enqueueReceipt);
          expect(
            await relay({ ...followup, operationId: "project-overflow" }),
          ).toMatchObject({
            response: { status: "failed", error: { code: "queue_capacity" } },
          });
          const release = {
            name: "queue-dispatch",
            operationId: "project-release",
            conversationId,
            queueOperationId: followup.operationId,
          };
          const checkQueue = { name: "project-queue-scan" };
          expect(await relay(release, { lowerEstimate: true })).toHaveProperty(
            "error.code",
            "turn_budget_unavailable",
          );
          if (autoQueue) {
            expect(
              await relay(checkQueue, { lowerEstimate: true }),
            ).toMatchObject({ checked: 0 });
            expect(
              await relay(checkQueue, { newInstance: true }),
            ).toMatchObject({ checked: 0 });
            expect(await relay(checkQueue, { noAuto: true })).toMatchObject({
              checked: 0,
            });
          } else {
            expect(await relay(checkQueue)).toMatchObject({ checked: 0 });
            expect(await relay(release)).toHaveProperty("error.code", "busy");
          }
          await writeFile(join(root, "release-first-turn"), "");
          await new Promise((resolve) => setTimeout(resolve, 400));
          if (autoQueue) {
            const inspect = async () =>
              (
                await relay({
                  name: "operation",
                  operationId: followup.operationId,
                })
              ).response.queueRelease;
            const withheld = await relay(checkQueue, { changeUsage: true });
            expect(withheld, JSON.stringify(withheld)).toMatchObject({
              checked: 1,
              usageChanged: true,
            });
            const held = await inspect();
            expect(held, JSON.stringify(held)).toMatchObject({
              state: "waiting",
              detail: "budget_usage_exhausted",
            });
            expect(await totals()).toMatchObject({ used_tokens: 0 });
            await new Promise((resolve) =>
              setTimeout(
                resolve,
                Math.max(0, held.nextCheckAt - Date.now() + 40),
              ),
            );
            const submitted = await relay(checkQueue);
            expect(submitted, JSON.stringify(submitted)).toMatchObject({
              checked: 1,
            });
            const done = await inspect();
            expect(done, JSON.stringify(done)).toMatchObject({
              state: "dispatched",
            });
            expect(await relay(checkQueue)).toMatchObject({ checked: 0 });
            await relay({ name: "project-meter-restore" });
            expect(await totals()).toMatchObject({ used_tokens: 56 });
            expect(
              (await readFile(join(native, "turns.jsonl"), "utf8"))
                .trim()
                .split("\n"),
            ).toHaveLength(2);
            return;
          }
          const blocked = await relay(release, { changeUsage: true });
          expect(blocked, JSON.stringify(blocked)).toMatchObject({
            usageChanged: true,
            error: { code: "budget_usage_exhausted" },
          });
          expect(await totals()).toMatchObject({ used_tokens: 0 });
          const submitted = await relay(release, { loseReply: true });
          expect(submitted, JSON.stringify(submitted)).toMatchObject({
            response: { status: "uncertain" },
          });
          const delivered = await relay({
            name: "operation",
            operationId: release.operationId,
          });
          expect(delivered, JSON.stringify(delivered)).toMatchObject({
            response: { status: "accepted", turnId: expect.any(String) },
          });
          if (guidedQueue) {
            const turnId = delivered.response.turnId;
            const steer = {
              name: "steer",
              conversationId,
              turnId,
              operationId: "guide-released-turn",
              text: "Check the queued result.",
            };
            try {
              const rootResult = await relay({
                name: "result",
                conversationId,
                turnId: recovered.response.turnId,
              });
              await settleCost(
                rootResult.response.metered_usage,
                recovered.response.policyDecisionId,
                "first-send",
                "0.01",
              );
              await execute(sentinelPython, [
                "-c",
                "import sys; from sentinel import Sentinel; Sentinel(sys.argv[1]).set_daily_token_budget('fixture-project',120)",
                join(root, "sentinel.sqlite3"),
              ]);
              expect(
                await relay({
                  ...steer,
                  turnId: recovered.response.turnId,
                  operationId: "old-turn",
                }),
              ).toHaveProperty("error");
              const guided = await relay(steer);
              expect(guided, JSON.stringify(guided)).toMatchObject({
                response: { status: "completed", turnId },
              });
              expect((await relay(steer)).response).toEqual(guided.response);
              expect(
                (await readFile(join(native, "steering.jsonl"), "utf8"))
                  .trim()
                  .split("\n"),
              ).toHaveLength(1);
            } finally {
              await writeFile(join(native, "release-turn"), "");
            }
            await expect
              .poll(
                async () => {
                  await relay({ name: "project-meter-step" });
                  return totals();
                },
                { timeout: 30000, interval: 300 },
              )
              .toMatchObject({
                used_tokens: 63,
                input_tokens: 53,
                output_tokens: 10,
              });
            const settled = await relay({
              name: "result",
              conversationId,
              turnId,
            });
            await settleCost(
              settled.response.metered_usage,
              delivered.response.policyDecisionId,
              "guided-release",
              "0.05",
            );
            expect(await relay({ name: "project-meter-restore" })).toEqual({
              settled: true,
            });
            expect(await totals()).toMatchObject({ used_tokens: 63 });
            return;
          }
          const changed = await relay(second, { changeUsage: true });
          expect(changed, JSON.stringify(changed)).toMatchObject({
            usageChanged: true,
            error: { code: "budget_usage_exhausted" },
          });
          expect(await totals()).toMatchObject({ used_tokens: 28 });
          await relay({ name: "project-meter-restore" });
          expect((await relay(release)).response).toEqual(delivered.response);
          expect(await totals()).toMatchObject({ used_tokens: 56 });
          const scan = { name: "project-meter-restore", continuations: true };
          expect(await relay(scan, { changeUsage: true })).toEqual({
            settled: true,
            usageChanged: true,
          });
          expect(await totals()).toMatchObject({ used_tokens: 56 });
          for (let pass = 0; pass < 2; pass++) {
            expect(await relay(scan)).toEqual({ settled: true });
            expect(await totals()).toMatchObject({
              used_tokens: 112,
              input_tokens: 92,
              output_tokens: 20,
            });
          }
          expect(
            (await readFile(join(native, "turns.jsonl"), "utf8"))
              .trim()
              .split("\n"),
          ).toHaveLength(2);
          expect(await relay(second)).toHaveProperty(
            "error.code",
            "budget_usage_exhausted",
          );
          return;
        }
        let finishTransfer: (() => Promise<void>) | undefined;
        if (transfers) {
          const intent = {
            destinationProjectId: "destination",
            payerRevision: 1,
            requestKey: randomUUID(),
            reason: "Fund future project turns separately.",
          };
          const proposal = await transferPayer("transfer-propose", intent);
          expect(proposal).toMatchObject({
            state: "pending",
            payer_revision: 1,
          });
          expect(await transferPayer("transfer-propose", intent)).toEqual(
            proposal,
          );
          const grant = {
            transferId: proposal.transfer_id,
            proposalDigest: proposal.proposal_digest,
          };
          const accept = { accept: true };
          expect(
            await transferPayer(
              "transfer-accept",
              grant,
              accept,
              second.conversationId,
            ),
          ).toHaveProperty("error.code", "conflict");
          expect(
            await transferPayer(
              "transfer-accept",
              { ...grant, proposalDigest: "f".repeat(64) },
              accept,
            ),
          ).toHaveProperty("error.code", "conflict");
          expect(
            await transferPayer("transfer-accept", grant, { enroll: true }),
          ).toHaveProperty("error");
          const incoming = await transferPayer(
            "transfer-accept",
            grant,
            accept,
          );
          expect(incoming).toMatchObject({
            state: "pending_review",
            approval_id: expect.any(String),
          });
          const apply = (dropApply = false) =>
            transferPayer(
              "transfer-apply",
              { ...grant, payerRevision: 1 },
              { enroll: true, dropApply },
            );
          await review(proposal.approval_id);
          expect(await apply()).toHaveProperty("error");
          finishTransfer = async () => {
            expect(await apply()).toHaveProperty("error");
            await review(incoming.approval_id, destinationReviewer);
            expect(await apply(true)).toHaveProperty(
              "error.code",
              "unavailable",
            );
            const moved = {
              ...first,
              operationId: "moved-project",
              text: "metered:third",
            };
            expect(await relay(moved)).toHaveProperty(
              "error.code",
              "turn_payer_unavailable",
            );
            const receipt = await apply();
            expect(receipt).toMatchObject({
              state: "applied",
              payer_revision: 2,
            });
            expect(await apply()).toEqual(receipt);
            expect(await transferPayer("status")).toEqual({
              payer_revision: 2,
              project_id: "destination",
            });
            expect(
              await transferPayer(
                "status",
                undefined,
                {},
                second.conversationId,
              ),
            ).toEqual({ payer_revision: 1 });
            expect(
              await relay(moved, { withoutProjects: true }),
            ).toHaveProperty("error.code", "configuration");
            expect((await relay(first)).response).toEqual(recovered.response);
            expect(await relay(moved)).toHaveProperty(
              "error.code",
              "budget_estimate_currency_mismatch",
            );
            await admin(
              "budget",
              "cost",
              "set",
              "destination",
              "--currency",
              "USD",
              "--amount",
              "0.10",
            );
            await admin(
              "budget",
              "admission",
              "set",
              "destination",
              "cost",
              "enforce",
            );
            const submitted = await relay(moved, { loseReply: true });
            expect(submitted).toMatchObject({
              response: { status: "uncertain" },
            });
            expect(
              await relay({
                name: "operation",
                operationId: moved.operationId,
              }),
            ).toMatchObject({ response: { status: "accepted" } });
            expect(await relay({ name: "project-meter-restore" })).toEqual({
              settled: true,
            });
            expect(await totals()).toMatchObject({ used_tokens: 56 });
            expect(await totals(destinationOperator)).toMatchObject({
              used_tokens: 28,
            });
            expect(
              await relay({ ...moved, operationId: "destination-cap" }),
            ).toHaveProperty("error.code", "budget_usage_exhausted");
          };
        }
        await writeFile(join(root, "release-first-turn"), "");
        await new Promise((resolve) => setTimeout(resolve, 400));
        const mismatch = await relay(second, { changeUsage: true });
        expect(mismatch).toMatchObject({
          usageChanged: true,
          error: { code: "budget_usage_exhausted" },
        });
        expect(await totals()).toMatchObject({ used_tokens: 0 });

        if (!inventory) {
          // Token settlement must keep the projected cost until the meter reports it.
          expect(await relay(second)).toMatchObject({
            error: { code: "budget_usage_exhausted" },
          });
          expect(await totals()).toMatchObject({ used_tokens: 28 });
          const original = await relay({
            name: "result",
            conversationId: first.conversationId,
            turnId: recovered.response.turnId,
          });
          await settleCost(
            original.response.metered_usage,
            recovered.response.policyDecisionId,
            "first-bill",
            "0.03",
          );
        }
        const accepted = await relay(second);
        expect(accepted).toMatchObject({
          response: { status: "accepted", turnId: expect.any(String) },
        });
        expect(await totals()).toMatchObject({
          used_tokens: 28,
          input_tokens: 23,
          output_tokens: 5,
        });
        if (finishTransfer) {
          await finishTransfer();
          const old = await relay({
            name: "result",
            conversationId: first.conversationId,
            turnId: recovered.response.turnId,
          });
          await settleCost(
            old.response.metered_usage,
            recovered.response.policyDecisionId,
            "late-original",
            "0.03",
          );
        }
        const result = await relay({
          name: "result",
          conversationId: second.conversationId,
          turnId: accepted.response.turnId,
        });
        expect(result).toMatchObject({
          response: { final_text: "fixture:metered:second" },
        });
        expect((await relay(first)).response).toEqual(recovered.response);
        expect((await relay(second)).response).toEqual(accepted.response);
        expect(await totals()).toMatchObject({
          used_tokens: 56,
          input_tokens: 46,
          output_tokens: 10,
        });
        await settleCost(
          result.response.metered_usage,
          accepted.response.policyDecisionId,
          "project-bill",
          inventory ? "0.03" : "0.01",
        );
        if (!inventory) {
          const costs = await fetch(`${sentinel.url}/v1/cost-usage`, {
            headers: { authorization: `Bearer ${sentinel.operator}` },
          });
          expect(await costs.json()).toMatchObject({
            spent_amount: "0.04",
            limit_amount: "0.10",
          });
          // The remaining six cents fund exactly one more turn on the same thread.
          const third = {
            ...second,
            operationId: "metered-third",
            text: "metered:third",
          };
          const next = await relay(third);
          expect(next).toMatchObject({
            response: { status: "accepted", turnId: expect.any(String) },
          });
          expect(
            (
              await relay({
                name: "result",
                conversationId: third.conversationId,
                turnId: next.response.turnId,
              })
            ).response,
          ).toMatchObject({ final_text: "fixture:metered:third" });
          expect((await relay(third)).response).toEqual(next.response);
          expect(await totals()).toMatchObject({
            used_tokens: 84,
            input_tokens: 69,
            output_tokens: 15,
          });
        }
        expect(
          await relay({ ...second, operationId: "over-budget" }),
        ).toMatchObject({ error: { code: "budget_usage_exhausted" } });
        expect(
          await relay(
            { ...second, operationId: "downgrade" },
            { disableMeter: true },
          ),
        ).toMatchObject(
          enrolled
            ? { error: { code: "configuration" } }
            : inventory
              ? {
                  error: {
                    code: "policy_denied",
                    message: expect.stringContaining(
                      "budget_turn_meter_required",
                    ),
                  },
                }
              : { error: { code: "policy_denied" } },
        );
        expect(
          (await readFile(join(native, "turns.jsonl"), "utf8"))
            .trim()
            .split("\n"),
        ).toHaveLength(inventory && !transfers ? 2 : 3);
        return;
      }
      await execute(sentinelPython, [
        "-c",
        `
import sys
from sentinel import Sentinel
s = Sentinel(sys.argv[1])
policies = [('conversation.start','conversation-quota'),('conversation.send','conversation-send-model')]
if sys.argv[2].startswith("quota with"):
    policies.append(('conversation.queue_dispatch','conversation-queue-dispatch-quota'))
for operation, key in policies:
    present = dict(field="context.quota_state",op="eq",value="available")
    floor = dict(field="context.quota_allowance.remaining.percent",op="gte",value=25)
    rules = [dict(id="deny-unverified",effect="DENY",reason="Require a verified account.",when={"not":present}),
             dict(id="deny-low",effect="DENY",reason="Reserve the last quarter.",guard=present,when={"not":floor}),
             dict(id="review",effect="REQUIRE_APPROVAL",independent_reviewer=True,reason="Review the exact project.",
                  guard=present,when={"all":[floor,dict(field="context.source",op="eq",value="suite_connect_project"),
                                           dict(field="context.model",op="eq",value="fixture-model")]})]
    if sys.argv[2].endswith("inventory") and operation != "conversation.start":
        rules[-1]["when"]["all"].extend([
            dict(field="context.mcp_inventory_digest",op="exists"),
            dict(field="context.mcp_inventory_tools",op="eq",value=1)])
    current = s.get_policy(key)
    draft = s.save_draft(dict(schema_version=1,id=key,operation=operation,
        scope=dict(type="project",id="fixture-project"),rules=rules),expected_generation=current["draft_generation"])
    s.publish(key,expected_generation=draft["draft_generation"])
`,
        join(root, "sentinel.sqlite3"),
        checks,
      ]);
      const start = {
        name: "start",
        provider: "codex",
        environmentId,
        operationId: "quota-launch",
      };
      const low = join(native, "low-allowance");
      if (quotaQueue) {
        const launch = await approve(
          await relay(start, { refreshQuota: true }),
        );
        const opened = await relay(start, launch);
        expect(opened, JSON.stringify(opened)).toMatchObject({
          response: { status: "completed" },
        });
        const conversationId = opened.response.conversationId;
        const caps = await relay({ name: "capabilities", conversationId });
        expect(caps, JSON.stringify(caps)).toMatchObject({
          response: { project_queue_version: 1 },
        });
        const send = {
          name: "send",
          operationId: "held-turn",
          conversationId,
          text: "metered:first",
        };
        const meterMode = async (mode: "required" | "optional") => {
          const { stdout } = await execute(sentinelPython, [
            "-m",
            "sentinel.cli",
            "--db",
            join(root, "sentinel.sqlite3"),
            "budget",
            "admission",
            "turn-meter",
            "fixture-project",
            mode,
          ]);
          expect(JSON.parse(stdout)).toMatchObject({
            turn_meter_required: mode === "required",
          });
        };
        await meterMode("required");
        expect(
          await relay({ ...send, operationId: "missing-meter" }),
        ).toHaveProperty("error.code", "policy_denied");
        expect(await readdir(native)).not.toContain("turns.jsonl");
        await meterMode("optional");
        const active = await relay(send, await approve(await relay(send)));
        expect(active, JSON.stringify(active)).toMatchObject({
          response: { status: "accepted" },
        });
        const item = {
          name: "queue",
          operationId: "next-turn",
          conversationId,
          turnId: active.response.turnId,
          mode: "after_turn",
          text: "Follow up on this project.",
          ...(autoQueue && { autoRelease: true }),
        };
        const submitted = await relay(item, { loseReply: true });
        expect(submitted, JSON.stringify(submitted)).toMatchObject({
          response: { status: "uncertain" },
        });
        const lookup = { name: "operation", operationId: item.operationId };
        const retained = await relay(lookup);
        expect(retained, JSON.stringify(retained)).toMatchObject({
          response: { status: "accepted", queueId: expect.any(String) },
        });
        expect(await relay({ ...item, operationId: "overflow" })).toMatchObject(
          { response: { status: "failed", error: { code: "queue_capacity" } } },
        );
        const release = {
          name: "queue-dispatch",
          operationId: "deliver",
          conversationId,
          queueOperationId: item.operationId,
        };
        const scan = { name: "project-queue-scan" };
        if (!autoQueue)
          expect(await relay(release)).toHaveProperty("error.code", "busy");
        await writeFile(join(root, "release-first-turn"), "");
        await new Promise((resolve) => setTimeout(resolve, 400));
        const turns = async () =>
          (await readFile(join(native, "turns.jsonl"), "utf8"))
            .trim()
            .split("\n");
        if (autoQueue) {
          expect(await relay(scan, { enableMeter: true })).toMatchObject({
            checked: 0,
          });
          expect(await relay(scan, { noAuto: true })).toMatchObject({
            checked: 0,
          });
          expect(await relay(scan, { newInstance: true })).toMatchObject({
            checked: 0,
          });
          expect(await relay(scan)).toMatchObject({ checked: 1 });
          const status = (await relay(lookup)).response.queueRelease;
          expect(status, JSON.stringify(status)).toMatchObject({
            state: "review",
            approvalId: expect.any(String),
          });
          expect(await turns()).toHaveLength(1);
          await review(status.approvalId);
          await new Promise((resolve) =>
            setTimeout(
              resolve,
              Math.max(0, status.nextCheckAt - Date.now() + 40),
            ),
          );
          expect(await relay(scan)).toMatchObject({ checked: 1 });
          expect((await relay(lookup)).response.queueRelease).toMatchObject({
            state: "dispatched",
          });
          expect(await relay(scan)).toMatchObject({ checked: 0 });
        } else {
          expect(await relay(scan)).toMatchObject({ checked: 0 });
          expect(await relay(release, { enableMeter: true })).toHaveProperty(
            "error.code",
            "turn_budget_unavailable",
          );
          const unmetered = { ...release, operationId: "meter-now-required" };
          const prior = await approve(await relay(unmetered));
          await meterMode("required");
          expect(await relay(unmetered, prior)).toHaveProperty(
            "error.code",
            "policy_denied",
          );
          expect(await turns()).toHaveLength(1);
          await meterMode("optional");
          const changed = { ...release, operationId: "payer-changed" };
          const approval = await approve(await relay(changed));
          const refused = await relay(changed, {
            ...approval,
            changePayer: true,
          });
          expect(refused, JSON.stringify(refused)).toMatchObject({
            response: {
              status: "failed",
              error: { code: "quota_evidence_changed" },
            },
          });
          expect(await turns()).toHaveLength(1);
          await rm(join(native, "changed-payer"));
          await new Promise((resolve) => setTimeout(resolve, 1100));
          // Refresh the worker's cached payer before requesting the final approval.
          const refresh = { ...release, operationId: "refresh-restored-payer" };
          const held = await relay(refresh, {}, "1");
          expect(held).toHaveProperty("error.code", "policy_approval_required");
          const drift = { ...release, operationId: "changed-tools" };
          const stale = await relay(drift, {
            ...(await approve(await relay(drift))),
            changeCatalog: true,
          });
          expect(stale, JSON.stringify(stale)).toMatchObject({
            response: {
              status: "failed",
              error: { code: "mcp_inventory_changed" },
            },
          });
          expect(await turns()).toHaveLength(1);
          await writeFile(catalog, definition("path"));
          const fresh = await approve(await relay(release));
          const lost = await relay(release, { ...fresh, loseReply: true });
          expect(lost, JSON.stringify(lost)).toMatchObject({
            response: { status: "uncertain" },
          });
          const delivered = await relay({
            name: "operation",
            operationId: release.operationId,
          });
          expect(delivered, JSON.stringify(delivered)).toMatchObject({
            response: { status: "accepted", turnId: expect.any(String) },
          });
          expect((await relay(release)).response).toEqual(delivered.response);
        }
        await expect.poll(async () => (await turns()).length).toBe(2);
        return;
      }
      await writeFile(low, "");
      expect(await relay(start, { refreshQuota: true })).toMatchObject({
        error: { code: "policy_denied" },
      });
      await rm(low);
      const launchApproval = await approve(
        await relay(start, { refreshQuota: true }),
      );
      expect(await readdir(native)).not.toContain("creations.jsonl");
      const race = { ...start, operationId: "launch-payer-changed" };
      const changedLaunch = await relay(race, {
        ...(await approve(await relay(race))),
        changePayer: true,
      });
      expect(changedLaunch).toMatchObject({
        response: {
          status: "failed",
          error: { code: "quota_evidence_changed" },
        },
      });
      expect(await readdir(native)).not.toContain("creations.jsonl");
      await rm(join(native, "changed-payer"));
      const launched = await relay(start, launchApproval);
      expect(launched).toMatchObject({
        response: { status: "completed", conversationId: expect.any(String) },
      });
      const send = {
        name: "send",
        conversationId: launched.response.conversationId,
        text: "Check this project.",
        operationId: "reviewed-turn",
      };
      await writeFile(low, "");
      expect(await relay(send)).toMatchObject({
        error: { code: "policy_denied" },
      });
      await rm(low);
      const refresh = async (request: object) => {
        // The worker reuses an observation for the configured freshness window.
        await new Promise((resolve) => setTimeout(resolve, 1100));
        expect(await relay(request, {}, "1")).toMatchObject({
          error: { code: "policy_approval_required" },
        });
      };
      await refresh({ ...send, operationId: "refresh-after-low" });
      const approval = await approve(await relay(send));
      const changed = await relay(send, { ...approval, changePayer: true });
      expect(changed).toMatchObject({
        response: {
          status: "failed",
          error: { code: "quota_evidence_changed" },
        },
      });
      await rm(join(native, "changed-payer"));
      await refresh({ ...send, operationId: "refresh-restored-payer" });
      const fresh = { ...send, operationId: "fresh-turn" };
      const freshApproval = await approve(await relay(fresh));
      if (inventory) {
        await writeFile(catalog, definition("uri"));
        expect(await relay(fresh, freshApproval)).toMatchObject({
          error: {
            code: "policy_denied",
            message: expect.stringContaining("approval_request_mismatch"),
          },
        });
        expect(await readdir(native)).not.toContain("turns.jsonl");
        await writeFile(catalog, definition("path"));
      }
      const accepted = await relay(fresh, freshApproval);
      expect(accepted).toMatchObject({ response: { status: "accepted" } });
      expect((await relay(fresh)).response).toEqual(accepted.response);
      expect(
        (await readFile(join(native, "turns.jsonl"), "utf8"))
          .trim()
          .split("\n"),
      ).toHaveLength(1);
      expect(
        (await readFile(join(native, "creations.jsonl"), "utf8"))
          .trim()
          .split("\n"),
      ).toHaveLength(1);
    } finally {
      await close();
    }
  },
);
