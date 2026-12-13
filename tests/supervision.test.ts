import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { Client } from "@modelcontextprotocol/client";
import { StdioClientTransport } from "@modelcontextprotocol/client/stdio";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { openPrivateDatabase } from "../packages/core/operations/dist/index.js";
import {
  AutomationScheduler,
  AutomationService,
} from "../packages/orchestration/automation/dist/index.js";
import { scheduledSupervision } from "../packages/orchestration/automation-host/dist/targets.js";
import type { ConversationOperation } from "../packages/orchestration/conversation/dist/index.js";
import {
  hash,
  openWorkspaceScope,
} from "../packages/orchestration/conversation/dist/scope.js";
import {
  automationOperations,
  supervisionOperations,
} from "../packages/orchestration/operation-management/dist/domain-sources.js";
import { OperationManagement } from "../packages/orchestration/operation-management/dist/index.js";
import {
  type CarrierObservationOwner,
  type Checkpoint,
  type EvaluationActor,
  type HumanEscalationOwner,
  type ObservationOwners,
  SupervisionError,
  SupervisionService,
  type WorkflowInterventionOwner,
} from "../packages/orchestration/supervision/dist/index.js";

const observed = {
  kind: "conversation_turn",
  conversationId: "target",
  turnId: "initial",
} as const;
const mandate = {
  title: "Review an accepted result",
  instruction: "Check the reported outcome.",
  supervisor: { conversationId: "supervisor" },
  watches: [observed],
  followUpTargets: ["target"],
  limits: { maxActionsPerEvaluation: 1 },
};
type Conversations = ConstructorParameters<
  typeof SupervisionService
>[0]["conversations"];

function receipt(
  operationId: string,
  conversationId: string,
  turnId: string | null,
): ConversationOperation {
  return {
    operationId,
    ownerOperationId: operationId,
    ownerAttemptId: null,
    turnId,
    conversationId,
    status: "accepted",
    kind: "send",
    launch: null,
    parentConversationId: null,
    executionId: null,
    resourceSnapshotRef: null,
    memberOperationIds: null,
    error: null,
  };
}

function owner() {
  const operations = new Map<string, ConversationOperation>();
  const results = new Map<
    string,
    { turn_id: string; status: string; final_text: string }
  >();
  const lost = new Set<string>();
  const turnKey = (conversationId: string, turnId: string) =>
    JSON.stringify([conversationId, turnId]);
  const settle = (
    conversationId: string,
    turnId: string,
    text: string,
    status = "completed",
  ) => {
    results.set(turnKey(conversationId, turnId), {
      turn_id: turnId,
      status,
      final_text: text,
    });
  };
  const conversations: Conversations = {
    inspect: vi.fn(async (conversationId) => {
      if (!["target", "supervisor", "new-supervisor"].includes(conversationId))
        throw new SupervisionError("not_found", "Unknown conversation.");
      return { conversation_id: conversationId };
    }),
    inspectOperation: vi.fn(async (key) => {
      const operation = operations.get(key);
      if (!operation)
        throw new SupervisionError("not_found", "No receipt yet.");
      return operation;
    }),
    result: vi.fn(async (conversationId, turnId) => {
      const result = results.get(turnKey(conversationId, turnId));
      if (!result)
        throw new SupervisionError("not_found", "The turn has no result yet.");
      return result;
    }),
    start: vi.fn<Conversations["start"]>(async ({ operationId }) => ({
      ...receipt(operationId, "new-supervisor", null),
      kind: "start",
      status: "completed",
    })),
    send: vi.fn(async ({ operationId, conversationId }) => {
      const earlier = operations.get(operationId);
      if (earlier) return earlier;
      const operation = receipt(
        operationId,
        conversationId,
        `turn-${operations.size + 1}`,
      );
      operations.set(operationId, operation);
      if (lost.delete(conversationId))
        throw new SupervisionError(
          "connection_lost",
          "Dropped accepted reply.",
        );
      return operation;
    }),
    control: vi.fn<Conversations["control"]>(
      async ({ action, operationId, conversationId }) => ({
        ...receipt(operationId, conversationId, null),
        kind: action,
        status: "completed",
      }),
    ),
  };
  return { conversations, settle, operations, lost };
}

let directory: string;
const open: SupervisionService[] = [];
beforeEach(async () => {
  directory = await mkdtemp(join(tmpdir(), "supervision-"));
});
afterEach(async () => {
  while (open.length) open.pop()?.close();
  await rm(directory, { recursive: true, force: true });
});

function service(
  fixture: ReturnType<typeof owner>,
  scope = "suite:project",
  observationOwners?: ObservationOwners,
  now?: () => number,
) {
  const service = new SupervisionService({
    directory,
    scope,
    conversations: fixture.conversations,
    observationOwners,
    now,
  });
  open.push(service);
  return service;
}

function restart(
  current: SupervisionService,
  fixture: ReturnType<typeof owner>,
  now?: () => number,
) {
  open.splice(open.indexOf(current), 1);
  current.close();
  return service(fixture, undefined, undefined, now);
}

it("admits an idempotent scheduled monitor wake and rejects stale revisions", async () => {
  const fixture = owner();
  const supervision = service(fixture);
  const { monitor } = await supervision.create({
    key: "scheduled-monitor",
    mandate: { ...mandate, watches: [], evaluateOnCreate: false },
  });
  const scheduler = new AutomationService({
    directory,
    scope: "automation:supervision",
    now: () => 100,
    targets: {
      supervision: scheduledSupervision(supervision, "fixture:monitor"),
    },
  });
  const operations = new OperationManagement({
    directory,
    scope: "activity:supervision",
    sources: [
      supervisionOperations(supervision),
      ...automationOperations(scheduler),
    ],
  });
  try {
    const target = {
      kind: "supervision",
      reference: monitor.id,
      input: { expectedRevision: monitor.revision },
    };
    const { id } = scheduler.create({ key: "wake", timing: { at: 0 }, target });
    await scheduler.tick();
    const occurrence = scheduler.inspect(id)?.occurrences[0];
    expect(occurrence).toMatchObject({
      state: "admitted",
      receipt: { monitorId: monitor.id, revision: monitor.revision },
    });
    expect(occurrence?.receipt).toMatchObject({
      operationId: `automation:${occurrence?.id}`,
    });
    await supervision.tick();
    expect(fixture.conversations.send).toHaveBeenCalledTimes(1);

    const stale = scheduler.create({
      key: "stale-wake",
      timing: { at: 0 },
      target: {
        ...target,
        input: { expectedRevision: monitor.revision + 1 },
      },
    });
    const missing = scheduler.create({
      key: "absent-monitor",
      timing: { at: 0 },
      target: { ...target, reference: "fcd94edd-5319-4c2d-a9cb-1f29218f8dcb" },
    });
    await scheduler.tick();
    expect(scheduler.inspect(stale.id)?.occurrences).toMatchObject([
      { state: "failed", detail: "revision_conflict" },
    ]);
    expect(scheduler.inspect(missing.id)?.occurrences).toMatchObject([
      { state: "failed", detail: "not_found" },
    ]);
    expect(await scheduler.tick()).toBe(0);
    expect(
      supervision
        .activity(monitor.id)
        .items.filter(({ kind }) => kind === "scheduled_wakeup"),
    ).toHaveLength(1);
    const monitorView = operations.list({ kind: "supervision" }).operations[0];
    const scheduleView = operations
      .list({ kind: "schedule" })
      .operations.find((view) => view.externalId === id);
    if (!monitorView || !scheduleView)
      throw new Error("Expected the monitor and schedule.");
    supervision.revise(monitor.id, {
      expectedRevision: monitor.revision,
      direction: "Check the updated outcome.",
    });
    const staleControl = await operations.cancel({
      id: monitorView.id,
      key: "stale-control",
      expectedRevision: monitorView.revision,
    });
    expect(staleControl).toMatchObject({
      receipt: { state: "rejected", code: "revision_conflict" },
      operation: { ownerRevision: monitor.revision + 1, settled: false },
    });
    expect(
      await operations.cancel({
        id: monitorView.id,
        key: "cancel-monitor",
        expectedRevision: staleControl.operation.revision,
      }),
    ).toMatchObject({
      receipt: { state: "acknowledged" },
      operation: { phase: "cancelled" },
    });
    expect(
      await operations.cancel({
        id: scheduleView.id,
        key: "cancel-schedule",
        expectedRevision: scheduleView.revision,
      }),
    ).toMatchObject({
      receipt: { state: "acknowledged" },
      operation: { phase: "cancelled" },
    });
  } finally {
    operations.close();
    scheduler.close();
  }
});

it("binds evaluation MCP actions to an exact trusted turn and revokes them with the monitor", async () => {
  const fixture = owner();
  const { scope } = await openWorkspaceScope(directory);
  const monitors = service(fixture, `supervision:${hash(scope)}`);
  const { monitor } = await monitors.create({
    key: "evaluation-mcp",
    mandate: { ...mandate, watches: [] },
  });
  await monitors.tick();
  const evaluation = monitors.inspect(monitor.id).evaluation;
  if (!evaluation?.conversationId || !evaluation.turnId)
    throw new Error("Expected an active fixture evaluation.");
  const stamp = JSON.parse(evaluation.prompt.split("\n", 2)[1] ?? "{}");
  const descriptor = join(directory, "connection.json");
  await writeFile(
    descriptor,
    JSON.stringify({
      protocol: "orchestration-mcp/host-1",
      socket: join(directory, "orchestration.sock"),
      token: "offline-fixture",
    }),
    { mode: 0o600 },
  );
  const sessions: Client[] = [];
  const connect = async (group: string, context?: object) => {
    const client = new Client({
      name: "supervision-mcp-fixture",
      version: "1.0.0",
    });
    sessions.push(client);
    await client.connect(
      new StdioClientTransport({
        command: process.execPath,
        args: [
          fileURLToPath(
            new URL("../packages/mcps/dist/orchestration.js", import.meta.url),
          ),
        ],
        env: {
          CONDUCTOR_MCP_GROUPS: group,
          CONDUCTOR_STATE_DIR: directory,
          CONDUCTOR_WORKSPACE: directory,
          CONDUCTOR_MANAGER_DESCRIPTOR: descriptor,
          ...(context && {
            CONDUCTOR_MCP_EVALUATION_CONTEXT: JSON.stringify(context),
          }),
        },
      }),
    );
    return client;
  };
  const context = {
    monitorId: monitor.id,
    conversationId: evaluation.conversationId,
    turnId: evaluation.turnId,
    authority: stamp.authority,
  };
  const checkpoint = {
    name: "checkpoint_supervision_evaluation",
    arguments: {
      state: "needs_input",
      progress: "Retain this progress.",
      memory: "",
    },
  };
  try {
    const operator = await connect("supervision");
    const detail = await operator.callTool({
      name: "inspect_supervision_monitor",
      arguments: { monitorId: monitor.id },
    });
    if (process.platform === "win32") {
      expect(detail).toMatchObject({
        isError: true,
        structuredContent: { code: "unsupported_platform" },
      });
      return;
    }
    expect(detail.structuredContent?.evaluation).toMatchObject({
      id: evaluation.id,
      turnId: evaluation.turnId,
    });
    expect(JSON.stringify(detail)).not.toContain(stamp.authority);
    await expect(operator.callTool(checkpoint)).rejects.toMatchObject({
      code: -32602,
    });

    const forged = await connect("evaluation", {
      ...context,
      turnId: "other-turn",
    });
    expect(await forged.callTool(checkpoint)).toMatchObject({
      isError: true,
      structuredContent: { code: "evaluation_revoked" },
    });
    expect(monitors.inspect(monitor.id).evaluation?.checkpoint).toBeNull();

    const evaluator = await connect("evaluation", context);
    expect(
      (await evaluator.listTools()).tools.map(({ name }) => name),
    ).not.toContain("revise_supervision_monitor");
    expect(await evaluator.callTool(checkpoint)).toMatchObject({
      structuredContent: {
        state: "needs_input",
        progress: "Retain this progress.",
      },
    });
    expect(
      await operator.callTool({
        name: "pause_supervision_monitor",
        arguments: { key: "pause-mcp", monitorId: monitor.id },
      }),
    ).toMatchObject({
      structuredContent: { replayed: false },
    });
    expect(await evaluator.callTool(checkpoint)).toMatchObject({
      isError: true,
      structuredContent: { code: "evaluation_revoked" },
    });
  } finally {
    for (const client of sessions.reverse()) await client.close();
  }
});

function actorOf(
  service: SupervisionService,
  monitorId: string,
): EvaluationActor {
  const evaluation = service.inspect(monitorId).evaluation;
  if (!evaluation?.conversationId || !evaluation.turnId)
    throw new Error("Expected an accepted supervisor turn");
  return {
    monitorId,
    evaluationId: evaluation.id,
    conversationId: evaluation.conversationId,
    turnId: evaluation.turnId,
  };
}

function observation(service: SupervisionService, monitorId: string) {
  const event = service
    .activity(monitorId)
    .items.find((entry) => entry.kind === "observed");
  const id = event?.data.evidenceId;
  if (typeof id !== "string") throw new Error("Expected observed evidence");
  return id;
}

it("pages older activity within one monitor while new activity is appended", async () => {
  const fixture = owner();
  const supervisor = service(fixture);
  const outside = service(fixture, "suite:another");
  const { monitor } = await supervisor.create({ key: "paged", mandate });
  const { monitor: other } = await outside.create({ key: "other", mandate });
  for (let index = 0; index < 27; index++) {
    supervisor.pause(monitor.id);
    outside.pause(other.id);
    supervisor.resume(monitor.id);
    outside.resume(other.id);
  }
  const all = supervisor.activity(monitor.id, { limit: 100 }).items;
  const detail = supervisor.details(monitor.id);
  expect(detail.activity).toEqual(all.slice(-50));
  const before = detail.nextActivityBefore;
  if (before === null) throw new Error("Expected older activity");
  supervisor.pause(monitor.id);
  const older = supervisor.recentActivity(monitor.id, { before, limit: 3 });
  expect(older.items).toEqual(all.slice(2, 5));
  if (older.nextBefore === null) throw new Error("Expected another page");
  const earliest = supervisor.recentActivity(monitor.id, {
    before: older.nextBefore,
    limit: 3,
  });
  expect(earliest.nextBefore).toBeNull();
  expect([...earliest.items, ...older.items, ...detail.activity]).toEqual(all);
  expect(() => outside.recentActivity(monitor.id, { before })).toThrow(
    expect.objectContaining({ code: "not_found" }),
  );
});

it("recovers a queued follow-up and observes only its delivered turn", async () => {
  const fixture = owner();
  let status: "queued" | "failed" = "queued";
  fixture.conversations.delivery = vi.fn(async (_conversationId, queueId) => ({
    schema: "conversation-manager/queued-delivery-1",
    item: {
      queue_id: queueId,
      target_turn_id: "original-turn",
      mode: "after_turn",
      status,
    },
    outcome: status === "queued" ? "not_dispatched" : "accepted",
    receipt:
      status === "failed"
        ? { status: "accepted", result: { turn_id: "delivered-turn" } }
        : null,
  }));
  const control = vi.mocked(fixture.conversations.control);
  control.mockImplementationOnce(async ({ operationId, conversationId }) => {
    fixture.operations.set(operationId, {
      ...receipt(operationId, conversationId, null),
      kind: "queue",
      queueId: "accepted-queue",
    });
    throw new SupervisionError(
      "connection_lost",
      "The queue admission reply was lost.",
    );
  });
  let monitorService = service(fixture);
  const { monitor } = await monitorService.create({
    key: "queue-recovery",
    mandate: { ...mandate, evaluateOnCreate: true, watches: [] },
  });
  await monitorService.tick();
  const actor = actorOf(monitorService, monitor.id);
  await expect(
    monitorService.queueFollowUp(actor, {
      kind: "queue",
      key: "queued-follow-up",
      conversationId: "target",
      turnId: "original-turn",
      mode: "after_turn",
      text: "Please send the completed review.",
    }),
  ).rejects.toMatchObject({ code: "connection_lost" });
  monitorService = restart(monitorService, fixture);
  fixture.settle("target", "original-turn", "The original turn finished.");
  await monitorService.tick();
  expect(control).toHaveBeenCalledTimes(1);
  expect(monitorService.inspect(monitor.id).watches[0]?.target).toMatchObject({
    kind: "conversation_queue",
    queueId: "accepted-queue",
  });
  monitorService.checkpoint(actor, {
    state: "waiting",
    progress: "Queued.",
    memory: "Waiting for the exact follow-up.",
  });
  fixture.settle("supervisor", actor.turnId, "Waiting.");
  await monitorService.tick();
  expect(monitorService.inspect(monitor.id).monitor.state).toBe("waiting");
  status = "failed";
  await monitorService.tick();
  expect(monitorService.inspect(monitor.id).evaluation).toBeNull();
  fixture.settle("target", "delivered-turn", "The follow-up result.");
  await monitorService.tick();
  expect(
    monitorService.evidence(monitor.id, observation(monitorService, monitor.id))
      .data,
  ).toMatchObject({
    result: { turn_id: "delivered-turn", final_text: "The follow-up result." },
  });
  expect(monitorService.inspect(monitor.id).monitor.evaluations).toBe(2);
});

it("recovers late owner evidence from a settled evaluation without dispatching", async () => {
  const fixture = owner();
  const supervisor = service(fixture);
  const { monitor } = await supervisor.create({
    key: "late-action-owner",
    mandate: { ...mandate, evaluateOnCreate: true, watches: [] },
  });
  await supervisor.tick();
  const actor = actorOf(supervisor, monitor.id);
  fixture.lost.add("target");
  await expect(
    supervisor.followUp(actor, {
      key: "late-owner-follow-up",
      conversationId: "target",
      text: "Check the retained result.",
    }),
  ).rejects.toMatchObject({ code: "connection_lost" });
  const action = supervisor.details(monitor.id).actions[0];
  if (!action) throw new Error("Expected the retained follow-up");
  vi.mocked(fixture.conversations.inspectOperation).mockRejectedValueOnce(
    new SupervisionError("host_unavailable", "The owner is offline."),
  );
  supervisor.checkpoint(actor, {
    state: "needs_input",
    progress: "Owner unavailable.",
    memory: "Awaiting admission.",
  });
  fixture.settle(actor.conversationId, actor.turnId, "Waiting.");
  await supervisor.tick();
  expect(supervisor.inspect(monitor.id).monitor.state).toBe("needs_input");
  expect(supervisor.action(monitor.id, action.id).receipt).toBeNull();
  const resumed = restart(supervisor, fixture);
  expect(await resumed.inspectAction(monitor.id, action.id)).toMatchObject({
    receipt: { operationId: action.id, status: "accepted" },
  });
  expect(fixture.conversations.send).toHaveBeenCalledTimes(2);
  expect(resumed.inspect(monitor.id).watches[0]?.target.kind).toBe(
    "conversation_turn",
  );
});

it("retries a settled action in the background and applies the original checkpoint", async () => {
  const fixture = owner();
  let now = 10_000;
  const options = {
    directory,
    scope: "suite:project",
    conversations: fixture.conversations,
    now: () => now,
  };
  const first = new SupervisionService(options);
  open.push(first);
  const { monitor } = await first.create({
    key: "background-receipt",
    mandate: { ...mandate, evaluateOnCreate: true, watches: [] },
  });
  await first.tick();
  const actor = actorOf(first, monitor.id);
  fixture.lost.add("target");
  await expect(
    first.followUp(actor, {
      key: "same-follow-up",
      conversationId: "target",
      text: "Please review the data.",
    }),
  ).rejects.toMatchObject({ code: "connection_lost" });
  const action = first.details(monitor.id).actions[0];
  if (!action) throw new Error("Expected the retained action");
  const lookup = vi.mocked(fixture.conversations.inspectOperation);
  const passiveRead = lookup.getMockImplementation();
  if (!passiveRead) throw new Error("Expected the fixture's operation lookup");
  let ownerAvailable = false;
  lookup.mockImplementation(async (operationId) => {
    if (operationId === action.id && !ownerAvailable)
      throw new SupervisionError(
        "host_unavailable",
        "The owner is unavailable.",
      );
    return passiveRead(operationId);
  });
  first.checkpoint(actor, {
    state: "waiting",
    progress: "The review was requested.",
    memory: "Wait for its exact result.",
  });
  fixture.settle(actor.conversationId, actor.turnId, "Checkpoint staged.");
  await first.tick();
  expect(first.inspect(monitor.id).monitor).toMatchObject({
    state: "needs_input",
    error: "A supervisor action has an unconfirmed outcome.",
  });
  expect(first.updates(0)).toMatchObject({
    active: false,
    nextReceiptCheck: now,
  });
  await first.tick();
  const nextCheck = first.updates(0).nextReceiptCheck;
  expect(nextCheck).toBeGreaterThan(now);
  if (nextCheck === null) throw new Error("Expected a deferred receipt check");
  open.pop()?.close();
  ownerAvailable = true;
  const reopened = new SupervisionService(options);
  const peer = new SupervisionService(options);
  open.push(reopened, peer);
  lookup.mockClear();
  await reopened.tick();
  expect(lookup).not.toHaveBeenCalled();
  now = nextCheck;
  await Promise.all([reopened.tick(), peer.tick()]);
  expect(lookup.mock.calls.filter(([key]) => key === action.id)).toHaveLength(
    1,
  );
  expect(fixture.conversations.send).toHaveBeenCalledTimes(2);
  expect(reopened.action(monitor.id, action.id).receipt).toMatchObject({
    status: "accepted",
  });
  expect(reopened.inspect(monitor.id).monitor).toMatchObject({
    state: "waiting",
    error: null,
    progress: "The review was requested.",
    memory: "Wait for its exact result.",
    evaluations: 1,
  });
  expect(reopened.updates(0)).toMatchObject({
    active: true,
    nextReceiptCheck: null,
  });
  const followup = fixture.operations.get(action.id);
  if (!followup?.turnId) throw new Error("Expected the accepted target turn");
  fixture.settle("target", followup.turnId, "Review completed.");
  await reopened.tick();
  expect(reopened.inspect(monitor.id).monitor.evaluations).toBe(2);
  expect(
    reopened.evidence(monitor.id, observation(reopened, monitor.id)).data,
  ).toMatchObject({
    turn_id: followup.turnId,
    final_text: "Review completed.",
  });
});

it.each(["cancelled", "paused"] as const)(
  "recovers a receipt for a %s monitor from version 5 without restoring a checkpoint",
  async (state) => {
    const fixture = owner();
    const supervisor = service(fixture);
    const { monitor } = await supervisor.create({
      key: "stopped-action-owner",
      mandate: { ...mandate, evaluateOnCreate: true, watches: [] },
    });
    await supervisor.tick();
    const actor = actorOf(supervisor, monitor.id);
    fixture.lost.add("target");
    await expect(
      supervisor.followUp(actor, {
        key: "stopped-follow-up",
        conversationId: "target",
        text: "Keep the independently accepted work.",
      }),
    ).rejects.toMatchObject({ code: "connection_lost" });
    const action = supervisor.details(monitor.id).actions[0];
    if (!action) throw new Error("Expected a retained action");
    supervisor.checkpoint(actor, {
      state: "waiting",
      progress: "Waiting.",
      memory: "Original checkpoint.",
    });
    const lookup = vi.mocked(fixture.conversations.inspectOperation);
    const inspect = lookup.getMockImplementation();
    if (!inspect) throw new Error("Expected the fixture operation route");
    lookup.mockImplementation(async (id) => {
      if (id === action.id)
        throw new SupervisionError(
          "host_unavailable",
          "The action lookup is offline.",
        );
      return inspect(id);
    });
    supervisor[state === "cancelled" ? "cancel" : "pause"](monitor.id);
    fixture.settle(
      actor.conversationId,
      actor.turnId,
      "The revoked turn ended.",
    );
    await supervisor.tick();
    expect(supervisor.action(monitor.id, action.id).receipt).toBeNull();
    lookup.mockImplementation(inspect);
    open.pop()?.close();
    const db = openPrivateDatabase(directory, "supervision.sqlite3");
    db.exec(
      "DROP TABLE action_receipt_checks; ALTER TABLE watches DROP COLUMN error; PRAGMA user_version = 5;",
    );
    db.close();
    const reopened = service(fixture);
    expect(reopened.updates(0)).toMatchObject({
      active: false,
      nextReceiptCheck: 0,
    });
    await reopened.tick();
    expect(reopened.action(monitor.id, action.id).receipt).toMatchObject({
      status: "accepted",
    });
    const retained = reopened.inspect(monitor.id);
    expect(retained.monitor).toMatchObject({
      state,
      evaluations: 1,
      memory: "",
    });
    expect(retained.watches).toHaveLength(state === "paused" ? 1 : 0);
    expect(reopened.updates(0)).toMatchObject({
      active: false,
      nextReceiptCheck: null,
    });
    expect(fixture.conversations.send).toHaveBeenCalledTimes(2);
  },
);

it("advances passive inbox cursors with evidence and rejects a replaced dataset", async () => {
  const fixture = owner();
  let instance = "carrier-dataset";
  const messages = [{ id: 4, sender: "worker", content: "A previous report" }];
  const observations = vi.fn<CarrierObservationOwner["observations"]>(
    async ({ after, tail }) => {
      const selected = tail ? [] : messages.filter(({ id }) => id > after);
      return {
        instance,
        messages: selected,
        cursor: tail
          ? (messages.at(-1)?.id ?? 0)
          : (selected.at(-1)?.id ?? after),
      };
    },
  );
  const owners = { carrier: { observations } };
  const first = service(fixture, "suite:project", owners);
  const second = service(fixture, "suite:project", owners);
  const { monitor } = await first.create({
    key: "carrier-inbox",
    mandate: {
      ...mandate,
      watches: [{ kind: "carrier_inbox", mailbox: "user" }],
    },
  });
  await first.tick();
  expect(first.inspect(monitor.id).evaluation).toBeNull();
  messages.push({ id: 8, sender: "worker", content: "A new report" });
  await Promise.all([first.tick(), second.tick()]);
  const observed = () =>
    first.activity(monitor.id).items.filter(({ kind }) => kind === "observed");
  expect(observed()).toHaveLength(1);
  expect(
    first.evidence(monitor.id, observation(first, monitor.id)).data,
  ).toMatchObject({
    instance,
    message: { id: 8, content: "A new report" },
  });
  expect(observations).toHaveBeenCalledWith({
    mailbox: "user",
    after: 4,
    instance,
  });
  expect(first.inspect(monitor.id).watches[0]).toMatchObject({
    active: true,
    cursor: { position: 8 },
  });
  instance = "replacement-dataset";
  messages.push({ id: 9, sender: "worker", content: "A different inbox" });
  await second.tick();
  expect(observed()).toHaveLength(1);
  expect(first.activity(monitor.id).items).toContainEqual(
    expect.objectContaining({
      kind: "owner_unavailable",
      data: { code: "stale_reference", watchId: expect.any(String) },
    }),
  );
  expect(first.inspect(monitor.id).watches[0]).toMatchObject({
    error: "stale_reference",
    cursor: { dataset: "carrier-dataset", position: 8 },
  });
});

it("dispatches another monitor while an exact observation is blocked", async () => {
  const fixture = owner();
  const runtime = service(fixture);
  const result = vi.mocked(fixture.conversations.result);
  const read = result.getMockImplementation();
  if (!read) throw new Error("Expected the fixture result route");
  const blocked = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  result.mockImplementation(async (conversationId, turnId) => {
    if (
      conversationId === observed.conversationId &&
      turnId === observed.turnId
    ) {
      blocked.resolve();
      await release.promise;
    }
    return read(conversationId, turnId);
  });
  await runtime.create({ key: "blocked-observer", mandate });
  const { monitor } = await runtime.create({
    key: "independent-observer",
    mandate: {
      ...mandate,
      watches: [],
      supervisor: { conversationId: "new-supervisor" },
    },
  });
  const tick = runtime.tick();
  try {
    await blocked.promise;
    await expect
      .poll(() => runtime.inspect(monitor.id).evaluation)
      .toMatchObject({
        phase: "active",
        conversationId: "new-supervisor",
        turnId: expect.any(String),
      });
  } finally {
    release.resolve();
    await tick;
  }
});

it("recovers a failed history watch at its saved cursor without losing or replaying wakeups", async () => {
  const fixture = owner();
  const dataset = "target-history";
  let online = true;
  let head = 5;
  const entries: { history_cursor: number; turn_id: string }[] = [];
  fixture.conversations.history = vi.fn(async (_conversation, cursor) => {
    if (!online)
      throw new SupervisionError("connection_lost", "History is offline.");
    const pending = entries.filter((entry) => entry.history_cursor > cursor);
    const page = pending.slice(0, 1);
    const hasMore = pending.length > page.length;
    return {
      schema: "conversation-manager/history-1",
      history_id: dataset,
      head_cursor: head,
      cursor: hasMore ? page[0]?.history_cursor : Math.max(cursor, head),
      has_more: hasMore,
      entries: page.map((entry) => ({
        ...entry,
        kind: "turn.completed",
        payload: { status: "completed" },
      })),
    };
  });
  const history = {
    kind: "conversation_history",
    conversationId: "target",
  } as const;
  let supervisor = service(fixture);
  const { monitor } = await supervisor.create({
    key: "history-watch",
    mandate: { ...mandate, watches: [history, observed] },
  });
  const historyWatch = () =>
    supervisor
      .inspect(monitor.id)
      .watches.find(({ target }) => target.kind === "conversation_history");
  const events = (kind: string) =>
    supervisor
      .activity(monitor.id)
      .items.filter((entry) => entry.kind === kind);
  const initial = historyWatch();
  if (!initial) throw new Error("Expected the bound history watch");
  expect(initial.cursor).toEqual({ dataset, position: 5 });

  online = false;
  fixture.settle("target", "initial", "Exact turn still available.");
  await supervisor.tick();
  const first = actorOf(supervisor, monitor.id);
  expect(historyWatch()).toMatchObject({
    error: "connection_lost",
    cursor: initial.cursor,
  });
  expect(supervisor.recent().monitors[0]?.error).toContain("connection_lost");
  expect(events("owner_unavailable").map(({ data }) => data)).toEqual([
    { watchId: initial.id, code: "connection_lost" },
  ]);
  supervisor.checkpoint(first, {
    state: "waiting",
    progress: "Listening for results.",
    memory: "",
  });
  fixture.settle(first.conversationId, first.turnId, "Checkpoint recorded.");
  await supervisor.tick();

  supervisor = restart(supervisor, fixture);
  expect(supervisor.inspect(monitor.id).monitor).toMatchObject({
    state: "waiting",
    progress: "Listening for results.",
    error: expect.stringContaining("connection_lost"),
  });
  expect(historyWatch()).toMatchObject({
    id: initial.id,
    error: "connection_lost",
    cursor: initial.cursor,
  });
  expect(events("owner_unavailable")).toHaveLength(1);

  online = true;
  await supervisor.tick();
  expect(historyWatch()).toMatchObject({
    error: null,
    cursor: initial.cursor,
  });
  expect(supervisor.inspect(monitor.id).monitor.error).toBeNull();
  expect(supervisor.recent().monitors[0]?.error).toBeNull();
  expect(events("watch_recovered").map(({ data }) => data)).toEqual([
    { watchId: initial.id },
  ]);
  expect(events("observed")).toHaveLength(1);
  expect(supervisor.inspect(monitor.id).evaluation).toBeNull();

  head = 9;
  await supervisor.tick();
  expect(historyWatch()?.cursor).toEqual({ dataset, position: 9 });
  fixture.settle(
    "target",
    "after-gap",
    "Result retained after the cursor gap.",
  );
  entries.push(
    { history_cursor: 12, turn_id: "after-gap" },
    { history_cursor: 16, turn_id: "after-gap" },
  );
  head = 20;
  await supervisor.tick();
  const second = actorOf(supervisor, monitor.id);
  expect(second.evaluationId).not.toBe(first.evaluationId);
  supervisor = restart(supervisor, fixture);
  await supervisor.tick();
  expect(historyWatch()).toMatchObject({ cursor: { dataset, position: 20 } });
  expect(actorOf(supervisor, monitor.id)).toEqual(second);
  const evidence = events("observed");
  expect(evidence).toHaveLength(2);
  expect(
    supervisor.evidence(monitor.id, String(evidence[1]?.data.evidenceId)).data,
  ).toMatchObject({
    turnId: "after-gap",
    historyCursor: 12,
    result: { final_text: "Result retained after the cursor gap." },
  });

  fixture.settle(second.conversationId, second.turnId, "No checkpoint.");
  await supervisor.tick();
  online = false;
  await supervisor.tick();
  expect(historyWatch()?.error).toBe("connection_lost");
  expect(supervisor.inspect(monitor.id).monitor).toMatchObject({
    state: "needs_input",
    error: expect.stringContaining("without a checkpoint"),
  });
});

it("admits an inbox watch that includes existing history against a scanned prefix", async () => {
  const fixture = owner();
  const observations = vi.fn<CarrierObservationOwner["observations"]>(
    async ({ after, tail }) => {
      if (tail)
        throw new SupervisionError(
          "history_catching_up",
          "The mailbox tail is not known.",
        );
      return {
        instance: "catching-up-inbox",
        messages:
          after < 2
            ? [
                {
                  id: 2,
                  sender: "worker",
                  content: "Previously retained evidence.",
                },
              ]
            : [],
        cursor: Math.max(after, 2),
      };
    },
  );
  const supervisor = service(fixture, "suite:project", {
    carrier: { observations },
  });
  const { monitor } = await supervisor.create({
    key: "carrier-existing-history",
    mandate: {
      ...mandate,
      watches: [
        { kind: "carrier_inbox", mailbox: "user", includeExisting: true },
      ],
    },
  });
  expect(supervisor.inspect(monitor.id).watches[0]?.cursor).toEqual({
    dataset: "catching-up-inbox",
    position: 0,
  });
  await supervisor.tick();
  expect(
    supervisor.evidence(monitor.id, observation(supervisor, monitor.id)).data,
  ).toMatchObject({
    message: { id: 2, content: "Previously retained evidence." },
  });
  expect(observations).toHaveBeenLastCalledWith({
    mailbox: "user",
    after: 0,
    instance: "catching-up-inbox",
  });
});

it("delivers one overdue timer after a pause and keeps recurring deadlines in automation", async () => {
  const fixture = owner();
  let now = 1_000;
  const options = {
    directory,
    scope: "suite:project",
    conversations: fixture.conversations,
    now: () => now,
  };
  const first = new SupervisionService(options);
  open.push(first);
  const { monitor, watches } = await first.create({
    key: "recurring-timer",
    mandate: {
      ...mandate,
      watches: [{ kind: "timer", at: 30_000, intervalSeconds: 30 }],
    },
  });
  const scheduleId = watches[0]?.scheduleId;
  if (!scheduleId)
    throw new Error("The timer should have a scheduler identity");
  first.pause(monitor.id);
  now = 185_000;
  await first.tick();
  expect(first.inspect(monitor.id).evaluation).toBeNull();
  expect(
    first.activity(monitor.id).items.filter(({ kind }) => kind === "observed"),
  ).toHaveLength(0);
  first.resume(monitor.id);
  const second = new SupervisionService(options);
  open.push(second);
  await Promise.all([first.tick(), second.tick()]);
  const evidence = first.evidence(monitor.id, observation(first, monitor.id));
  expect(evidence).toMatchObject({
    outcome: "due",
    data: { scheduledAt: 30_000, scheduleId, occurrenceId: expect.any(String) },
  });
  await second.tick();
  expect(
    first.activity(monitor.id).items.filter(({ kind }) => kind === "observed"),
  ).toHaveLength(1);
  const db = openPrivateDatabase(directory, "supervision.sqlite3");
  try {
    const scheduler = new AutomationScheduler(db, options.scope, options.now);
    expect(scheduler.inspect(scheduleId)).toMatchObject({ nextDue: 210_000 });
    expect(scheduler.history(scheduleId)).toMatchObject([
      {
        state: "admitted",
        dueAt: 30_000,
        receipt: { evidenceId: evidence.id },
      },
    ]);
    first.cancel(monitor.id);
    expect(scheduler.inspect(scheduleId)).toMatchObject({
      enabled: false,
      nextDue: null,
    });
    expect(scheduler.history(scheduleId)).toHaveLength(1);
  } finally {
    db.close();
  }
});

it("recovers a claimed occurrence after reopening and replays the original admission receipt", () => {
  let now = 100_000;
  let db = openPrivateDatabase(directory, "automation.sqlite3");
  try {
    let scheduler = new AutomationScheduler(db, "suite:project", () => now);
    const { id } = scheduler.create({
      timing: { at: 30_000, intervalSeconds: 30 },
      target: { kind: "supervision", reference: "watch" },
    });
    const occurrence = scheduler.take(id);
    if (!occurrence) throw new Error("Expected a due occurrence");
    expect(scheduler.inspect(id)?.nextDue).toBe(120_000);
    expect(() =>
      scheduler.deliver(occurrence.id, () => {
        throw Error("Interrupted admission");
      }),
    ).toThrow("Interrupted admission");
    db.close();
    db = openPrivateDatabase(directory, "automation.sqlite3");
    now = 305_000;
    scheduler = new AutomationScheduler(db, "suite:project", () => now);
    expect(scheduler.take(id)).toEqual({ ...occurrence, coalesced: 9 });
    expect(scheduler.inspect(id)?.nextDue).toBe(330_000);
    const admit = vi.fn(() => ({
      state: "admitted" as const,
      receipt: { id: "evidence-id" },
    }));
    expect(scheduler.deliver(occurrence.id, admit)).toMatchObject({
      state: "admitted",
    });
    expect(scheduler.deliver(occurrence.id, admit)).toMatchObject({
      receipt: { id: "evidence-id" },
    });
    expect(admit).toHaveBeenCalledTimes(1);
    expect(scheduler.take(id)).toBeNull();
    expect(new AutomationScheduler(db, "another-scope").history(id)).toEqual(
      [],
    );
    const oneShot = scheduler.create({
      timing: { at: now },
      target: { kind: "supervision", reference: "one-shot" },
    });
    const single = scheduler.take(oneShot.id);
    if (!single) throw new Error("Expected a due one-shot occurrence");
    scheduler.deliver(single.id, admit);
    now += 90_000;
    expect(scheduler.take(oneShot.id)).toBeNull();
    expect(scheduler.history(oneShot.id)).toHaveLength(1);
  } finally {
    if (db.open) db.close();
  }
});

it("retains one wakeup, one evaluation, and a staged checkpoint through restart and a lost send reply", async () => {
  const fixture = owner();
  let monitorService = service(fixture);
  const { monitor } = await monitorService.create({
    key: "operator-request",
    mandate,
  });
  await monitorService.tick();
  expect(fixture.conversations.send).not.toHaveBeenCalled();
  fixture.settle("target", "initial", "Accepted evidence");
  fixture.lost.add("supervisor");
  await monitorService.tick();
  const sending = monitorService.inspect(monitor.id).evaluation;
  expect(sending).toMatchObject({ phase: "sending", turnId: null });
  monitorService = restart(monitorService, fixture);
  const accepted = [...fixture.operations.values()].find(
    (operation) => operation.conversationId === "supervisor",
  );
  if (!sending || !accepted?.turnId)
    throw new Error("Expected a retained acceptance");
  const proposed = {
    monitorId: monitor.id,
    evaluationId: sending.id,
    conversationId: "supervisor",
    turnId: accepted.turnId,
  };
  await expect(
    monitorService.bindEvaluationActor({ ...proposed, turnId: "forged" }),
  ).rejects.toMatchObject({ code: "evaluation_revoked" });
  await expect(monitorService.bindEvaluationActor(proposed)).resolves.toEqual(
    proposed,
  );
  await monitorService.tick();
  const actor = actorOf(monitorService, monitor.id);
  expect(actor.evaluationId).toBe(sending?.id);
  expect(fixture.conversations.send).toHaveBeenCalledTimes(1);
  const evidenceId = observation(monitorService, monitor.id);
  const checkpoint: Checkpoint = {
    state: "completed",
    progress: "Verified the report",
    memory: "retain source",
    evidence: [evidenceId],
  };
  expect(() =>
    monitorService.checkpoint({ ...actor, turnId: "another-turn" }, checkpoint),
  ).toThrow(expect.objectContaining({ code: "evaluation_revoked" }));
  expect(() =>
    monitorService.checkpoint(actor, { ...checkpoint, evidence: [] }),
  ).toThrow(expect.objectContaining({ code: "evidence_required" }));
  monitorService.checkpoint(actor, checkpoint);
  monitorService = restart(monitorService, fixture);
  expect(monitorService.checkpoint(actor, checkpoint)).toEqual(checkpoint);
  await monitorService.tick();
  expect(monitorService.inspect(monitor.id).monitor).toMatchObject({
    state: "running",
    memory: "",
  });
  fixture.settle(actor.conversationId, actor.turnId, "Done");
  await monitorService.tick();
  expect(monitorService.inspect(monitor.id).monitor).toMatchObject({
    state: "completed",
    progress: checkpoint.progress,
    memory: checkpoint.memory,
    evaluations: 1,
  });
  expect(monitorService.evidence(monitor.id, evidenceId).data).toMatchObject({
    turn_id: "initial",
    final_text: "Accepted evidence",
  });
  expect(
    monitorService
      .activity(monitor.id)
      .items.filter((entry) => entry.kind === "observed"),
  ).toHaveLength(1);
  monitorService = restart(monitorService, fixture);
  const replayed = await monitorService.create({
    key: "operator-request",
    mandate,
  });
  expect(replayed).toMatchObject({
    replayed: true,
    monitor: {
      id: monitor.id,
      state: "completed",
      progress: checkpoint.progress,
      memory: checkpoint.memory,
      evaluations: 1,
    },
  });
  expect(fixture.conversations.send).toHaveBeenCalledTimes(1);
  const outside = service(fixture, "suite:another");
  expect(outside.list().items).toEqual([]);
  expect(() => outside.evidence(monitor.id, evidenceId)).toThrow(
    expect.objectContaining({ code: "not_found" }),
  );
});

it("recovers an accepted follow-up by the original action key and wakes on a result received before checkpoint", async () => {
  const fixture = owner();
  let monitorService = service(fixture);
  const { monitor } = await monitorService.create({
    key: "follow-up-monitor",
    mandate,
  });
  fixture.settle("target", "initial", "First report");
  await monitorService.tick();
  const actor = actorOf(monitorService, monitor.id);
  fixture.lost.add("target");
  const input = {
    key: "clarify",
    conversationId: "target",
    text: "Confirm the retained amount",
  };
  await expect(monitorService.followUp(actor, input)).rejects.toMatchObject({
    code: "connection_lost",
  });
  const original = [...fixture.operations.values()].find(
    (operation) => operation.conversationId === "target",
  );
  expect(original?.turnId).toBeTruthy();
  fixture.settle(
    "target",
    original?.turnId ?? "",
    "The follow-up finished before checkpoint",
  );
  monitorService = restart(monitorService, fixture);
  await monitorService.tick();
  const retained = await monitorService.followUp(actor, input);
  expect(retained.receipt).toEqual(original);
  await expect(
    monitorService.followUp(actor, { ...input, key: "other" }),
  ).rejects.toMatchObject({ code: "action_limit" });
  monitorService.checkpoint(actor, {
    state: "waiting",
    progress: "Waiting for the exact follow-up result",
    memory: "use the receipt",
  });
  fixture.settle(actor.conversationId, actor.turnId, "Checkpoint recorded");
  await monitorService.tick();
  await monitorService.tick();
  expect(actorOf(monitorService, monitor.id).evaluationId).not.toBe(
    actor.evaluationId,
  );
  expect(monitorService.action(monitor.id, retained.id).receipt).toEqual(
    original,
  );
  const observed = monitorService
    .activity(monitor.id)
    .items.filter((entry) => entry.kind === "observed");
  expect(observed).toHaveLength(2);
  expect(fixture.conversations.send).toHaveBeenCalledTimes(3);
});

it.each(["before", "during"] as const)(
  "interrupts the exact turn when the deadline expires %s an unavailable result read",
  async (timing) => {
    const fixture = owner();
    const deadline = 10_000;
    let now = deadline - 1;
    const clock = () => now;
    let monitorService = service(fixture, undefined, undefined, clock);
    const { monitor } = await monitorService.create({
      key: "deadline-monitor",
      mandate: { ...mandate, limits: { ...mandate.limits, deadline } },
    });
    fixture.settle("target", "initial", "First report");
    await monitorService.tick();
    const actor = actorOf(monitorService, monitor.id);
    const independent = await monitorService.followUp(actor, {
      key: "independent-work",
      conversationId: "target",
      text: "Finish this independent work.",
    });
    const checkpoint = {
      state: "completed" as const,
      progress: "Ready to apply",
      memory: "",
      evidence: [observation(monitorService, monitor.id)],
    };
    monitorService.checkpoint(actor, checkpoint);

    const result = vi.mocked(fixture.conversations.result);
    const read = result.getMockImplementation();
    if (!read) throw new Error("Expected the fixture result route");
    const calls: string[] = [];
    let unavailable = true;
    result.mockImplementation(async (conversationId, turnId) => {
      if (
        unavailable &&
        conversationId === actor.conversationId &&
        turnId === actor.turnId
      ) {
        calls.push("result");
        now = deadline;
        throw new SupervisionError(
          "connection_lost",
          "The exact result route is unavailable.",
        );
      }
      return read(conversationId, turnId);
    });
    vi.mocked(fixture.conversations.control).mockImplementationOnce(
      async (request) => {
        if (request.action !== "interrupt")
          throw new Error("Expected an exact interrupt");
        calls.push("interrupt");
        fixture.operations.set(request.operationId, {
          ...receipt(
            request.operationId,
            request.conversationId,
            request.turnId ?? null,
          ),
          kind: request.action,
        });
        throw new SupervisionError(
          "connection_lost",
          "The accepted interrupt reply was lost.",
        );
      },
    );
    if (timing === "before") now = deadline;
    await monitorService.tick();
    expect(calls).toEqual(
      timing === "before" ? ["interrupt", "result"] : ["result", "interrupt"],
    );
    expect(fixture.conversations.control).toHaveBeenCalledExactlyOnceWith(
      expect.objectContaining({
        action: "interrupt",
        conversationId: actor.conversationId,
        turnId: actor.turnId,
      }),
    );
    expect(() => monitorService.checkpoint(actor, checkpoint)).toThrow(
      expect.objectContaining({ code: "evaluation_revoked" }),
    );
    expect(monitorService.inspect(monitor.id).monitor).toMatchObject({
      state: "needs_input",
      currentId: actor.evaluationId,
      progress: monitor.progress,
      error: "The supervision deadline was reached.",
    });

    monitorService = restart(monitorService, fixture, clock);
    await monitorService.tick();
    expect(fixture.conversations.control).toHaveBeenCalledTimes(1);
    expect(actorOf(monitorService, monitor.id)).toEqual(actor);
    unavailable = false;
    fixture.settle(
      actor.conversationId,
      actor.turnId,
      "Interrupted",
      "interrupted",
    );
    await monitorService.tick();
    expect(monitorService.inspect(monitor.id).monitor).toMatchObject({
      state: "needs_input",
      currentId: null,
      evaluations: 1,
      progress: monitor.progress,
      error: "The supervision deadline was reached.",
    });
    expect(
      monitorService.evaluation(monitor.id, actor.evaluationId),
    ).toMatchObject({ phase: "revoked", outcome: "interrupted", checkpoint });
    expect(monitorService.action(monitor.id, independent.id).receipt).toEqual(
      independent.receipt,
    );
    expect(fixture.conversations.control).toHaveBeenCalledTimes(1);
    expect(fixture.conversations.send).toHaveBeenCalledTimes(2);
    expect(
      monitorService
        .activity(monitor.id)
        .items.filter(({ kind }) => kind === "evaluation_deadline"),
    ).toHaveLength(1);
  },
);

it("revokes a paused evaluation and interrupts only the exact supervisor turn", async () => {
  const fixture = owner();
  const monitorService = service(fixture);
  const { monitor } = await monitorService.create({
    key: "pause-monitor",
    mandate,
  });
  fixture.settle("target", "initial", "First report");
  await monitorService.tick();
  const actor = actorOf(monitorService, monitor.id);
  monitorService.pause(monitor.id);
  expect(() =>
    monitorService.checkpoint(actor, {
      state: "needs_input",
      progress: "Too late",
      memory: "",
    }),
  ).toThrow(expect.objectContaining({ code: "evaluation_revoked" }));
  await monitorService.tick();
  expect(fixture.conversations.control).toHaveBeenCalledExactlyOnceWith(
    expect.objectContaining({
      action: "interrupt",
      conversationId: actor.conversationId,
      turnId: actor.turnId,
    }),
  );
  fixture.settle(actor.conversationId, actor.turnId, "Ended");
  await monitorService.tick();
  expect(monitorService.inspect(monitor.id)).toMatchObject({
    monitor: { state: "paused", currentId: null },
    evaluation: null,
  });
  expect(monitorService.evaluation(monitor.id, actor.evaluationId).phase).toBe(
    "revoked",
  );
  expect(fixture.conversations.send).toHaveBeenCalledTimes(1);
});

it("revokes the evaluation if paused during supervisor launch and sends no turn", async () => {
  const fixture = owner();
  const original = fixture.conversations.start;
  let release: () => void = () => {};
  const held = new Promise<void>((resolve) => {
    release = resolve;
  });
  fixture.conversations.start = vi.fn(async (input) => {
    await held;
    return original(input);
  });
  const monitorService = service(fixture);
  const { monitor } = await monitorService.create({
    key: "pause-launch",
    mandate: {
      ...mandate,
      supervisor: {
        launch: { provider: "codex", environmentId: "fixture", cwd: "." },
      },
    },
  });
  fixture.settle("target", "initial", "Available evidence");
  const running = monitorService.tick();
  try {
    await expect
      .poll(() => vi.mocked(fixture.conversations.start).mock.calls.length)
      .toBe(1);
    monitorService.pause(monitor.id);
  } finally {
    release();
    await running;
  }
  expect(monitorService.inspect(monitor.id)).toMatchObject({
    monitor: { state: "paused", currentId: null },
    evaluation: null,
  });
  expect(fixture.conversations.send).not.toHaveBeenCalled();
  expect(
    monitorService
      .activity(monitor.id)
      .items.filter((event) => event.kind === "observed"),
  ).toHaveLength(1);
});

it("surfaces a supervisor turn that ended without checkpoint and runs no replacement in the background", async () => {
  const fixture = owner();
  const monitorService = service(fixture);
  const { monitor } = await monitorService.create({
    key: "needs-attention",
    mandate,
  });
  fixture.settle("target", "initial", "First report");
  await monitorService.tick();
  const actor = actorOf(monitorService, monitor.id);
  fixture.settle(
    actor.conversationId,
    actor.turnId,
    "Ordinary reply without checkpoint",
  );
  await monitorService.tick();
  await monitorService.tick();
  expect(monitorService.inspect(monitor.id).monitor).toMatchObject({
    state: "needs_input",
    error: expect.stringContaining("without a checkpoint"),
  });
  expect(fixture.conversations.send).toHaveBeenCalledTimes(1);
});

it("removes or restores exact watches without deleting evidence or widening authority", async () => {
  const fixture = owner();
  const monitorService = service(fixture);
  const { monitor } = await monitorService.create({
    key: "watch-control",
    mandate,
  });
  fixture.settle("target", "initial", "Accepted report");
  await monitorService.tick();
  const actor = actorOf(monitorService, monitor.id);
  const evidenceId = observation(monitorService, monitor.id);
  const [active] = await monitorService.watch(actor, [
    { ...observed, turnId: "later" },
  ]);
  if (!active) throw new Error("Expected a watch for the later turn");
  await expect(
    monitorService.watch(actor, [
      { ...observed, conversationId: "supervisor" },
    ]),
  ).rejects.toMatchObject({ code: "scope" });
  monitorService.unwatch(actor, [active.id]);
  fixture.settle("target", "later", "Later result");
  await monitorService.tick();
  expect(
    monitorService
      .activity(monitor.id)
      .items.filter((event) => event.kind === "observed"),
  ).toHaveLength(1);
  expect(monitorService.evidence(monitor.id, evidenceId).data).toMatchObject({
    final_text: "Accepted report",
  });
  expect(
    await monitorService.watch(actor, [{ ...observed, turnId: "later" }]),
  ).toEqual([active]);
  await monitorService.tick();
  expect(
    monitorService
      .activity(monitor.id)
      .items.filter((event) => event.kind === "observed"),
  ).toHaveLength(2);
});

it("wakes on an operator mandate and revokes the old turn when a direction is saved", async () => {
  const fixture = owner();
  const monitorService = service(fixture);
  const { monitor } = await monitorService.create({
    key: "operator-wakeup",
    mandate: { ...mandate, watches: [] },
  });
  await monitorService.tick();
  const oldActor = actorOf(monitorService, monitor.id);
  const prompt = monitorService.inspect(monitor.id).evaluation?.prompt;
  if (!prompt) throw new Error("Expected a saved provider prompt");
  const { authority } = JSON.parse(prompt.split("\n", 2)[1] ?? "") as {
    authority: string;
  };
  await expect(
    monitorService.bindProviderActor({ ...oldActor, authority }),
  ).resolves.toEqual(oldActor);
  expect(monitorService.inspect(monitor.id).watches).toEqual([]);
  monitorService.revise(monitor.id, {
    expectedRevision: 1,
    direction: "Check the second source",
    limits: { maxEvaluations: 10 },
  });
  expect(monitorService.inspect(monitor.id).mandate).toMatchObject({
    instruction: expect.stringContaining("Check the second source"),
    limits: { maxEvaluations: 10, maxActionsPerEvaluation: 1 },
  });
  expect(() =>
    monitorService.checkpoint(oldActor, {
      state: "needs_input",
      progress: "Old direction",
      memory: "",
    }),
  ).toThrow(expect.objectContaining({ code: "evaluation_revoked" }));
  fixture.settle(oldActor.conversationId, oldActor.turnId, "Ended");
  await monitorService.tick();
  await monitorService.tick();
  expect(actorOf(monitorService, monitor.id).evaluationId).not.toBe(
    oldActor.evaluationId,
  );
  const replacement = actorOf(monitorService, monitor.id);
  await expect(
    monitorService.bindProviderActor({ ...replacement, authority }),
  ).rejects.toMatchObject({
    code: "evaluation_revoked",
  });
  expect(monitorService.inspect(monitor.id).evaluation?.prompt).toContain(
    "Check the second source",
  );
});

it("links a bounded child to its parent and delivers its checkpoint as scoped evidence", async () => {
  const fixture = owner();
  let runtime = service(fixture);
  const { monitor: parent } = await runtime.create({
    key: "project-supervision",
    mandate: {
      ...mandate,
      evaluateOnCreate: true,
      assignment: { kind: "project", id: "project" },
      supervisor: {
        conversationId: "supervisor",
        launch: { provider: "codex", cwd: ".", environmentId: "worker" },
      },
      nesting: { maxChildren: 1, maxDepth: 1 },
      limits: { maxEvaluations: 5, maxActionsPerEvaluation: 1 },
    },
  });
  await runtime.tick();
  const parentActor = actorOf(runtime, parent.id);
  const request = {
    key: "audit",
    mandate: {
      title: "Audit",
      instruction: "Evaluate the report",
      watches: [observed],
    },
  };
  await expect(
    runtime.spawnChild(parentActor, {
      ...request,
      mandate: { ...request.mandate, followUpTargets: ["other"] },
    }),
  ).rejects.toMatchObject({ code: "scope" });
  await expect(
    runtime.spawnChild(parentActor, {
      ...request,
      mandate: { ...request.mandate, limits: { maxEvaluations: 6 } },
    }),
  ).rejects.toMatchObject({ code: "scope" });
  const child = await runtime.spawnChild(parentActor, request);
  expect(child.parent).toMatchObject({
    parentId: parent.id,
    evaluationId: parentActor.evaluationId,
  });
  expect(runtime.childStatus(parentActor, child.monitor.id)).toMatchObject({
    parentId: parent.id,
    assignment: { kind: "project", id: "project" },
  });
  await expect(runtime.spawnChild(parentActor, request)).resolves.toMatchObject(
    {
      monitor: { id: child.monitor.id },
      replayed: true,
    },
  );
  await expect(
    runtime.spawnChild(parentActor, { ...request, key: "another" }),
  ).rejects.toMatchObject({ code: "nested_limit" });
  await expect(
    runtime.followUp(parentActor, {
      key: "over-budget",
      conversationId: "target",
      text: "Follow up",
    }),
  ).rejects.toMatchObject({ code: "action_limit" });
  runtime.checkpoint(parentActor, {
    state: "waiting",
    progress: "Waiting for the audit",
    memory: "",
  });
  fixture.settle(
    parentActor.conversationId,
    parentActor.turnId,
    "Audit assigned",
  );
  await runtime.tick();
  fixture.settle("target", "initial", "The work report");
  await runtime.tick();
  const childActor = actorOf(runtime, child.monitor.id);
  await expect(runtime.spawnChild(childActor, request)).rejects.toMatchObject({
    code: "nested_limit",
  });
  await expect(
    runtime.spawnChild(childActor, {
      ...request,
      mandate: {
        ...request.mandate,
        supervisor: { conversationId: parentActor.conversationId },
      },
    } as typeof request),
  ).rejects.toMatchObject({ name: "ZodError" });
  const reportId = observation(runtime, child.monitor.id);
  const escalation = runtime.escalate(childActor, {
    kind: "escalation",
    key: "human-approval",
    reason: "Review the supplied report.",
  });
  expect(escalation.receipt).toMatchObject({ parentMonitorId: parent.id });
  if (escalation.receipt?.kind !== "escalation")
    throw new Error("Expected an escalation receipt");
  expect(
    runtime.evidence(parent.id, escalation.receipt.evidenceId).data,
  ).toMatchObject({
    childMonitorId: child.monitor.id,
    reason: "Review the supplied report.",
  });
  expect(
    runtime.escalate(childActor, {
      kind: "escalation",
      key: "human-approval",
      reason: "Review the supplied report.",
    }),
  ).toEqual(escalation);
  runtime.checkpoint(childActor, {
    state: "completed",
    progress: "Audit passed",
    memory: "",
    evidence: [reportId],
  });
  fixture.settle(
    childActor.conversationId,
    childActor.turnId,
    "Audit complete",
  );
  runtime = restart(runtime, fixture);
  await runtime.tick();
  const childActivity = runtime
    .activity(parent.id)
    .items.find(
      (row) =>
        row.kind === "observed" &&
        row.data.status === "completed" &&
        JSON.stringify(row.data.target).includes(child.monitor.id),
    );
  expect(childActivity).toBeDefined();
  expect(
    runtime.evidence(parent.id, String(childActivity?.data.evidenceId)).data,
  ).toMatchObject({
    childMonitorId: child.monitor.id,
    progress: "Audit passed",
  });
  expect(() => runtime.evidence(parent.id, reportId)).toThrow(
    expect.objectContaining({ code: "not_found" }),
  );
});

it("rejects a retained lineage cycle without blocking another monitor", async () => {
  const fixture = owner();
  const runtime = service(fixture);
  const { monitor: parent } = await runtime.create({
    key: "cycle-parent",
    mandate: {
      ...mandate,
      watches: [],
      supervisor: {
        conversationId: "supervisor",
        launch: { provider: "codex", cwd: ".", environmentId: "worker" },
      },
      nesting: { maxChildren: 2, maxDepth: 2 },
    },
  });
  await runtime.tick();
  const parentActor = actorOf(runtime, parent.id);
  const { monitor: child } = await runtime.spawnChild(parentActor, {
    key: "cycle-child",
    mandate: { title: "Check the report", instruction: "Review the result." },
  });
  await runtime.tick();
  const childActor = actorOf(runtime, child.id);
  const db = openPrivateDatabase(directory, "supervision.sqlite3");
  try {
    // Normal admission only links a new child. Simulate a damaged retained link.
    db.prepare(
      "INSERT INTO monitor_links (child_id, parent_id, evaluation_id, digest) VALUES (?, ?, ?, ?)",
    ).run(parent.id, child.id, childActor.evaluationId, "invalid-backlink");
  } finally {
    db.close();
  }
  expect(() =>
    runtime.checkpoint(childActor, {
      state: "needs_input",
      progress: "Unexpected.",
      memory: "",
    }),
  ).toThrow(expect.objectContaining({ code: "supervision_cycle" }));
  await expect(
    runtime.spawnChild(parentActor, {
      key: "refuse-new-branch",
      mandate: { title: "Other", instruction: "Review the result." },
    }),
  ).rejects.toMatchObject({ code: "supervision_cycle" });

  const { monitor: independent } = await runtime.create({
    key: "independent-evaluation",
    mandate: {
      ...mandate,
      watches: [],
      followUpTargets: [],
      supervisor: { conversationId: "target" },
    },
  });
  await runtime.tick();
  expect(actorOf(runtime, independent.id)).toMatchObject({
    conversationId: "target",
  });
  const summaries = runtime.updates(0).monitors;
  for (const id of [parent.id, child.id]) {
    expect(summaries.find((monitor) => monitor.id === id)).toMatchObject({
      parentId: null,
      suspendedByParent: true,
      error: "The monitor parent links contain a cycle.",
    });
    expect(runtime.details(id).monitor).toMatchObject({
      suspendedByParent: true,
    });
    expect(runtime.activity(id).items).toContainEqual(
      expect.objectContaining({
        kind: "owner_unavailable",
        data: { code: "supervision_cycle" },
      }),
    );
  }
  expect(fixture.conversations.send).toHaveBeenCalledTimes(3);
  expect(fixture.conversations.control).not.toHaveBeenCalled();
});

it("invalidates a child's turn on parent pause and resume under the same durable link", async () => {
  const fixture = owner();
  const runtime = service(fixture);
  const { monitor } = await runtime.create({
    key: "pause-tree",
    mandate: {
      ...mandate,
      watches: [],
      nesting: { maxChildren: 2, maxDepth: 1 },
      supervisor: {
        conversationId: "supervisor",
        launch: { provider: "codex", cwd: ".", environmentId: "worker" },
      },
    },
  });
  await runtime.tick();
  const parent = actorOf(runtime, monitor.id);
  const child = await runtime.spawnChild(parent, {
    key: "worker",
    mandate: { title: "Worker", instruction: "Check the result" },
  });
  await runtime.tick();
  const actor = actorOf(runtime, child.monitor.id);
  runtime.pause(monitor.id);
  runtime.resume(monitor.id);
  await expect(runtime.bindEvaluationActor(actor)).rejects.toMatchObject({
    code: "evaluation_revoked",
  });
  await runtime.tick();
  expect(fixture.conversations.control).toHaveBeenCalledWith(
    expect.objectContaining({
      action: "interrupt",
      conversationId: actor.conversationId,
      turnId: actor.turnId,
    }),
  );
  runtime.cancel(monitor.id);
  expect(runtime.inspect(child.monitor.id).monitor.state).toBe("cancelled");
  expect(runtime.inspect(child.monitor.id).parent?.parentId).toBe(monitor.id);
});

it("charges child evaluations to the parent's shared budget", async () => {
  const fixture = owner();
  const runtime = service(fixture);
  const { monitor } = await runtime.create({
    key: "shared-evaluations",
    mandate: {
      ...mandate,
      watches: [],
      limits: { maxEvaluations: 2 },
      nesting: { maxChildren: 2, maxDepth: 1 },
      supervisor: {
        conversationId: "supervisor",
        launch: { provider: "codex", cwd: ".", environmentId: "worker" },
      },
    },
  });
  await runtime.tick();
  const parent = actorOf(runtime, monitor.id);
  const childRequest = { title: "Audit", instruction: "Check the result" };
  const a = await runtime.spawnChild(parent, {
    key: "first",
    mandate: childRequest,
  });
  const b = await runtime.spawnChild(parent, {
    key: "second",
    mandate: childRequest,
  });
  await runtime.tick();
  const children = [a.monitor.id, b.monitor.id].map(
    (id) => runtime.inspect(id).monitor,
  );
  expect(children.map(({ evaluations }) => evaluations).sort()).toEqual([0, 1]);
  expect(children.find(({ evaluations }) => !evaluations)?.state).toBe(
    "needs_input",
  );
  expect(fixture.conversations.start).toHaveBeenCalledTimes(1);
});

it("journals a steering action against the authorized exact target turn", async () => {
  const fixture = owner();
  let runtime = service(fixture);
  const { monitor } = await runtime.create({
    key: "steer-test",
    mandate: { ...mandate, allowSteering: true, watches: [] },
  });
  await runtime.tick();
  const actor = actorOf(runtime, monitor.id);
  const intent = {
    kind: "steer",
    key: "redirect",
    conversationId: "target",
    turnId: "existing",
    text: "Use a smaller scope.",
  } as const;
  await expect(
    runtime.steer(actor, { ...intent, conversationId: "unassigned" }),
  ).rejects.toMatchObject({ code: "scope" });
  const action = await runtime.steer(actor, intent);
  expect(action.receipt).toMatchObject({ kind: "steer", status: "completed" });
  expect(fixture.conversations.control).toHaveBeenCalledWith({
    action: "steer",
    operationId: action.id,
    conversationId: "target",
    turnId: "existing",
    text: intent.text,
  });
  runtime = restart(runtime, fixture);
  await expect(runtime.steer(actor, intent)).resolves.toEqual(action);
  await expect(
    runtime.steer(actor, { ...intent, turnId: "later" }),
  ).rejects.toMatchObject({ code: "conflict" });
  expect(fixture.conversations.control).toHaveBeenCalledTimes(1);
  expect(runtime.inspect(monitor.id).watches).toContainEqual(
    expect.objectContaining({
      target: {
        kind: "conversation_turn",
        conversationId: "target",
        turnId: "existing",
      },
    }),
  );
});

it("reconciles human escalation through the pinned delivery owner after losing the reply", async () => {
  const fixture = owner();
  const humanEscalation = {
    dataset: "carrier-dataset",
    mailbox: "user",
    recipient: "suite/local/user",
  };
  let saved: Awaited<ReturnType<HumanEscalationOwner["lookup"]>>;
  const publish = vi.fn<HumanEscalationOwner["publish"]>(
    async ({ operationId }) => {
      saved = {
        kind: "human_escalation",
        operationId,
        status: "completed",
        messageId: 52,
      };
      throw new SupervisionError(
        "connection_lost",
        "Dropped the Carrier acceptance reply",
      );
    },
  );
  const options = {
    directory,
    scope: "suite:project",
    conversations: fixture.conversations,
    humanEscalation: {
      publish,
      lookup: vi.fn<HumanEscalationOwner["lookup"]>(async () => saved ?? null),
    },
  };
  const first = new SupervisionService(options);
  open.push(first);
  const { monitor } = await first.create({
    key: "human-escalation",
    mandate: { ...mandate, humanEscalation, watches: [] },
  });
  await first.tick();
  const actor = actorOf(first, monitor.id);
  const value = {
    kind: "human_escalation",
    key: "approval",
    reason: "Approve the remaining step.",
  } as const;
  await expect(first.escalateHuman(actor, value)).rejects.toMatchObject({
    code: "connection_lost",
  });
  const second = new SupervisionService(options);
  open.push(second);
  await second.tick();
  const retried = await second.escalateHuman(actor, value);
  expect(retried.receipt).toMatchObject({ messageId: 52, status: "completed" });
  expect(publish).toHaveBeenCalledOnce();
  expect(publish).toHaveBeenCalledWith(
    expect.objectContaining({ target: humanEscalation, monitorId: monitor.id }),
  );
});

it.each(["current", "migrated"] as const)(
  "retains the %s workflow watch through an externally resumed Runner job",
  async (version) => {
    const fixture = owner();
    const watch = {
      kind: "workflow_job",
      jobId: "JOB-retained",
      key: "workflow",
    } as const;
    let state = "queued";
    let sequence = 9;
    const owners = {
      workflows: {
        status: async () => ({ reference: { jobId: watch.jobId } }),
        result: async () => ({
          id: watch.jobId,
          state,
          status_sequence: sequence,
        }),
      },
    };
    const supervisor = service(fixture, undefined, owners);
    const { monitor } = await supervisor.create({
      key: "follow-runner-outcome",
      mandate: { ...mandate, watches: [watch, { ...watch, afterSequence: 3 }] },
    });
    const { monitor: removed } = await supervisor.create({
      key: "removed-runner-watch",
      mandate: {
        ...mandate,
        supervisor: { conversationId: "new-supervisor" },
        watches: [watch],
      },
    });
    const observations = (runtime: SupervisionService, id: string) =>
      runtime.activity(id).items.filter(({ kind }) => kind === "observed");
    await supervisor.tick();
    expect(supervisor.inspect(monitor.id).evaluation).toBeNull();
    state = "uncertain";
    sequence = 10;
    await supervisor.tick();
    expect(observations(supervisor, monitor.id)).toHaveLength(1);
    expect(
      supervisor.inspect(monitor.id).watches.every(({ active }) => active),
    ).toBe(true);
    const actor = actorOf(supervisor, monitor.id);
    const removedActor = actorOf(supervisor, removed.id);
    supervisor.checkpoint(actor, {
      state: "waiting",
      progress: "Waiting for Runner reconciliation.",
      memory: "",
    });
    supervisor.unwatch(
      removedActor,
      supervisor.inspect(removed.id).watches.map(({ id }) => id),
    );
    supervisor.checkpoint(removedActor, {
      state: "needs_input",
      progress: "Watch removed.",
      memory: "",
    });
    fixture.settle(actor.conversationId, actor.turnId, "Waiting.");
    fixture.settle(
      removedActor.conversationId,
      removedActor.turnId,
      "Watch removed.",
    );
    await supervisor.tick();
    expect(supervisor.inspect(monitor.id).monitor.state).toBe("waiting");

    open.pop()?.close();
    if (version === "migrated") {
      const db = openPrivateDatabase(directory, "supervision.sqlite3");
      db.exec(
        "UPDATE watches SET active = 0, cursor = NULL; UPDATE observations SET source_key = 'once'; DROP INDEX observations_by_monitor_source; PRAGMA user_version = 7;",
      );
      db.close();
    }
    const reopened = service(fixture, undefined, owners);
    expect(reopened.inspect(monitor.id).watches).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          active: true,
          cursor: { dataset: watch.jobId, position: 10 },
        }),
      ]),
    );
    expect(reopened.inspect(removed.id).watches[0]?.active).toBe(false);
    await reopened.tick();
    expect(observations(reopened, monitor.id)).toHaveLength(1);
    const uncertainty = observations(reopened, monitor.id)[0];
    expect(
      reopened.evidence(monitor.id, String(uncertainty?.data.evidenceId))
        .sourceKey,
    ).toBe(JSON.stringify(["workflow_job", watch.key, watch.jobId, 10]));
    state = "queued";
    sequence = 11;
    await reopened.tick();
    expect(reopened.inspect(monitor.id).evaluation).toBeNull();
    state = "completed";
    sequence = 12;
    const peer = service(fixture, undefined, owners);
    await Promise.all([reopened.tick(), peer.tick()]);
    const evidence = observations(reopened, monitor.id);
    expect(evidence.map(({ data }) => data.status)).toEqual([
      "uncertain",
      "completed",
    ]);
    expect(observations(reopened, removed.id)).toHaveLength(1);
    expect(reopened.inspect(monitor.id).monitor.evaluations).toBe(2);
    expect(
      reopened.inspect(monitor.id).watches.every(({ active }) => !active),
    ).toBe(true);
    expect(
      reopened.evidence(monitor.id, String(evidence[1]?.data.evidenceId)).data,
    ).toMatchObject({
      id: watch.jobId,
      status_sequence: 12,
      state: "completed",
    });
  },
);

it("replays a lost Runner intervention and observes only the later workflow outcome", async () => {
  const fixture = owner();
  let saved: Awaited<ReturnType<WorkflowInterventionOwner["lookup"]>> = null;
  let state = "uncertain";
  let sequence = 10;
  const dispatch = vi.fn<WorkflowInterventionOwner["dispatch"]>(
    async (input) => {
      state = "queued";
      sequence = 11;
      saved = {
        control: {
          operation_id: input.operationId,
          job_id: input.jobId,
          submission_key: "owner-key",
          action: input.action,
          expected_attempt_id: input.expectedAttemptId ?? null,
        },
        state: "queued",
        attempt_id: "old-attempt",
        held: false,
        cancel_requested: false,
        status_sequence: sequence,
        error: null,
      };
      throw new SupervisionError(
        "connection_lost",
        "Dropped the committed Runner receipt",
      );
    },
  );
  const options = {
    directory,
    scope: "suite:project",
    conversations: fixture.conversations,
    workflowIntervention: { dispatch, lookup: async () => saved },
    observationOwners: {
      workflows: {
        status: async () => ({ reference: { jobId: "JOB-exact" } }),
        result: async () => ({
          id: "JOB-exact",
          state,
          status_sequence: sequence,
        }),
      },
    },
  };
  const runtime = new SupervisionService(options);
  open.push(runtime);
  const { monitor } = await runtime.create({
    key: "review-job",
    mandate: {
      ...mandate,
      watches: [
        { kind: "workflow_job", jobId: "JOB-exact", key: "application-key" },
      ],
      workflowActions: ["resume"],
    },
  });
  await runtime.tick();
  const actor = actorOf(runtime, monitor.id);
  const [originalWatch] = runtime.inspect(monitor.id).watches;
  const intent = {
    kind: "workflow_intervention",
    key: "reconcile-job",
    workflowKey: "application-key",
    jobId: "JOB-exact",
    action: "resume",
    expectedAttemptId: "old-attempt",
  } as const;
  await expect(
    runtime.interveneWorkflow(actor, { ...intent, jobId: "JOB-other" }),
  ).rejects.toMatchObject({ code: "scope" });
  await expect(runtime.interveneWorkflow(actor, intent)).rejects.toMatchObject({
    code: "connection_lost",
  });
  const reopened = new SupervisionService(options);
  open.push(reopened);
  await reopened.tick();
  expect(
    (await reopened.interveneWorkflow(actor, intent)).receipt,
  ).toMatchObject({
    status: "completed",
    result: { status_sequence: 11 },
  });
  expect(dispatch).toHaveBeenCalledOnce();
  expect(reopened.inspect(monitor.id).watches).toMatchObject([
    {
      id: originalWatch?.id,
      active: true,
      cursor: { dataset: "JOB-exact", position: 11 },
    },
  ]);
  state = "uncertain";
  await reopened.tick();
  expect(
    reopened
      .activity(monitor.id)
      .items.filter(({ kind }) => kind === "observed"),
  ).toHaveLength(1);
  state = "completed";
  sequence = 12;
  await reopened.tick();
  expect(
    reopened
      .activity(monitor.id)
      .items.filter(({ kind }) => kind === "observed"),
  ).toHaveLength(2);
});

it("observes only the pinned Runner job and delegation attempt, even across concurrent ticks", async () => {
  const fixture = owner();
  const reference = {
    schema: "aixand.workflow-job-ref/v1",
    key: "workflow",
    route: "runner",
    jobId: "JOB-original",
    operationId: "op",
  } as const;
  let jobState: "queued" | "completed" = "queued";
  let reportAccepted = false;
  const owners: NonNullable<
    ConstructorParameters<typeof SupervisionService>[0]["observationOwners"]
  > = {
    workflows: {
      status: async () => ({
        reference,
        state: jobState,
        settled: jobState === "completed",
        cancellationRequested: false,
      }),
      result: async () => ({
        id: "JOB-original",
        state: jobState,
        result: jobState === "completed" ? { answer: true } : null,
        error: null,
      }),
    },
    delegations: {
      inspect: async () => ({
        assignmentId: "assignment",
        attemptId: "attempt",
        parentConversationId: null,
        childConversationId: "independent",
        turnId: "assignment-turn",
        status: "awaiting_report",
        executionOutcome: null,
        reportAccepted: false,
        carrierMessageId: null,
        reportAcknowledged: null,
      }),
      result: async () => ({
        assignmentId: "assignment",
        attemptId: "attempt",
        status: reportAccepted ? "completed" : "awaiting_report",
        result: reportAccepted
          ? {
              outcome: "completed",
              report: "Retained report",
              artifacts: [],
              carrierMessageId: 17,
              acknowledged: false,
            }
          : null,
      }),
    },
  };
  const monitorService = new SupervisionService({
    directory,
    scope: "suite:project",
    conversations: fixture.conversations,
    observationOwners: owners,
  });
  const otherProcess = new SupervisionService({
    directory,
    scope: "suite:project",
    conversations: fixture.conversations,
    observationOwners: owners,
  });
  open.push(monitorService, otherProcess);
  const watch = {
    kind: "workflow_job",
    key: "workflow",
    jobId: "JOB-original",
  } as const;
  await expect(
    monitorService.create({
      key: "wrong-id",
      mandate: { ...mandate, watches: [{ ...watch, jobId: "JOB-wrong" }] },
    }),
  ).rejects.toMatchObject({ code: "watch_identity" });
  await expect(
    monitorService.create({
      key: "wrong-attempt",
      mandate: {
        ...mandate,
        watches: [
          {
            kind: "delegated_report",
            assignmentId: "assignment",
            attemptId: "another-attempt",
          },
        ],
      },
    }),
  ).rejects.toMatchObject({ code: "watch_identity" });
  const { monitor } = await monitorService.create({
    key: "exact-owner-observations",
    mandate: {
      ...mandate,
      watches: [
        watch,
        {
          kind: "delegated_report",
          assignmentId: "assignment",
          attemptId: "attempt",
        },
      ],
    },
  });
  await monitorService.tick();
  expect(fixture.conversations.send).not.toHaveBeenCalled();
  jobState = "completed";
  reportAccepted = true;
  await Promise.all([monitorService.tick(), otherProcess.tick()]);
  const events = monitorService
    .activity(monitor.id)
    .items.filter((event) => event.kind === "observed");
  expect(events.map((event) => event.data)).toEqual(
    expect.arrayContaining([
      expect.objectContaining({ target: watch, status: "completed" }),
      expect.objectContaining({
        target: {
          kind: "delegated_report",
          assignmentId: "assignment",
          attemptId: "attempt",
        },
        status: "completed",
      }),
    ]),
  );
  expect(events).toHaveLength(2);
  expect(monitorService.inspect(monitor.id).monitor.evaluations).toBe(1);
  expect(fixture.operations.size).toBe(1);
});
