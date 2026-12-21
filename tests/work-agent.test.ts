import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, expect, it, vi } from "vitest";
import { canonicalDigest } from "../packages/core/operations/dist/index.js";
import { AgentBroker } from "../packages/orchestration/work/dist/agent-broker.js";
import { AgentCalls } from "../packages/orchestration/work/dist/agent-calls.js";
import type { AgentSession } from "../packages/orchestration/work/dist/agent-sessions.js";
import {
  agentTools,
  catalog,
  toolSelection,
} from "../packages/orchestration/work/dist/agent-tools.js";
import { HostJournal } from "../packages/orchestration/work/dist/host-journal.js";
import { HostError } from "../packages/orchestration/work/dist/host-owner.js";
import type { Runtime } from "../packages/orchestration/work/dist/host-runtime.js";
import type { PlanTarget } from "../packages/orchestration/work/dist/plan-contracts.js";

const cleanups: (() => unknown)[] = [];
afterEach(async () => {
  for (const close of cleanups.reverse()) await close();
  cleanups.length = 0;
});
const availableTools = Object.keys(agentTools);
function target(role: string, provider = "codex") {
  return {
    target: { kind: "agent", launch: { provider } },
    worker: {
      principalId: randomUUID(),
      isolated: true,
      revision: 1,
      role,
      tools: availableTools,
    },
    availableTools,
  } as unknown as PlanTarget;
}
it("intersects role, isolation and provider capabilities and never duplicates the reporter", () => {
  for (const role of ["worker", "reviewer", "supervisor", "planner"]) {
    const { names } = toolSelection(target(role));
    expect(names.includes("suite_work_review")).toBe(role === "reviewer");
    expect(names.includes("suite_work_propose_plan")).toBe(role === "planner");
    expect(names.includes("suite_work_progress")).toBe(role === "worker");
    expect(
      catalog(names).tools.every(
        (t) => t.inputSchema.additionalProperties === false,
      ),
    ).toBe(true);
    expect(names).not.toContain("suite_work_submit");
  }
  expect(toolSelection(target("worker", "opencode")).availableTools).toEqual([
    "submit_task_result",
  ]);
  const limited = { ...target("worker"), availableTools: ["suite_work_note"] };
  expect(toolSelection(limited).names).toEqual(["suite_work_note"]);
  expect(toolSelection(limited).missingTools).toContain("suite_work_context");
});
async function setup(role = "worker") {
  const directory = await mkdtemp(join(tmpdir(), "managed-worker-"));
  cleanups.push(() => rm(directory, { recursive: true, force: true }));
  const journal = new HostJournal(directory),
    profile = target(role);
  const evidenceId = randomUUID(),
    resultId = randomUUID();
  if (role === "reviewer" && profile.worker)
    Object.assign(profile.worker, { evidenceIds: [evidenceId], resultId });
  const propose = vi.fn(async () => ({
    proposalId: randomUUID(),
    state: "draft",
  }));
  const active = vi.fn(() => true),
    preflight = vi.fn(async () => ({})),
    call = vi.fn(
      async (): Promise<Record<string, unknown>> => ({
        occurrenceId: randomUUID(),
        state: "recorded",
      }),
    );
  const runtime = {
    journal,
    proposals: { propose },
    active,
    check: async () => ({}),
    owner: { profile: { targets: { developer: profile } }, preflight, call },
    auth: {
      authority: () => "authority",
      permit: async () => randomUUID(),
      authorize: async () => randomUUID(),
    },
  } as unknown as Runtime;
  const broker = new AgentBroker(runtime);
  cleanups.push(() => {
    broker.close();
    journal.close();
  });
  const calls = new AgentCalls(runtime);
  const { names } = toolSelection(profile);
  const session = {
    id: randomUUID(),
    scope: {
      assignmentId: randomUUID(),
      assignmentVersion: 1,
      expectedVersion: 3,
      definitionRevision: 2,
      workItemId: randomUUID(),
      relatedIds: [],
    },
    input: {
      actorId: randomUUID(),
      runId: randomUUID(),
      attemptId: randomUUID(),
      targetId: "developer",
      targetDigest: canonicalDigest(profile),
      expiresAt: new Date(Date.now() + 60_000).toISOString(),
      active,
    },
    worker: profile.worker,
    names,
    manifest: catalog(names),
    binding: {},
  } as unknown as AgentSession;
  return {
    journal,
    session,
    active,
    call,
    calls,
    preflight,
    propose,
    evidenceId,
    resultId,
  };
}
const discovery = {
  operation_id: "stable",
  problem: "Unrelated delay",
  impact: "Slow response",
  location: "src/jobs",
};
it("retains unavailable discoveries, retries the same owner key and rejects changed content", async () => {
  const { calls, call, session } = await setup();
  call.mockRejectedValueOnce(
    new HostError("unavailable", 503, "not confirmed"),
  );
  await expect(
    calls.execute(session, "suite_work_discover", discovery),
  ).resolves.toMatchObject({ recorded: false, state: "pending" });
  await calls.recover(session);
  expect(call).toHaveBeenCalledTimes(2);
  expect(call.mock.calls[0]).toEqual(call.mock.calls[1]);
  const prior = await calls.execute(session, "suite_work_discover", discovery);
  expect(prior).toMatchObject({ state: "recorded" });
  await expect(
    calls.execute(session, "suite_work_discover", {
      ...discovery,
      impact: "other",
    }),
  ).rejects.toThrow();
  expect(call).toHaveBeenCalledTimes(2);
});
it("refuses operator, cross-project, evidence and revoked calls before writing work", async () => {
  const { calls, session, call, active } = await setup();
  for (const [name, args] of [
    ["work_item_complete", {}],
    ["suite_work_review", {}],
    ["suite_work_discover", { ...discovery, actor_id: randomUUID() }],
    ["suite_work_discover", { ...discovery, references: ["file:///x"] }],
  ] as const)
    await expect(calls.execute(session, name, args)).rejects.toThrow();
  active.mockReturnValue(false);
  await expect(
    calls.execute(session, "suite_work_discover", discovery),
  ).rejects.toThrow();
  expect(call).not.toHaveBeenCalled();
});
it("stores checkpoints separately and preserves pending discoveries for review after reassignment", async () => {
  const { calls, session, journal, preflight } = await setup();
  const saved = await calls.execute(session, "suite_work_progress", {
    operation_id: "checkpoint",
    percent: 35,
    summary: "Initial pass",
  });
  expect(saved).toMatchObject({ reported: true });
  preflight.mockRejectedValueOnce(
    new HostError("unavailable", 503, "not confirmed"),
  );
  await calls.execute(session, "suite_work_discover", discovery);
  preflight.mockRejectedValueOnce(
    new HostError("access_denied", 403, "reassigned"),
  );
  await calls.recover(session);
  expect(
    journal.db
      .prepare("SELECT state FROM agent_messages WHERE kind='discovery'")
      .get(),
  ).toEqual({ state: "review_required" });
});

it.each(["worker", "supervisor", "planner", "reviewer"])(
  "checks the live %s catalog and assignment before every search",
  async (role) => {
    const { calls, session, active, call } = await setup(role);
    expect(await calls.execute(session, "$catalog", {})).toEqual(
      session.manifest,
    );
    for (const name of availableTools) {
      if (!session.names.some((entry) => entry === name)) {
        await expect(calls.execute(session, name, {})).rejects.toThrow();
      }
    }
    expect(call).not.toHaveBeenCalled();
    const id = randomUUID();
    call.mockResolvedValueOnce({
      items: [
        {
          id,
          title: "Assigned",
          typeKey: "task",
          description: "Summary",
          privateContent: "hidden",
        },
      ],
    });
    await expect(
      calls.execute(session, "suite_work_search", {
        query: "Assigned",
        type: "task",
      }),
    ).resolves.toEqual({
      items: [{ id, title: "Assigned", kind: "task", excerpt: "Summary" }],
      nextCursor: null,
    });
    expect(call).toHaveBeenCalledWith(
      session.binding,
      "items.query",
      { query: "Assigned", limit: 15 },
      undefined,
      session.scope,
    );
    active.mockReturnValue(false);
    await expect(calls.execute(session, "$catalog", {})).rejects.toThrow();
    await expect(
      calls.execute(session, "suite_work_search", { query: "Assigned" }),
    ).rejects.toThrow();
    expect(call).toHaveBeenCalledTimes(1);
  },
);
it("keeps a planner proposal in draft and refuses unrelated links", async () => {
  const { calls, session, propose, call } = await setup("planner");
  const node = {
    id: "n",
    intent: "create",
    type_key: "task",
    title: "Example",
    criteria: [{ title: "Reviewed", required: true }],
  };
  const request = {
    operation_id: "draft",
    objective: "Write a guide",
    nodes: [node],
  };
  const first = await calls.execute(
    session,
    "suite_work_propose_plan",
    request,
  );
  expect(first).toMatchObject({ state: "draft" });
  expect(
    await calls.execute(session, "suite_work_propose_plan", request),
  ).toEqual(first);
  await expect(
    calls.execute(session, "suite_work_propose_plan", {
      ...request,
      operation_id: "unrelated",
      nodes: [
        {
          ...node,
          intent: "link",
          work_item_id: randomUUID(),
          expected_version: 1,
        },
      ],
    }),
  ).rejects.toThrow();
  expect(propose).toHaveBeenCalledTimes(1);
  expect(call).not.toHaveBeenCalled();
});
it("binds a reviewer to the authorized result and evidence without accepting it", async () => {
  const { calls, session, call, resultId, evidenceId } =
    await setup("reviewer");
  const request = {
    operation_id: "assess",
    work_result_id: resultId,
    criterion_id: randomUUID(),
    criterion_revision: 1,
    rationale: "Checked the report",
    result: "satisfied",
    evidence_ids: [evidenceId],
  };
  for (const invalid of [
    { work_result_id: randomUUID() },
    { evidence_ids: [randomUUID()] },
  ]) {
    await expect(
      calls.execute(session, "suite_work_review", {
        ...request,
        operation_id: randomUUID(),
        ...invalid,
      }),
    ).rejects.toThrow();
  }
  expect(call).not.toHaveBeenCalled();
  await calls.execute(session, "suite_work_review", request);
  expect(call).toHaveBeenCalledExactlyOnceWith(
    session.binding,
    "outcome.assess",
    expect.objectContaining({
      workResultId: resultId,
      evidenceIds: [evidenceId],
    }),
    expect.any(String),
    session.scope,
  );
});
