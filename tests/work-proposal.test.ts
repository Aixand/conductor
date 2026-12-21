import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, expect, it, vi } from "vitest";
import { HostJournal } from "../packages/orchestration/work/dist/host-journal.js";
import {
  type Binding,
  type Data,
  HostError,
} from "../packages/orchestration/work/dist/host-owner.js";
import type { Runtime } from "../packages/orchestration/work/dist/host-runtime.js";
import {
  diagnose,
  draftSchema,
  generated,
  replaceSubtree,
  revision,
} from "../packages/orchestration/work/dist/proposal-contracts.js";
import { ProposalService } from "../packages/orchestration/work/dist/proposals.js";

const cleanups: (() => Promise<void>)[] = [];
afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});
const task = (id: string) => ({
  id,
  title: `Step ${id}`,
  typeKey: "task",
  intent: "create" as const,
  criteria: [{ title: `Verify ${id}`, required: true }],
});
const dependency = (source: string, target: string) => ({
  source,
  target,
  kind: "depends_on" as const,
  reason: "Uses prerequisite output",
});
const draft = draftSchema.parse({
  source: "manual",
  objective: "Recover a password",
  nodes: ["A", "B", "C", "D"].map(task),
  edges: [dependency("C", "A"), dependency("D", "B"), dependency("D", "C")],
});
async function local() {
  const directory = await mkdtemp(join(tmpdir(), "work-proposal-"));
  const journal = new HostJournal(directory);
  const bind: Binding = {
    bindingId: randomUUID(),
    bindingRevision: 1,
    suiteProjectId: randomUUID(),
    repositoryId: "f".repeat(64),
    rootWorkItemId: randomUUID(),
    directory,
  };
  const results = new Map<string, Data>();
  const writes: Data[] = [];
  const permit = vi.fn(
    async (_binding: Binding, _action: string, _data: Data) => "decision",
  );
  const flags = { revoked: false, drop: false, changed: false };
  const owner = {
    preflight: async () => {
      if (flags.revoked)
        throw new HostError("access_denied", 403, "Grant withdrawn");
    },
    call: vi.fn(
      async (
        _binding: Binding,
        action: string,
        payload: Data,
        key?: string,
      ) => {
        if (action === "items.query") return { items: [], nextCursor: null };
        if (action === "access")
          return {
            capabilities: flags.revoked
              ? []
              : ["workspace.read", "workspace.write"],
          };
        if (action === "proposal.validate")
          return { valid: !flags.changed, diagnostics: [] };
        if (action === "operation.get") {
          const value = results.get(String(payload.operationKey));
          if (!value) throw new HostError("not_found", 404, "No receipt");
          return value;
        }
        if (action === "proposal.apply" && key) {
          writes.push(payload);
          const receipt = {
            itemIds: Object.fromEntries(
              draft.nodes.map((node) => [node.id, randomUUID()]),
            ),
          };
          results.set(key, receipt);
          if (flags.drop)
            throw new HostError(
              "unavailable",
              503,
              "Lost owner acknowledgement",
            );
          return receipt;
        }
        throw new Error(`Unexpected authority ${action}`);
      },
    ),
  };
  const runtime = {
    journal,
    owner,
    auth: { authority: (binding: Binding) => binding.bindingId, permit },
    check: async () => ({ id: bind.rootWorkItemId }),
    active: () => true,
  } as unknown as Runtime;
  let service = new ProposalService(runtime);
  const restart = () => {
    service.close();
    service = new ProposalService(runtime);
  };
  cleanups.push(async () => {
    service.close();
    journal.db.close();
    await rm(directory, { recursive: true, force: true });
  });
  const execute = (action: string, input: Data, binding = bind) =>
    service.execute(
      binding,
      `proposals.${action}`,
      input,
      new AbortController().signal,
    );
  const send = (
    action: string,
    input: Data,
    operationKey: string = randomUUID(),
  ) => execute(action, { ...input, operationKey, bindingRevision: 1 });
  return {
    bind,
    flags,
    permit,
    writes,
    owner,
    execute,
    send,
    restart,
    get service() {
      return service;
    },
  };
}
function pin(value: Data) {
  const { proposalId, proposalRevision, proposalDigest } = value;
  return { proposalId, proposalRevision, proposalDigest };
}
it("keeps publication separate from editing and recovers a committed hierarchy after response loss", async () => {
  const f = await local();
  const first = await f.send("create", draft, "create");
  expect(await f.send("create", draft, "create")).toEqual(first);
  await expect(
    f.send("create", { ...draft, objective: "Another goal" }, "create"),
  ).rejects.toMatchObject({ status: 409 });
  await expect(f.send("apply", pin(first))).rejects.toMatchObject({
    status: 409,
  });
  const validated = await f.send("validate", pin(first));
  expect(validated).toMatchObject({
    valid: true,
    parallelGroups: [["A", "B"], ["C"], ["D"]],
  });
  expect(f.writes).toHaveLength(0);
  f.flags.drop = true;
  await expect(f.send("apply", pin(first), "publish")).rejects.toMatchObject({
    status: 503,
  });
  f.restart();
  await expect(f.send("discard", pin(first))).rejects.toMatchObject({
    status: 409,
  });
  expect(await f.service.receipt(f.bind, "publish")).toMatchObject({
    state: "applied",
    proposalId: first.proposalId,
  });
  expect(await f.send("apply", pin(first), "publish")).toMatchObject({
    state: "applied",
  });
  expect(f.writes).toHaveLength(1);
  expect(
    f.permit.mock.calls.filter(([, action]) => action === "item.create"),
  ).toHaveLength(4);
  expect(
    f.permit.mock.calls.filter(([, action]) => action === "item.relate"),
  ).toHaveLength(3);
  f.flags.revoked = true;
  await expect(f.service.receipt(f.bind, "publish")).rejects.toMatchObject({
    status: 403,
  });
});
it("invalidates a validation on every revision, rejects stale sources and separates project reads", async () => {
  const f = await local();
  const first = await f.send("create", draft);
  await f.send("validate", pin(first));
  const next = await f.send("revise", {
    ...pin(first),
    ...draft,
    objective: "Clarified goal",
  });
  expect(next.proposalRevision).toBe(2);
  expect(next.proposalDigest).not.toBe(first.proposalDigest);
  for (const entry of [first, next])
    await expect(f.send("apply", pin(entry))).rejects.toMatchObject({
      status: 409,
    });
  await f.send("validate", pin(next));
  f.flags.changed = true;
  await expect(f.send("apply", pin(next))).rejects.toMatchObject({
    status: 409,
  });
  expect(f.writes).toHaveLength(0);
  const elsewhere = { ...f.bind, bindingId: randomUUID() };
  expect(await f.execute("query", {}, elsewhere)).toEqual({
    items: [],
    nextCursor: null,
  });
  await expect(
    f.execute("get", { proposalId: first.proposalId }, elsewhere),
  ).rejects.toMatchObject({ status: 404 });
  await f.send("discard", pin(next));
  await expect(
    f.send("revise", { ...draft, ...pin(next) }),
  ).rejects.toMatchObject({ status: 409 });
});
it("saves incomplete manual work but blocks cycles, missing parents, invalid links and blocking questions", async () => {
  const f = await local();
  for (const changes of [
    { nodes: [] },
    { edges: [...draft.edges, dependency("A", "D")] },
    {
      nodes: [
        { ...task("one"), parentId: "two" },
        { ...task("two"), parentId: "one" },
      ],
    },
    { nodes: [{ ...task("one"), intent: "link" }] },
    { nodes: [{ ...task("child"), parentId: "missing" }] },
    { questions: [{ question: "Which provider?", blocking: true }] },
  ]) {
    const saved = await f.send("create", { ...draft, ...changes });
    expect(await f.send("validate", pin(saved))).toMatchObject({
      valid: false,
    });
  }
  expect(f.writes).toHaveLength(0);
  expect(f.owner.call).not.toHaveBeenCalled();
});
it("preserves operator changes outside a generated subtree and rejects model-selected authorization", async () => {
  const f = await local();
  const old = {
    ...draft,
    nodes: [
      task("A"),
      { ...task("B"), description: "Keep this edit" },
      task("C"),
      task("D"),
    ],
  };
  const next = replaceSubtree(
    old,
    "A",
    generated.parse({
      nodes: [
        { ...task("A"), title: "Replacement" },
        { ...task("child"), parentId: "A" },
      ],
    }),
  );
  expect(next.nodes.find((n) => n.id === "B")).toEqual(old.nodes[1]);
  expect(next.edges).toEqual(draft.edges);
  expect(diagnose(next).valid).toBe(true);
  expect(() =>
    replaceSubtree(old, "A", generated.parse({ nodes: [task("B")] })),
  ).toThrow();
  expect(() =>
    generated.parse({ nodes: [{ ...task("A"), actorId: randomUUID() }] }),
  ).toThrow();
  expect(revision(f.bind, "draft", 1, draft, "a").proposalDigest).not.toBe(
    revision(f.bind, "draft", 1, draft, "b").proposalDigest,
  );
});
it("allows an enrolled worker to stage only a scoped proposal and rechecks the worker on replay", async () => {
  const f = await local();
  const worker = {
    principalId: randomUUID(),
    actorId: randomUUID(),
    assignmentId: randomUUID(),
    assignmentVersion: 1,
    expectedVersion: 1,
    definitionRevision: 1,
    attemptId: randomUUID(),
    workItemId: randomUUID(),
    relatedIds: [],
  };
  const input = {
    operationKey: "worker.grant",
    objective: draft.objective,
    nodes: draft.nodes,
    edges: draft.edges,
  };
  const result = await f.service.propose(f.bind, input, worker);
  expect(await f.service.propose(f.bind, input, worker)).toEqual(result);
  await expect(
    f.service.propose(
      f.bind,
      {
        ...input,
        nodes: [
          {
            ...task("A"),
            intent: "edit",
            workItemId: randomUUID(),
            expectedVersion: 1,
          },
        ],
      },
      worker,
    ),
  ).rejects.toMatchObject({ status: 403 });
  f.flags.revoked = true;
  await expect(f.service.propose(f.bind, input, worker)).rejects.toMatchObject({
    status: 403,
  });
  expect(f.writes).toHaveLength(0);
});
