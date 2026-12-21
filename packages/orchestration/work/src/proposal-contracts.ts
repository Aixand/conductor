import { canonicalDigest, operationScope } from "@conductor/operations";
import { z } from "zod";
import { type Binding, type Data, invalid } from "./host-owner.js";

const version = z.int().positive();
const text = (n: number) =>
  z
    .string()
    .trim()
    .max(n)
    .refine((value) => !value.includes("\0"));
const lines = z.array(text(2048)).max(64);
const localId = operationScope.refine(
  (value) => !["constructor", "prototype", "__proto__"].includes(value),
);
const criterion = z.strictObject({
  title: text(256),
  description: text(4096).optional(),
  required: z.boolean(),
});
const node = z.strictObject({
  id: localId,
  parentId: localId.optional(),
  intent: z.enum(["create", "link", "edit"]),
  workItemId: z.uuid().optional(),
  expectedVersion: version.optional(),
  typeKey: text(64),
  title: text(256),
  description: text(16384).optional(),
  scope: text(8192).optional(),
  expectedOutcome: text(8192).optional(),
  criteria: z.array(criterion).max(100),
  exclusions: lines.optional(),
  role: text(128).optional(),
  estimateMinutes: version.max(5256000).optional(),
  evidence: lines.optional(),
  priority: z.enum(["none", "low", "normal", "high", "critical"]).optional(),
  plannedStartAt: z.iso.datetime({ offset: true }).optional(),
  plannedEndAt: z.iso.datetime({ offset: true }).optional(),
  dueAt: z.iso.datetime({ offset: true }).optional(),
});
const edge = z.strictObject({
  source: localId,
  target: localId,
  kind: z.enum(["depends_on", "relates_to", "contributes_to"]),
  reason: text(1024).optional(),
});
const question = z.strictObject({
  question: text(2048),
  blocking: z.boolean(),
});
export const generated = z.strictObject({
  nodes: z.array(node).min(1).max(100),
  edges: z.array(edge).max(300).default([]),
  questions: z.array(question).max(50).default([]),
  assumptions: lines.default([]),
});
export const draftSchema = z.strictObject({
  source: z.enum(["manual", "template", "ai"]),
  objective: text(8192),
  constraints: lines.default([]),
  nodes: z.array(node).max(100).default([]),
  edges: generated.shape.edges,
  questions: generated.shape.questions,
  assumptions: lines.optional(),
  knowledgeIds: z.array(z.uuid()).max(12).optional(),
});
export const command = {
  operationKey: operationScope,
  bindingRevision: version,
};
export const proposalKey = { proposalId: z.uuid() };
export const pin = {
  ...proposalKey,
  proposalRevision: version,
  proposalDigest: z.string().regex(/^[a-f0-9]{64}$/u),
};
export const readPage = z.strictObject({
  cursor: z
    .string()
    .regex(/^\d{1,8}$/u)
    .optional(),
  limit: version.max(100).default(25),
  query: text(256).optional(),
});
export const stageCommand = draftSchema
  .omit({ source: true, knowledgeIds: true })
  .extend({
    operationKey: z.string().min(1).max(256),
    title: text(256).optional(),
  });
export type Draft = z.infer<typeof draftSchema>;
export type Node = Draft["nodes"][number];
export type Diagnostic = {
  severity: "error" | "warning";
  message: string;
  nodeId?: string;
  code?: string;
};
export type Proposal = Draft &
  z.infer<ReturnType<typeof pinSchema>> & {
    state: "draft" | "generating" | "applied" | "discarded" | "failed";
    bindingId: string;
    bindingRevision: number;
    contextDigest: string;
    diagnostics: Diagnostic[];
    itemIds?: Record<string, string>;
    knowledgeVersions?: { id: string; version: number }[];
    planningReceipt?: {
      sessionId: string;
      receiptId: string;
      costMicros?: number;
      tokens?: number;
    };
    author?: { actorId: string; attemptId: string };
  };
export const pinSchema = () => z.strictObject(pin);

export function bounded(input: unknown) {
  const encoded = JSON.stringify(input);
  if (Buffer.byteLength(encoded) > 680_000) invalid();
}

export function revision(
  binding: Binding,
  id: string,
  number: number,
  draft: Draft,
  contextDigest: string,
  knowledgeVersions?: Proposal["knowledgeVersions"],
): Proposal {
  const content = {
    ...draftSchema.parse(draft),
    proposalId: id,
    proposalRevision: number,
    bindingId: binding.bindingId,
    bindingRevision: binding.bindingRevision,
    contextDigest,
    ...(knowledgeVersions?.length ? { knowledgeVersions } : {}),
  };
  bounded(content);
  return {
    ...content,
    state: "draft",
    proposalDigest: canonicalDigest(["work-proposal/1", content]),
    diagnostics: diagnose(content).diagnostics,
  };
}

export function ownerCommand(p: Proposal): Data {
  return {
    proposalId: p.proposalId,
    proposalRevision: p.proposalRevision,
    proposalDigest: p.proposalDigest,
    nodes: p.nodes,
    edges: p.edges,
    questions: p.questions,
    ...(p.knowledgeVersions?.length
      ? { knowledgeVersions: p.knowledgeVersions }
      : {}),
  };
}

export function diagnose(draft: Draft) {
  const diagnostics: Diagnostic[] = [];
  function issue(
    message: string,
    nodeId?: string,
    severity: Diagnostic["severity"] = "error",
  ) {
    if (diagnostics.length < 100)
      diagnostics.push({ message, nodeId, severity });
    else if (severity === "error")
      diagnostics[99] = {
        message: "Resolve additional validation errors before applying.",
        severity,
      };
  }
  if (!draft.objective) issue("Describe the project's objective.");
  if (!draft.nodes.length) issue("Add at least one work item.");
  for (const q of draft.questions)
    if (q.blocking) issue("Resolve the blocking question before applying.");
  const ids = new Set(draft.nodes.map((n) => n.id));
  const targets = new Set<string>();
  const names = new Set<string>();
  const parents = new Map<string, string[]>();
  const dependencies = new Map<string, string[]>();
  let minutes = 0,
    unknown = 0;
  if (ids.size !== draft.nodes.length)
    issue("Assign a unique draft ID to each node.");
  for (const n of draft.nodes) {
    parents.set(n.id, n.parentId ? [n.parentId] : []);
    dependencies.set(n.id, []);
    if (!n.title || !n.typeKey) issue("Provide a title and work type.", n.id);
    if (n.parentId && !ids.has(n.parentId))
      issue("Select a parent in this proposal.", n.id);
    if (
      n.intent === "create"
        ? n.workItemId || n.expectedVersion
        : !n.workItemId || !n.expectedVersion
    )
      issue(
        "Use a current work ID and version only for edits and links.",
        n.id,
      );
    if (n.workItemId) {
      if (targets.has(n.workItemId))
        issue("Existing work appears more than once.", n.id);
      targets.add(n.workItemId);
    }
    const name = n.title.normalize("NFKC").toLowerCase();
    if (names.has(name))
      issue(
        "Another node has this title. Check for duplicates.",
        n.id,
        "warning",
      );
    names.add(name);
    if (n.criteria.some((c) => !c.title))
      issue("Name each acceptance criterion.", n.id);
    if (!n.criteria.some((c) => c.required && c.title) && n.intent !== "link")
      issue(
        "Add required acceptance criteria before automatic development.",
        n.id,
        "warning",
      );
    if (n.estimateMinutes) minutes += n.estimateMinutes;
    else unknown++;
  }
  const links = new Set<string>();
  for (const edge of draft.edges) {
    const key = canonicalDigest([edge.kind, edge.source, edge.target]);
    if (
      !ids.has(edge.source) ||
      !ids.has(edge.target) ||
      edge.source === edge.target
    )
      issue("Select two different nodes for each relationship.", edge.source);
    if (links.has(key))
      issue("Remove the duplicate relationship.", edge.source);
    links.add(key);
    if (edge.kind === "depends_on") {
      if (!edge.reason)
        issue(
          "Explain why the prerequisite is needed.",
          edge.source,
          "warning",
        );
      dependencies.get(edge.source)?.push(edge.target);
    }
  }
  function layers(graph: Map<string, string[]>, label: string) {
    const sets: string[][] = [];
    const pending = new Set(ids);
    while (pending.size) {
      const ready = [...pending].filter(
        (id) => !graph.get(id)?.some((other) => pending.has(other)),
      );
      if (!ready.length) {
        issue(`Resolve the cycle in ${label}.`);
        break;
      }
      sets.push(ready);
      for (const id of ready) pending.delete(id);
    }
    return sets;
  }
  layers(parents, "the hierarchy");
  const parallelGroups = layers(dependencies, "dependencies");
  return {
    diagnostics,
    valid: !diagnostics.some((d) => d.severity === "error"),
    parallelGroups,
    criticalDependencies: draft.edges.filter((e) => e.kind === "depends_on"),
    effort: { minutes, unknown, unit: "minutes", source: "draft" },
  };
}

export function replaceSubtree(
  old: Draft,
  id: string,
  change: z.infer<typeof generated>,
): Draft {
  const original = old.nodes.find((n) => n.id === id);
  if (!original) invalid();
  const removed = new Set([id]);
  for (let count = 0; count < old.nodes.length; count++) {
    const before = removed.size;
    for (const row of old.nodes)
      if (row.parentId && removed.has(row.parentId)) removed.add(row.id);
    if (removed.size === before) break;
  }
  const inside = new Set(change.nodes.map((n) => n.id));
  if (
    !inside.has(id) ||
    inside.size !== change.nodes.length ||
    old.nodes.some((n) => !removed.has(n.id) && inside.has(n.id))
  )
    invalid();
  for (const n of change.nodes)
    if (n.id !== id && (!n.parentId || !inside.has(n.parentId))) invalid();
  // Keep external dependencies exactly as reviewed. If an endpoint vanished the
  // resulting draft will carry an explicit, blocking missing-node diagnostic.
  if (change.edges.some((e) => !inside.has(e.source) || !inside.has(e.target)))
    invalid();
  const nodes = old.nodes.flatMap((n) =>
    n.id === id
      ? change.nodes.map((row) =>
          row.id === id ? { ...row, parentId: original.parentId } : row,
        )
      : removed.has(n.id)
        ? []
        : [n],
  );
  return draftSchema.parse({
    ...old,
    nodes,
    edges: [
      ...old.edges.filter(
        (e) => !removed.has(e.source) || !removed.has(e.target),
      ),
      ...change.edges,
    ],
    questions: [...old.questions, ...change.questions],
    assumptions: [...(old.assumptions ?? []), ...change.assumptions],
  });
}
