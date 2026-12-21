import { canonicalDigest } from "@conductor/operations";
import { z } from "zod";
import {
  type Binding,
  conflict,
  type Data,
  denied,
  HostError,
  invalid,
  type WorkerScope,
} from "./host-owner.js";
import type { Runtime } from "./host-runtime.js";
import {
  bounded,
  command,
  type Draft,
  diagnose,
  draftSchema,
  ownerCommand,
  type Proposal,
  pin,
  proposalKey,
  readPage,
  revision,
  stageCommand,
} from "./proposal-contracts.js";
import {
  draftText,
  Planner,
  type PlannerConnection,
} from "./proposal-planner.js";
import type { ProposalStore, Row } from "./proposal-store.js";

const control = z.strictObject({ ...command, ...pin });
const mutation = z.strictObject(command);
const ownerValidation = z.object({
  valid: z.boolean(),
  diagnostics: z.array(
    z.object({
      severity: z.enum(["error", "warning"]),
      code: z.string().optional(),
      message: z.string().max(2048),
    }),
  ),
});
const existingItem = z.object({
  id: z.uuid(),
  title: z.string(),
  typeKey: z.string(),
  version: z.number(),
  restrictedPrerequisites: z.boolean(),
  truncated: z.boolean(),
});
function draft(p: Proposal): Draft {
  const {
    source,
    objective,
    constraints,
    nodes,
    edges,
    questions,
    assumptions,
    knowledgeIds,
  } = p;
  return {
    source,
    objective,
    constraints,
    nodes,
    edges,
    questions,
    assumptions,
    knowledgeIds,
  };
}
// Provider admission can require an approval before the first journal write.
// Resuming that decision must refer to the same draft and context digest.
function subjectId(scope: string, key: string) {
  const d = canonicalDigest(["work-proposal/1", scope, key]);
  return [
    d.slice(0, 8),
    d.slice(8, 12),
    `8${d.slice(13, 16)}`,
    `8${d.slice(17, 20)}`,
    d.slice(20, 32),
  ].join("-");
}
function current(row: Row) {
  return row.job ? { ...row.proposal, state: "generating" } : row.proposal;
}

export class ProposalCommands {
  readonly scope: string;
  readonly planner: Planner;
  constructor(
    readonly runtime: Runtime,
    readonly binding: Binding,
    readonly store: ProposalStore,
    connection: PlannerConnection,
  ) {
    this.scope = runtime.auth.authority(binding);
    this.planner = new Planner(runtime, binding, store, this.scope, connection);
  }
  private live() {
    if (!this.runtime.active(this.binding)) denied();
  }
  private async disclose(action: string, input: Data, value: Data) {
    await this.runtime.owner.preflight(this.binding, "items.query");
    await this.runtime.auth.permit(this.binding, action, input, value);
    this.live();
    return value;
  }
  private async writable() {
    await this.runtime.owner.preflight(this.binding, "proposal.validate");
    this.live();
  }
  /** The worker broker has already verified the planning mandate and Sentinel
   * decision. Recheck the principal, item and assignment against the live owner. */
  async stage(input: Data, worker: WorkerScope, key: string) {
    const { operationKey: _, title: __, ...fields } = stageCommand.parse(input);
    const value = draftSchema.parse({ ...fields, source: "ai" });
    draftText(value);
    if (!value.nodes.length) invalid();
    for (const node of value.nodes)
      if (
        node.workItemId &&
        node.workItemId !== worker.workItemId &&
        !worker.relatedIds.includes(node.workItemId)
      )
        denied();
    const { owner } = this.runtime;
    const access = await owner.call(
      this.binding,
      "access",
      {},
      undefined,
      worker,
    );
    if (
      !z
        .array(z.string())
        .parse(access.capabilities)
        .includes("workspace.write")
    )
      denied();
    this.live();
    const prior = this.store.effect(this.scope, key);
    const p = revision(
      this.binding,
      prior?.subject ?? subjectId(this.scope, key),
      1,
      value,
      canonicalDigest([worker, key]),
    );
    p.author = {
      actorId: worker.actorId ?? denied(),
      attemptId: worker.attemptId,
    };
    this.store.begin(this.scope, key, "worker.propose", input, p, true);
    return this.store.finish(this.scope, key, p, {
      proposalId: p.proposalId,
      proposalRevision: 1,
      proposalDigest: p.proposalDigest,
      diagnostics: p.diagnostics,
      preview: value,
    });
  }
  async receipt(key: string): Promise<Data | null> {
    const effect = this.store.effect(this.scope, key);
    if (!effect || effect.action === "worker.propose") return null;
    await this.writable();
    if (effect.result)
      return this.disclose(
        "proposals.get",
        { proposalId: effect.subject },
        JSON.parse(effect.result),
      );
    const row = this.store.get(this.scope, effect.subject);
    if (row.job) {
      const view = await this.planner.advance(row, false);
      return this.disclose(
        "proposals.get",
        { proposalId: effect.subject },
        view,
      );
    }
    if (effect.action === "proposals.apply") {
      try {
        const result = await this.runtime.owner.call(
          this.binding,
          "operation.get",
          { operationKey: key },
        );
        await this.runtime.auth.permit(
          this.binding,
          "operation.get",
          { operationKey: key },
          result,
        );
        this.live();
        return this.applied(row.proposal, key, result);
      } catch (error) {
        if (error instanceof HostError && error.status === 404) return null;
        throw error;
      }
    }
    return null;
  }
  async reconcile() {
    const errors: unknown[] = [];
    for (const id of this.store.planning(this.scope)) {
      const row = this.store.get(this.scope, id);
      if (!row.job) continue;
      try {
        await this.planner.advance(row, false);
      } catch (error) {
        errors.push(error);
      }
    }
    if (errors.length)
      throw new AggregateError(errors, "Incomplete planning receipts");
  }
  async execute(
    action: string,
    input: Data,
    signal: AbortSignal,
  ): Promise<Data> {
    bounded(input);
    const { binding, runtime, scope, store } = this;
    if (action === "proposals.query") {
      const page = readPage.parse(input);
      const view = store.page(
        scope,
        Number(page.cursor ?? 0),
        page.limit,
        page.query ?? "",
      );
      return this.disclose(action, input, view);
    }
    if (action === "proposals.get") {
      const { proposalId } = z.strictObject(proposalKey).parse(input);
      const row = store.get(scope, proposalId);
      const result = row.job
        ? await this.planner.advance(row, false, signal)
        : current(row);
      return this.disclose(action, input, result);
    }
    const { operationKey: key, bindingRevision } = mutation.parse({
      operationKey: input.operationKey,
      bindingRevision: input.bindingRevision,
    });
    if (bindingRevision !== binding.bindingRevision) conflict();
    await this.writable();
    const prior = store.effect(scope, key);
    if (prior) {
      if (
        prior.digest !== canonicalDigest([action, input]) ||
        prior.action !== action
      )
        conflict();
      const result = await this.receipt(key);
      if (result && !prior.result && result.state === "generating") {
        const row = store.get(scope, prior.subject);
        if (row.job) return this.planner.advance(row, true, signal);
      }
      if (result) return result;
    }
    await runtime.auth.permit(binding, action, input);
    signal.throwIfAborted();
    this.live();
    if (action === "proposals.create") {
      const {
        operationKey: _,
        bindingRevision: __,
        ...data
      } = draftSchema.extend(command).parse(input);
      const p = revision(
        binding,
        prior?.subject ?? subjectId(this.scope, key),
        1,
        data,
        canonicalDigest([scope, data.source, data.knowledgeIds ?? []]),
        data.source === "ai"
          ? undefined
          : await this.planner.versions(data.knowledgeIds),
      );
      if (p.source === "ai")
        return this.generate(key, action, input, p, signal);
      store.begin(scope, key, action, input, p, true);
      return store.finish(scope, key, p);
    }
    const requested = z.object(pin).parse(input);
    const row = store.get(scope, requested.proposalId);
    const p = row.proposal;
    if (
      p.proposalDigest !== requested.proposalDigest ||
      p.proposalRevision !== requested.proposalRevision ||
      (row.pending && row.pending !== key) ||
      p.state === "applied" ||
      p.state === "discarded"
    )
      conflict();
    if (action === "proposals.revise") {
      const {
        operationKey: _,
        bindingRevision: __,
        proposalRevision: ___,
        proposalId: ____,
        proposalDigest: _____,
        ...data
      } = draftSchema.extend({ ...command, ...pin }).parse(input);
      if (data.source !== p.source) invalid();
      const next = revision(
        binding,
        p.proposalId,
        p.proposalRevision + 1,
        {
          ...data,
          assumptions: data.assumptions ?? p.assumptions,
          knowledgeIds: data.knowledgeIds ?? p.knowledgeIds,
        },
        p.contextDigest,
        await this.planner.versions(data.knowledgeIds ?? p.knowledgeIds),
      );
      store.begin(scope, key, action, input, p);
      return store.finish(scope, key, {
        ...next,
        author: p.author,
        planningReceipt: p.planningReceipt,
      });
    }
    if (action === "proposals.regenerate") {
      const { nodeId } = control
        .extend({ nodeId: z.string().max(128) })
        .parse(input);
      if (p.source !== "ai" || !p.nodes.some((n) => n.id === nodeId)) invalid();
      return this.generate(key, action, input, p, signal, nodeId);
    }
    control.parse(input);
    if (action === "proposals.discard") {
      store.begin(scope, key, action, input, p);
      return store.finish(scope, key, { ...p, state: "discarded" });
    }
    if (action === "proposals.validate") {
      const report = await this.validate(p);
      signal.throwIfAborted();
      this.live();
      store.begin(scope, key, action, input, p);
      return store.finish(
        scope,
        key,
        { ...p, diagnostics: report.diagnostics },
        report,
        report.valid ? p.proposalDigest : null,
      );
    }
    if (action !== "proposals.apply") return invalid();
    if (row.validated !== p.proposalDigest)
      conflict("Validate the current proposal before applying.");
    const commandData = ownerCommand(p);
    if (!prior) {
      const report = await this.validate(p);
      if (!report.valid)
        conflict("The project changed. Review and validate the draft again.");
    }
    await runtime.owner.preflight(binding, "proposal.apply");
    await this.authorizeEffects(p, key);
    signal.throwIfAborted();
    this.live();
    store.begin(scope, key, action, input, p);
    let result: Data;
    try {
      result = await runtime.owner.call(
        binding,
        "proposal.apply",
        commandData,
        key,
        undefined,
        signal,
      );
    } catch (error) {
      if (error instanceof HostError && error.status !== 503)
        store.cancel(scope, key, p.proposalId);
      throw error;
    }
    this.live();
    return this.applied(p, key, result);
  }
  private applied(p: Proposal, key: string, result: Data) {
    const itemIds = z.record(z.string(), z.uuid()).parse(result.itemIds);
    if (
      Object.keys(itemIds).length !== p.nodes.length ||
      p.nodes.some((n) => !Object.hasOwn(itemIds, n.id))
    )
      invalid();
    return this.store.finish(this.scope, key, {
      ...p,
      itemIds,
      state: "applied",
    });
  }
  private async generate(
    key: string,
    action: string,
    input: Data,
    p: Proposal,
    signal: AbortSignal,
    nodeId?: string,
  ) {
    const job = await this.planner.prepare(draft(p), p.proposalId, nodeId);
    signal.throwIfAborted();
    await this.writable();
    this.store.begin(
      this.scope,
      key,
      action,
      input,
      p,
      !nodeId,
      JSON.stringify(job),
    );
    return this.planner.advance(
      this.store.get(this.scope, p.proposalId),
      true,
      signal,
    );
  }
  private async validate(p: Proposal) {
    const { owner, auth } = this.runtime;
    const analysis = diagnose(p);
    const diagnostics = analysis.diagnostics;
    const existing = [];
    const candidates = [];
    if (analysis.valid) {
      for (const node of p.nodes) {
        if (!node.workItemId) continue;
        const input = { workItemId: node.workItemId };
        const row = existingItem.parse(
          await owner.call(this.binding, "item.get", input),
        );
        await auth.permit(this.binding, "item.get", input, row);
        if (
          row.id !== node.workItemId ||
          row.version !== node.expectedVersion ||
          row.truncated ||
          row.restrictedPrerequisites
        )
          diagnostics.push({
            nodeId: node.id,
            severity: "error",
            message:
              "Review the current work version and its complete prerequisites.",
          });
        existing.push({ nodeId: node.id, ...row });
      }
      const page = await owner.call(this.binding, "items.query", {
        limit: 100,
      });
      const items = z.array(existingItem).parse(page.items);
      await auth.permit(this.binding, "items.query", { limit: 100 }, items);
      for (const node of p.nodes) {
        const matches = items.filter(
          (i) =>
            i.id !== node.workItemId &&
            i.title.trim().toLowerCase() === node.title.toLowerCase(),
        );
        if (matches.length)
          candidates.push({ nodeId: node.id, matches: matches.slice(0, 5) });
      }
      const report = ownerValidation.parse(
        await owner.call(this.binding, "proposal.validate", ownerCommand(p)),
      );
      diagnostics.push(...report.diagnostics);
      if (!report.valid && !report.diagnostics.length)
        diagnostics.push({
          severity: "error",
          message: "Work Manager did not validate this draft.",
        });
      if (page.nextCursor)
        diagnostics.push({
          severity: "warning",
          message:
            "Duplicate suggestions cover the first 100 accessible work items.",
        });
    }
    const result = {
      ...analysis,
      valid: !diagnostics.some((d) => d.severity === "error"),
      diagnostics,
      existing,
      possibleDuplicates: candidates,
      assumptions: p.assumptions ?? [],
      proposalRevision: p.proposalRevision,
      proposalDigest: p.proposalDigest,
    };
    await this.disclose(
      "proposals.validate",
      { proposalId: p.proposalId },
      result,
    );
    return result;
  }
  private async authorizeEffects(p: Proposal, key: string) {
    const { auth } = this.runtime;
    const scope = {
      proposalId: p.proposalId,
      proposalRevision: p.proposalRevision,
      proposalDigest: p.proposalDigest,
      operationKey: key,
    };
    for (const node of p.nodes) {
      const action =
        node.intent === "link"
          ? "item.get"
          : node.intent === "create"
            ? "item.create"
            : "item.edit";
      await auth.permit(this.binding, action, { ...scope, ...node });
    }
    for (const edge of p.edges) {
      const source = p.nodes.find((n) => n.id === edge.source) ?? invalid();
      const target = p.nodes.find((n) => n.id === edge.target) ?? invalid();
      await auth.permit(this.binding, "item.relate", {
        ...scope,
        workItemId: source.workItemId,
        targetId: target.workItemId,
        ...edge,
      });
    }
    await auth.permit(this.binding, "proposals.apply", scope, undefined, {
      proposal_digest: p.proposalDigest,
      proposal_revision: p.proposalRevision,
      effect_count: p.nodes.length + p.edges.length,
    });
  }
}
