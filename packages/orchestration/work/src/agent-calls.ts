import { randomUUID } from "node:crypto";
import { canonicalDigest } from "@conductor/operations";
import { z } from "zod";
import type { AgentSession } from "./agent-sessions.js";
import { type AgentTool, agentTools } from "./agent-tools.js";
import {
  type Binding,
  type Data,
  denied,
  HostError,
  invalid,
  translate,
  unavailable,
  type WorkerScope,
} from "./host-owner.js";
import type { Runtime } from "./host-runtime.js";

const submission = z.strictObject({
  outcome: z.enum(["completed", "failed"]),
  report: z.string().trim().min(1).max(24000),
  artifacts: z
    .array(
      z.strictObject({
        uri: z.string().max(1024),
        description: z.string().max(1000).optional(),
        sha256: z
          .string()
          .regex(/^[0-9a-f]{64}$/u)
          .optional(),
      }),
    )
    .max(16)
    .optional(),
});
const ownerActions: Partial<Record<AgentTool, string>> = {
  suite_work_note: "knowledge.create",
  suite_work_discover: "discovery.record",
  suite_work_blocker: "blocker.report",
  suite_work_review: "outcome.assess",
  suite_work_context: "item.get",
  suite_work_search: "knowledge.query",
};
const localActions: Partial<Record<AgentTool, string>> = {
  suite_work_ask: "work.assistance.request",
  suite_work_progress: "work.attempt.checkpoint",
  suite_work_propose_plan: "work.proposal.generate",
};
const list = z.array(z.record(z.string(), z.unknown()));
type Proposer = {
  propose(binding: Binding, input: Data, worker: WorkerScope): Promise<Data>;
};
function subject(s: AgentSession) {
  return {
    workItemId: s.scope.workItemId,
    expectedVersion: s.scope.expectedVersion,
    definitionRevision: s.scope.definitionRevision,
  };
}
function facts(s: AgentSession) {
  return {
    work_item_id: s.scope.workItemId,
    assignment_id: s.scope.assignmentId,
    assignment_version: s.scope.assignmentVersion,
    attempt_id: s.input.attemptId,
    run_id: s.input.runId,
    worker_actor_id: z.uuid().parse(s.input.actorId),
    worker_principal_id: z.uuid().parse(s.worker.principalId),
    work_role: s.worker.role,
    grant_revision: z.int().positive().parse(s.worker.revision),
    manifest_digest: s.manifest.manifest,
    definition_revision: s.scope.definitionRevision,
    expected_version: s.scope.expectedVersion,
    execution_mode: s.input.mode,
  };
}
function references(s: AgentSession, values: unknown) {
  if (
    values &&
    z
      .array(z.string())
      .parse(values)
      .some((ref) => !s.worker.references?.includes(ref))
  )
    denied();
}
function projection(record: Data, keys: string[]) {
  return Object.fromEntries(
    keys.filter((k) => Object.hasOwn(record, k)).map((k) => [k, record[k]]),
  );
}
function transient(error: unknown) {
  return error instanceof HostError
    ? error.status === 503
    : !(error instanceof z.ZodError) &&
        !(
          error instanceof Error &&
          "code" in error &&
          /denied|approval|invalid|revoked/u.test(String(error.code))
        );
}
export class AgentCalls {
  constructor(private readonly runtime: Runtime) {
    runtime.journal.db.exec(`CREATE TABLE IF NOT EXISTS agent_audit(
 sequence INTEGER PRIMARY KEY AUTOINCREMENT,authority TEXT,attempt TEXT,actor TEXT,revision INTEGER,operation TEXT,digest TEXT,decision TEXT,effect TEXT,correlation TEXT,at INTEGER);
 CREATE INDEX IF NOT EXISTS by_agent ON agent_audit(authority,attempt,at);`);
  }
  private active(s: AgentSession) {
    if (
      Date.parse(s.input.expiresAt) <= Date.now() ||
      !s.input.active() ||
      !this.runtime.active(s.binding) ||
      canonicalDigest(
        this.runtime.owner.profile.targets[s.input.targetId] ?? null,
      ) !== s.input.targetDigest
    )
      throw new HostError(
        "revoked",
        403,
        "The worker grant is no longer active.",
      );
  }
  private async check(s: AgentSession, action = "item.get") {
    this.active(s);
    await this.runtime.check(s.binding);
    await this.runtime.owner.preflight(s.binding, action, s.scope);
    this.active(s);
  }
  private async read(s: AgentSession, action: string, input: Data) {
    await this.check(s, action);
    const result = await this.runtime.owner.call(
      s.binding,
      action,
      input,
      undefined,
      s.scope,
    );
    await this.runtime.auth.permit(s.binding, action, input, result, facts(s));
    this.active(s);
    return result;
  }
  async admit(s: AgentSession) {
    await this.check(s);
    for (const name of s.names) {
      const operation = ownerActions[name];
      if (operation)
        await this.runtime.owner.preflight(s.binding, operation, s.scope);
      if (name === "suite_work_propose_plan" && !this.proposer()) unavailable();
    }
    await this.runtime.auth.permit(
      s.binding,
      "item.get",
      subject(s),
      { manifest: s.manifest.manifest },
      facts(s),
    );
    this.active(s);
  }
  private proposer() {
    return (this.runtime as Runtime & { proposals?: Proposer }).proposals;
  }
  private scope(s: AgentSession) {
    return this.runtime.auth.authority(s.binding);
  }
  private async inspect(s: AgentSession, name: AgentTool, input: Data) {
    const { cursor, ...query } = input;
    const digest = canonicalDigest([s.id, name, query]);
    const offset = cursor
      ? z
          .string()
          .regex(/^\d{1,8}$/u)
          .parse(String(cursor).split(".")[0])
      : undefined;
    if (cursor && cursor !== `${offset}.${canonicalDigest([digest, offset])}`)
      invalid();
    const page = { limit: 15, ...(offset && { cursor: offset }) };
    const context = name === "suite_work_context";
    const action = context
      ? "item.get"
      : query.type === "task"
        ? "items.query"
        : "knowledge.query";
    const result = await this.read(
      s,
      action,
      context
        ? { workItemId: s.scope.workItemId, ...page }
        : {
            query: query.query,
            ...(action === "knowledge.query" && query.kind
              ? { kind: query.kind }
              : {}),
            ...page,
          },
    );
    const nextCursor =
      typeof result.nextCursor === "string"
        ? `${result.nextCursor}.${canonicalDigest([digest, result.nextCursor])}`
        : null;
    if (!context)
      return {
        items: list.parse(result.items).map((row) => ({
          id: row.id,
          title: row.title,
          kind: row.kind ?? row.typeKey,
          excerpt: String(
            row.summary ?? row.description ?? row.content ?? "",
          ).slice(0, 512),
        })),
        nextCursor,
      };
    const sections = z
      .array(z.string())
      .parse(
        query.sections ?? [
          "criteria",
          "blockers",
          "references",
          "results",
          "evidence",
          "assessments",
          "answers",
        ],
      );
    const answers = this.runtime.journal.db
      .prepare(
        "SELECT id,answer FROM agent_messages WHERE authority=? AND attempt=? AND kind='question' AND state='completed' ORDER BY at DESC LIMIT 50",
      )
      .all(this.scope(s), s.input.attemptId);
    const content: Data = {
      ...projection(result, [
        "workItemId",
        "version",
        "definitionRevision",
        "title",
        "description",
        "intent",
        "expectedOutcome",
        "criteria",
        "blockers",
      ]),
      assignment: {
        id: s.scope.assignmentId,
        version: s.scope.assignmentVersion,
        role: s.worker.role,
      },
      exclusions: s.worker.exclusions ?? [],
      limits: { expiresAt: s.input.expiresAt, allowedTools: s.names },
      nextCursor,
    };
    for (const key of ["criteria", "blockers"])
      if (!sections.includes(key)) delete content[key];
    if (sections.includes("references"))
      content.references = s.worker.references ?? [];
    if (sections.includes("answers")) content.answers = answers;
    if (s.worker.role === "reviewer") {
      if (sections.includes("results"))
        content.results = list
          .parse(result.results)
          .filter((row) => row.id === s.worker.resultId);
      if (sections.includes("evidence"))
        content.evidence = list
          .parse(result.evidence)
          .filter(
            (row) =>
              row.workResultId === s.worker.resultId &&
              s.worker.evidenceIds?.includes(String(row.id)),
          );
      if (sections.includes("assessments"))
        content.assessments = list
          .parse(result.assessments)
          .filter((row) => row.workResultId === s.worker.resultId);
    }
    return content;
  }
  private message(
    s: AgentSession,
    key: string,
    kind: string,
    summary: string,
    state: string,
    request?: Data,
    canContinue?: boolean,
  ) {
    const db = this.runtime.journal.db,
      authority = this.scope(s),
      id = randomUUID();
    const params = [authority, s.input.attemptId, key];
    return db
      .transaction(() => {
        const stored = () =>
          db
            .prepare(
              "SELECT id,state FROM agent_messages WHERE authority=? AND attempt=? AND key=?",
            )
            .get(...params) as { id: string; state: string } | undefined;
        const row = stored();
        if (row) return row;
        if (
          request &&
          db
            .prepare(
              "SELECT 1 FROM agent_messages WHERE authority=? AND state='pending' AND request IS NOT NULL GROUP BY authority HAVING count(*)>=1000 OR sum(attempt=?)>=20",
            )
            .get(authority, s.input.attemptId)
        ) {
          state = "review_required";
          request = undefined;
          summary = "Discovery queue full. Review this additional occurrence.";
        }
        db.prepare(
          "INSERT INTO agent_messages(id,authority,run,attempt,kind,state,summary,canContinue,at,key,request) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
        ).run(
          id,
          authority,
          s.input.runId,
          s.input.attemptId,
          kind,
          state,
          summary.slice(0, 8192),
          canContinue === undefined ? null : +canContinue,
          new Date().toISOString(),
          key,
          request ? JSON.stringify(request) : null,
        );
        return { id, state };
      })
      .immediate();
  }
  private async mutation(
    s: AgentSession,
    name: AgentTool,
    input: Data,
    key: string,
  ) {
    const { auth, owner, journal } = this.runtime;
    const op = ownerActions[name],
      action = localActions[name],
      correlation = randomUUID();
    const data = { ...input, ...subject(s) };
    const meta = {
      ...facts(s),
      scope_digest: canonicalDigest([key, input]),
      operation_key_digest: canonicalDigest(key),
    };
    references(s, input.references);
    if (name === "suite_work_review") {
      if (
        input.workResultId !== s.worker.resultId ||
        z
          .array(z.string())
          .parse(input.evidenceIds)
          .some((id) => !s.worker.evidenceIds?.includes(id))
      )
        denied();
    }
    if (name === "suite_work_propose_plan") {
      for (const node of list.parse(input.nodes)) {
        if (
          node.workItemId &&
          node.workItemId !== s.scope.workItemId &&
          !s.scope.relatedIds.includes(String(node.workItemId))
        )
          denied();
        references(s, node.evidence);
      }
    }
    await this.check(s, op);
    const decision = op
      ? await auth.permit(
          s.binding,
          op,
          { ...data, operationKey: key },
          undefined,
          meta,
        )
      : await auth.authorize(s.binding, action ?? denied(), meta, name);
    await this.check(s, op);
    let result: Data;
    if (name === "suite_work_progress" || name === "suite_work_ask") {
      const ask = name === "suite_work_ask";
      const summary = ask
        ? [
            input.question,
            input.requirement,
            ...((input.alternatives as string[]) ?? []),
          ].join("\n")
        : [
            input.percent === undefined
              ? "Reported progress"
              : `Reported ${input.percent}%`,
            input.summary,
            ...((input.observations as string[]) ?? []),
            ...((input.references as string[]) ?? []),
          ].join("\n");
      const note = this.message(
        s,
        key,
        ask ? "question" : "reported_progress",
        summary,
        ask ? "pending" : "completed",
        undefined,
        input.canContinue as boolean | undefined,
      );
      result = ask
        ? { questionId: note.id, state: note.state }
        : { checkpointId: note.id, reported: true };
    } else if (name === "suite_work_propose_plan") {
      result = await (this.proposer() ?? unavailable()).propose(
        s.binding,
        { ...input, operationKey: key },
        s.scope,
      );
    } else {
      const effectKey =
        name === "suite_work_blocker"
          ? `blocker.${canonicalDigest([s.input.attemptId, data])}`
          : key;
      result = await owner.call(
        s.binding,
        op ?? denied(),
        data,
        effectKey,
        s.scope,
      );
      if (name === "suite_work_blocker")
        this.message(
          s,
          effectKey,
          "blocker",
          String(input.reason),
          "completed",
        );
      if (name === "suite_work_discover") {
        const state =
          result.state === "review_required" ? "review_required" : "completed";
        this.message(s, key, "discovery", String(input.problem), state);
        journal.db
          .prepare(
            "UPDATE agent_messages SET state=?,request=NULL WHERE authority=? AND attempt=? AND key=?",
          )
          .run(state, this.scope(s), s.input.attemptId, key);
      }
      if (name === "suite_work_note")
        result = projection(result, ["id", "version", "revision", "kind"]);
    }
    journal.db
      .prepare(
        "INSERT INTO agent_audit(authority,attempt,actor,revision,operation,digest,decision,effect,correlation,at) VALUES(?,?,?,?,?,?,?,?,?,?)",
      )
      .run(
        this.scope(s),
        s.input.attemptId,
        s.input.actorId,
        s.worker.revision,
        name,
        meta.scope_digest,
        decision,
        String(
          result.id ??
            result.occurrenceId ??
            result.assessmentId ??
            result.questionId ??
            result.checkpointId ??
            result.proposalId ??
            key,
        ),
        correlation,
        Date.now(),
      );
    return { ...result, correlationId: correlation };
  }
  async execute(s: AgentSession, rawName: string, raw: Data): Promise<Data> {
    if (Buffer.byteLength(JSON.stringify(raw)) > 96000)
      throw new HostError(
        "oversized",
        422,
        "The worker command exceeds its size limit.",
      );
    if (rawName === "$catalog") {
      z.strictObject({}).parse(raw);
      await this.admit(s);
      return s.manifest;
    }
    if (rawName === "$submit") {
      const report = submission.parse(raw);
      references(
        s,
        report.artifacts?.map((a) => a.uri),
      );
      await this.check(s);
      await this.runtime.auth.authorize(
        s.binding,
        "work.attempt.submit",
        { ...facts(s), scope_digest: canonicalDigest(report) },
        "suite_work_submit",
      );
      await this.check(s);
      return { authorized: true };
    }
    const name = rawName as AgentTool;
    if (!s.names.includes(name) || !Object.hasOwn(agentTools, name)) denied();
    const body = agentTools[name].schema.parse(raw);
    const { operationId, ...input } = translate(body, false) as Data;
    if (name === "suite_work_context" || name === "suite_work_search")
      return this.inspect(s, name, input);
    const key = `worker.${canonicalDigest([s.input.attemptId, operationId])}`;
    const { journal, auth } = this.runtime,
      authority = this.scope(s);
    const prior = journal.begin(authority, key, name, input);
    if (prior.state === "completed" && prior.result) {
      const result = JSON.parse(prior.result) as Data;
      await this.check(s);
      await auth.permit(
        s.binding,
        "operation.get",
        { operationKey: key },
        result,
        facts(s),
      );
      return result;
    }
    try {
      const result = await this.mutation(s, name, input, key);
      journal.finish(authority, key, "completed", result);
      this.active(s);
      return result;
    } catch (error) {
      if (name === "suite_work_discover" && transient(error)) {
        const note = this.message(
          s,
          key,
          "discovery",
          String(input.problem),
          "pending",
          raw,
        );
        journal.finish(authority, key, "uncertain");
        return { state: note.state, noticeId: note.id, recorded: false };
      }
      throw error;
    }
  }
  async recover(s: AgentSession) {
    const { db } = this.runtime.journal;
    const rows = db
      .prepare(
        "SELECT id,request FROM agent_messages WHERE authority=? AND attempt=? AND state='pending' AND kind='discovery' AND request IS NOT NULL ORDER BY at LIMIT 5",
      )
      .all(this.scope(s), s.input.attemptId) as {
      id: string;
      request: string;
    }[];
    for (const row of rows) {
      try {
        await this.execute(s, "suite_work_discover", JSON.parse(row.request));
      } catch (error) {
        if (!transient(error))
          db.prepare(
            "UPDATE agent_messages SET state='review_required' WHERE id=? AND state='pending'",
          ).run(row.id);
      }
    }
  }
}
