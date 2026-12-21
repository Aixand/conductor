import { canonicalDigest, operationKey } from "@conductor/operations";
import { z } from "zod";
import { AgentSessions } from "./agent-sessions.js";
import {
  type Binding,
  conflict,
  type Data,
  denied,
  invalid,
  missing,
} from "./host-owner.js";
import type { Runtime } from "./host-runtime.js";
import type { CoordinatorOptions } from "./plan-contracts.js";

export type Attempt = Parameters<
  NonNullable<CoordinatorOptions["onAttempt"]>
>[0];
const ref = z.strictObject({ runId: z.uuid(), attemptId: z.uuid() });
const mutation = ref.extend({
  bindingRevision: z.int().positive(),
  operationKey,
});
const note = z.string().trim().min(1).max(4096);
const answer = mutation.extend({ questionId: z.uuid(), answer: note });
const review = mutation.extend({ noticeId: z.uuid(), reason: note });
export class AgentBroker {
  private readonly sessions: AgentSessions;
  constructor(private readonly runtime: Runtime) {
    this.runtime.journal.db.exec(`
    CREATE TABLE IF NOT EXISTS agent_messages(
      id TEXT PRIMARY KEY, authority TEXT NOT NULL,run TEXT NOT NULL,attempt TEXT NOT NULL,
      kind TEXT NOT NULL,state TEXT NOT NULL,summary TEXT NOT NULL,answer TEXT,canContinue INTEGER,
      at TEXT NOT NULL,key TEXT NOT NULL,request TEXT,replyKey TEXT,UNIQUE(authority,attempt,key));
    CREATE INDEX IF NOT EXISTS messages_scope ON agent_messages(authority,run,attempt,at);
  `);
    this.sessions = new AgentSessions(runtime);
  }
  close() {
    this.sessions.close();
  }
  async attempt(binding: Binding, input: Attempt): Promise<void> {
    return this.sessions.attempt(binding, input);
  }
  async operator(binding: Binding, action: string, raw: Data): Promise<Data> {
    const { auth, owner, journal } = this.runtime;
    const input =
      action === "agent.messages"
        ? ref
            .extend({
              cursor: z
                .string()
                .regex(/^\d{1,8}$/u)
                .optional(),
              limit: z.int().positive().max(100).optional(),
            })
            .parse(raw)
        : action === "agent.answer"
          ? answer.parse(raw)
          : action === "agent.review"
            ? review.parse(raw)
            : invalid();
    const { runId, attemptId } = input;
    await this.runtime
      .coordinator(binding)
      .execute("attempts.get", { runId, attemptId });
    const args = [auth.authority(binding), runId, attemptId];
    if (!("operationKey" in input)) {
      const limit = input.limit ?? 50,
        offset = Number(input.cursor ?? 0);
      const items = journal.db
        .prepare(
          "SELECT id,kind,state,summary,answer,canContinue,at FROM agent_messages WHERE authority=? AND run=? AND attempt=? ORDER BY at DESC,id LIMIT ? OFFSET ?",
        )
        .all(...args, limit + 1, offset) as Data[];
      const result = {
        items: items.slice(0, limit).map((m) => ({
          ...m,
          canContinue: m.canContinue === null ? undefined : !!m.canContinue,
        })),
        nextCursor: items.length > limit ? String(offset + limit) : null,
      };
      await auth.permit(binding, "operation.get", input, result);
      return result;
    }
    if (input.bindingRevision !== binding.bindingRevision) conflict();
    const access = await owner.call(binding, "access", {});
    if (
      !z
        .array(z.string())
        .parse(access.capabilities)
        .includes("workspace.write")
    )
      denied();
    const isAnswer = "questionId" in input;
    const id = isAnswer ? input.questionId : input.noticeId;
    const reply = isAnswer ? input.answer : input.reason;
    await auth.authorize(binding, "work.assistance.request", {
      attempt_id: attemptId,
      run_id: runId,
      scope_digest: canonicalDigest(input),
      action,
    });
    await this.runtime.check(binding);
    const state = isAnswer ? "completed" : "reviewed";
    const prior = journal.db
      .prepare(
        "SELECT kind,state,replyKey,answer FROM agent_messages WHERE authority=? AND run=? AND attempt=? AND id=?",
      )
      .get(...args, id) as Data | undefined;
    if (!prior) missing();
    if (prior.replyKey !== input.operationKey || prior.answer !== reply) {
      if (
        (isAnswer && prior.kind !== "question") ||
        prior.state !== (isAnswer ? "pending" : "review_required")
      )
        conflict();
      if (
        !journal.db
          .prepare(
            "UPDATE agent_messages SET state=?,answer=?,replyKey=?,request=NULL WHERE authority=? AND run=? AND attempt=? AND id=? AND state=?",
          )
          .run(state, reply, input.operationKey, ...args, id, prior.state)
          .changes
      )
        conflict();
    }
    return { id, state, operationKey: input.operationKey };
  }
}
